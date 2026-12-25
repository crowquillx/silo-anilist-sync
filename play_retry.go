package main

import (
	"context"
	"slices"
	"sync"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
)

// Silo sends a finished play that failed again only with its hourly sync. The
// plugin therefore also tries it again itself, soon after the failure, and
// Silo's own retry then finds nothing left to do. Silo is still told that the
// play failed, so the play is not lost when this process stops first.
const (
	playRetryFirst = 10 * time.Second
	playRetryMax   = 2 * time.Minute
	// playRetryFor covers the time until Silo's next sync. When the play
	// fails there too, Silo still wants it sent and the time starts again. A
	// play Silo no longer sends, for example because its connection was
	// removed, is dropped.
	playRetryFor = time.Hour
	// playRetryCall is how long one try may take, as long as Silo gives a call.
	playRetryCall = 2 * time.Minute
	// maxPlayRetries bounds the plays kept; Silo sends any beyond it.
	maxPlayRetries = 200
)

type retryPlay struct {
	key   string
	auth  *pluginv1.WatchSyncAuthenticatedContext
	event *pluginv1.WatchSyncEvent
	until time.Time
}

// playRetries holds the finished plays to try again. A nil playRetries tries
// nothing again. A retry can run beside Silo's calls: entryLocks keeps the two
// off each other's list entries.
type playRetries struct {
	mu      sync.Mutex
	queue   []*retryPlay
	running bool
	// notBefore is when AniList accepts requests again after a rate limit.
	notBefore time.Time

	// apply sends one play again, and pending holds the plays still to send.
	apply   func(context.Context, *pluginv1.WatchSyncApplyEventsRequest) *pluginv1.WatchSyncApplyEventsResponse
	pending *pendingCompletions
	store   func() instanceStore
	// first is the wait before the first retry.
	first time.Duration
}

func newPlayRetries(s *server) *playRetries {
	return &playRetries{pending: s.pending, store: hostInstanceStore, first: playRetryFirst,
		apply: func(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) *pluginv1.WatchSyncApplyEventsResponse {
			response, _ := s.applyEvents(ctx, req, true)
			return response
		}}
}

// retryableFault reports whether trying again later can help.
func retryableFault(fault *pluginv1.WatchSyncFault) bool {
	code := fault.GetCode()
	return code == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY ||
		code == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED
}

// eventFault is an event's fault, or the whole call's.
func eventFault(response *pluginv1.WatchSyncApplyEventsResponse, index int) *pluginv1.WatchSyncFault {
	if fault := response.GetFault(); fault != nil {
		return fault
	}
	if results := response.GetResults(); index < len(results) {
		return results[index].GetFault()
	}
	return nil
}

// keepFailed keeps the finished plays of one of Silo's calls that failed for
// now, and starts trying them again.
func (r *playRetries) keepFailed(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest, response *pluginv1.WatchSyncApplyEventsResponse) {
	if r == nil {
		return
	}
	userID := credentialUserID(req.GetContext().GetCredentials())
	for i, event := range req.GetEvents() {
		fault := eventFault(response, i)
		// Only a finished play stays pending after a failure. A manual mark or
		// a rating may have been changed again by the time of a retry.
		key := pendingKey(userID, event)
		if !retryableFault(fault) || !r.pending.has(ctx, key) {
			continue
		}
		r.mu.Lock()
		r.addLocked(&retryPlay{key: key, auth: req.GetContext(), event: event, until: time.Now().Add(playRetryFor)})
		r.limitLocked(fault)
		if !r.running && len(r.queue) > 0 {
			r.running = true
			go r.run()
		}
		r.mu.Unlock()
	}
}

func (r *playRetries) addLocked(play *retryPlay) {
	for i, queued := range r.queue {
		if queued.key == play.key {
			r.queue[i] = play
			return
		}
	}
	if len(r.queue) < maxPlayRetries {
		r.queue = append(r.queue, play)
	}
}

func (r *playRetries) limitLocked(fault *pluginv1.WatchSyncFault) {
	if fault.GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED {
		if until := time.Now().Add(fault.GetRetryAfter().AsDuration()); until.After(r.notBefore) {
			r.notBefore = until
		}
	}
}

// run tries the kept plays until none is left. The first failure
// ends a round, so an outage costs one attempt per round however many plays
// wait.
func (r *playRetries) run() {
	// Silo stops a plugin it has not used for a while.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go keepPluginRunning(ctx, r.store)
	backoff := r.first
	wait := backoff
	for {
		r.mu.Lock()
		wait = max(wait, time.Until(r.notBefore))
		r.mu.Unlock()
		time.Sleep(wait)
		applied := false
		for {
			play := r.next(ctx)
			if play == nil {
				return
			}
			if !r.try(ctx, play) {
				break
			}
			applied = true
		}
		if applied {
			// AniList works, so what failed is that play's own trouble.
			backoff = r.first
		} else {
			backoff = min(2*backoff, playRetryMax)
		}
		wait = backoff
	}
}

// next returns the first play still to be sent, dropping those before it that
// are not. Without one it returns nil and the retries have ended.
func (r *playRetries) next(ctx context.Context) *retryPlay {
	r.mu.Lock()
	defer r.mu.Unlock()
	for len(r.queue) > 0 {
		play := r.queue[0]
		if time.Now().Before(play.until) && r.pending.has(ctx, play.key) {
			return play
		}
		r.queue = r.queue[1:]
	}
	r.queue, r.running = nil, false
	return nil
}

// try sends a play once more. It reports false when the play has to wait
// longer, and moves it behind the others so that it cannot hold them up.
func (r *playRetries) try(ctx context.Context, play *retryPlay) bool {
	ctx, cancel := context.WithTimeout(ctx, playRetryCall)
	defer cancel()
	response := r.apply(ctx, &pluginv1.WatchSyncApplyEventsRequest{
		Context: play.auth, Events: []*pluginv1.WatchSyncEvent{play.event},
	})
	fault := eventFault(response, 0)
	again := retryableFault(fault)
	r.mu.Lock()
	defer r.mu.Unlock()
	// Silo may have sent the play again meanwhile, which replaced it.
	at := slices.IndexFunc(r.queue, func(queued *retryPlay) bool { return queued.key == play.key })
	if at >= 0 {
		play = r.queue[at]
		r.queue = slices.Delete(r.queue, at, at+1)
	}
	if again {
		r.queue = append(r.queue, play)
		r.limitLocked(fault)
	}
	return !again
}
