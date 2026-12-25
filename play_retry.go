package main

import (
	"context"
	"slices"
	"sync"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"google.golang.org/protobuf/proto"
)

// Silo sends a finished play that failed again only with its hourly sync. The
// plugin therefore also tries it again itself, soon after the failure. Silo is
// still told that the play failed, so the play is not lost when this process
// stops first, and pendingCompletions remembers that Silo's later retry is
// already done.
const (
	playRetryFirst = 10 * time.Second
	playRetryMax   = 2 * time.Minute
	// playRetryFor covers the time until Silo's next sync. When the play
	// fails there too, Silo still wants it sent and the time starts again. A
	// play Silo no longer sends, for example because its connection was
	// removed or it was marked unwatched, is dropped; Silo does not tell the
	// plugin about either.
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

	// apply sends one play again, rejected reports refused credentials, and
	// pending holds the plays still to send.
	apply    func(context.Context, *pluginv1.WatchSyncApplyEventsRequest) *pluginv1.WatchSyncApplyEventsResponse
	rejected func(context.Context, *pluginv1.WatchSyncAuthenticatedContext, *pluginv1.WatchSyncFault)
	pending  *pendingCompletions
	store    func() instanceStore
	// first is the wait before the first retry.
	first time.Duration
}

func newPlayRetries(s *server) *playRetries {
	return &playRetries{pending: s.pending, store: hostInstanceStore, first: playRetryFirst,
		apply: func(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) *pluginv1.WatchSyncApplyEventsResponse {
			response, _ := s.applyEvents(ctx, req, true)
			return response
		},
		rejected: func(ctx context.Context, auth *pluginv1.WatchSyncAuthenticatedContext, fault *pluginv1.WatchSyncFault) {
			credentials := auth.GetCredentials()
			s.status.recordCall(ctx, credentialUserID(credentials), auth.GetCapabilityId(), credentials.GetAccessToken(), true, fault.GetSafeMessage())
		}}
}

// alreadyRetried reports whether an event is a play that the plugin has
// delivered itself since Silo was told it failed.
func (s *server) alreadyRetried(ctx context.Context, userID int, event *pluginv1.WatchSyncEvent) bool {
	switch event.GetOperation() {
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED:
		return s.pending.isSettled(ctx, pendingKey(userID, event))
	}
	return false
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

// useCredentials gives the plays waiting on a connection the credentials it
// has now, because reconnecting can make the older ones useless.
func (r *playRetries) useCredentials(capability string, credentials *pluginv1.WatchSyncCredentials) {
	userID := credentialUserID(credentials)
	if r == nil || userID == 0 {
		return
	}
	profile := credentials.GetSecretAttributes()["silo.profile_id"]
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, play := range r.queue {
		had := play.auth.GetCredentials()
		if play.auth.GetCapabilityId() != capability || credentialUserID(had) != userID ||
			had.GetSecretAttributes()["silo.profile_id"] != profile || proto.Equal(had, credentials) {
			continue
		}
		// A copy, because a try may be reading the play.
		updated := *play
		updated.auth = proto.CloneOf(play.auth)
		updated.auth.Credentials = proto.CloneOf(credentials)
		r.queue[i] = &updated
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
		var ok bool
		if wait, ok = r.waitFor(wait); !ok {
			return
		}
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

// waitFor extends the wait before a round to the end of a rate limit. When no
// play is kept that long the retries have ended, so that a limit of many hours
// does not keep the plugin and the credentials around.
func (r *playRetries) waitFor(wait time.Duration) (time.Duration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	wait = max(wait, time.Until(r.notBefore))
	due := time.Now().Add(wait)
	if slices.ContainsFunc(r.queue, func(play *retryPlay) bool { return due.Before(play.until) }) {
		return wait, true
	}
	r.queue, r.running = nil, false
	return 0, false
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
// Rejected credentials end every play waiting with them: Silo sends those once
// the account is connected again.
func (r *playRetries) try(ctx context.Context, play *retryPlay) bool {
	ctx, cancel := context.WithTimeout(ctx, playRetryCall)
	defer cancel()
	response := r.apply(ctx, &pluginv1.WatchSyncApplyEventsRequest{
		Context: play.auth, Events: []*pluginv1.WatchSyncEvent{play.event},
	})
	fault := eventFault(response, 0)
	again := retryableFault(fault)
	rejected := fault.GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL
	r.mu.Lock()
	defer r.mu.Unlock()
	// Silo may have sent the play again meanwhile, which replaced it.
	at := slices.IndexFunc(r.queue, func(queued *retryPlay) bool { return queued.key == play.key })
	if at >= 0 {
		used := play.auth.GetCredentials()
		play = r.queue[at]
		if rejected && !proto.Equal(used, play.auth.GetCredentials()) {
			// The connection has new credentials since, so this says nothing
			// about it. The play is tried with those next.
			return true
		}
		r.queue = slices.Delete(r.queue, at, at+1)
	}
	if rejected {
		r.queue = slices.DeleteFunc(r.queue, func(queued *retryPlay) bool {
			return proto.Equal(play.auth.GetCredentials(), queued.auth.GetCredentials())
		})
		// Reported before useCredentials can bring new ones, so that a
		// reconnect is not followed by the old token's rejection.
		r.rejected(ctx, play.auth, fault)
	}
	if again {
		r.queue = append(r.queue, play)
		r.limitLocked(fault)
	}
	return !again
}
