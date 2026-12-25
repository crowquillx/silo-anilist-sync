package main

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// retryRig runs playRetries on a simulated clock against an AniList that
// answers each play with a chosen fault, or applies it when that is nil.
type retryRig struct {
	mu      sync.Mutex // guards everything below r and what fault reads
	r       *playRetries
	start   time.Time
	fault   func(id string) *pluginv1.WatchSyncFault
	tries   []time.Duration
	applied []string
}

func newRetryRig(fault func(id string) *pluginv1.WatchSyncFault) *retryRig {
	rig := &retryRig{start: time.Now(), fault: fault}
	pending := pendingWith(&memoryStore{})
	rig.r = &playRetries{pending: pending, store: func() instanceStore { return nil }, first: playRetryFirst}
	rig.r.apply = func(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) *pluginv1.WatchSyncApplyEventsResponse {
		rig.mu.Lock()
		rig.tries = append(rig.tries, time.Since(rig.start))
		rig.mu.Unlock()
		return rig.answer(ctx, req)
	}
	return rig
}

func (rig *retryRig) answer(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) *pluginv1.WatchSyncApplyEventsResponse {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	response := &pluginv1.WatchSyncApplyEventsResponse{}
	for _, event := range req.GetEvents() {
		result := &pluginv1.WatchSyncApplyResult{EventId: event.GetEventId(), Fault: rig.fault(event.GetWatchHistoryId())}
		if result.Fault == nil {
			rig.applied = append(rig.applied, event.GetWatchHistoryId())
			rig.r.pending.remove(ctx, []string{pendingKey(7, event)})
		}
		response.Results = append(response.Results, result)
	}
	return response
}

// silo delivers an event the way a call of Silo's does.
func (rig *retryRig) silo(event *pluginv1.WatchSyncEvent) {
	ctx := context.Background()
	req := &pluginv1.WatchSyncApplyEventsRequest{Context: authContext("7"), Events: []*pluginv1.WatchSyncEvent{event}}
	if event.GetCompleted() {
		rig.r.pending.add(ctx, []string{pendingKey(7, event)})
	}
	rig.r.keepFailed(ctx, req, rig.answer(ctx, req))
}

// set changes what AniList answers.
func (rig *retryRig) set(change func()) {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	change()
}

// sleep lets time pass and the retries due by then finish.
func (rig *retryRig) sleep(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func (rig *retryRig) idle() bool {
	rig.r.mu.Lock()
	defer rig.r.mu.Unlock()
	return !rig.r.running && len(rig.r.queue) == 0
}

func temporaryFault() *pluginv1.WatchSyncFault {
	return &pluginv1.WatchSyncFault{Code: pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY}
}

func TestFailedPlayIsRetriedSoonAfterTheFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := true
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault {
			if down {
				return temporaryFault()
			}
			return nil
		})
		rig.silo(completedStop("a", 3))
		rig.set(func() { down = false })
		rig.sleep(playRetryFirst + time.Second)
		if !slices.Equal(rig.applied, []string{"a"}) || !rig.idle() {
			t.Fatalf("applied = %v, idle = %v", rig.applied, rig.idle())
		}
		rig.sleep(2 * time.Hour)
		if len(rig.tries) != 1 {
			t.Fatalf("tries = %v", rig.tries)
		}
	})
}

func TestOutageCostsOneTryPerRoundAndEndsWithEveryPlay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := true
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault {
			if down {
				return temporaryFault()
			}
			return nil
		})
		for i := range 20 {
			rig.silo(completedStop(fmt.Sprint(i), 3))
		}
		rig.sleep(30 * time.Minute)
		if len(rig.tries) > 18 {
			t.Fatalf("%d tries in 30 minutes: %v", len(rig.tries), rig.tries)
		}
		rig.set(func() { down = false })
		rig.sleep(playRetryMax)
		if len(rig.applied) != 20 || !rig.idle() {
			t.Fatalf("%d plays applied, idle = %v", len(rig.applied), rig.idle())
		}
	})
}

func TestRetryWaitsOutARateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limited := true
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault {
			if limited {
				return &pluginv1.WatchSyncFault{Code: pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED, RetryAfter: durationpb.New(time.Minute)}
			}
			return nil
		})
		rig.silo(completedStop("a", 3))
		rig.set(func() { limited = false })
		rig.sleep(2 * time.Minute)
		if len(rig.tries) != 1 || rig.tries[0] < time.Minute || len(rig.applied) != 1 {
			t.Fatalf("tries = %v, applied = %v", rig.tries, rig.applied)
		}
	})
}

func TestPlayThatKeepsFailingDoesNotHoldUpOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := true
		rig := newRetryRig(func(id string) *pluginv1.WatchSyncFault {
			if down || id == "bad" {
				return temporaryFault()
			}
			return nil
		})
		for _, id := range []string{"bad", "a", "b"} {
			rig.silo(completedStop(id, 3))
		}
		rig.set(func() { down = false })
		rig.sleep(time.Minute)
		if !slices.Equal(rig.applied, []string{"a", "b"}) {
			t.Fatalf("applied = %v", rig.applied)
		}
		rig.sleep(playRetryFor + playRetryMax) // the failing play is given up
	})
}

func TestRetriesEndUnlessSiloSendsThePlayAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault { return temporaryFault() })
		rig.silo(completedStop("a", 3))
		rig.sleep(50 * time.Minute)
		rig.silo(reconciledMark("a", 3))
		rig.sleep(50 * time.Minute)
		if rig.idle() {
			t.Fatal("Silo sent the play again, so its hour starts again")
		}
		rig.sleep(15 * time.Minute)
		tries := len(rig.tries)
		rig.sleep(2 * time.Hour)
		if !rig.idle() || len(rig.tries) != tries {
			t.Fatalf("still trying: idle = %v, %d more tries", rig.idle(), len(rig.tries)-tries)
		}
	})
}

func TestOnlyFailedFinishedPlaysAreRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		code := pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault { return &pluginv1.WatchSyncFault{Code: code} })
		rig.silo(reconciledMark("by-hand", 3))
		rating := reconciledMark("rating", 3)
		rating.Operation = pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING
		rig.silo(rating)
		rig.set(func() { code = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL })
		rig.silo(completedStop("expired-token", 3))
		if !rig.idle() {
			t.Fatal("nothing here may be retried")
		}
	})
}

// A play Silo's own sync delivered first is no longer pending.
func TestPlayDeliveredBySiloIsNotSentAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault { return temporaryFault() })
		rig.silo(completedStop("a", 3))
		rig.set(func() { rig.fault = func(string) *pluginv1.WatchSyncFault { return nil } })
		rig.silo(reconciledMark("a", 3))
		rig.sleep(time.Minute)
		if len(rig.tries) != 0 || !rig.idle() {
			t.Fatalf("tries = %v, idle = %v", rig.tries, rig.idle())
		}
	})
}

// Silo's sync can send a play while its retry is under way.
func TestPlaySentAgainDuringItsRetryIsKeptOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault { return temporaryFault() })
		apply := rig.r.apply
		rig.r.apply = func(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) *pluginv1.WatchSyncApplyEventsResponse {
			time.Sleep(10 * time.Second)
			return apply(ctx, req)
		}
		rig.silo(completedStop("a", 3))
		rig.sleep(playRetryFirst + time.Second)
		rig.silo(reconciledMark("a", 3))
		rig.sleep(10 * time.Second)
		rig.r.mu.Lock()
		queued := len(rig.r.queue)
		rig.r.mu.Unlock()
		if queued != 1 {
			t.Fatalf("%d copies of the play are kept", queued)
		}
		rig.set(func() { rig.fault = func(string) *pluginv1.WatchSyncFault { return nil } })
		rig.sleep(playRetryMax)
		if !slices.Equal(rig.applied, []string{"a"}) || !rig.idle() {
			t.Fatalf("applied = %v, idle = %v", rig.applied, rig.idle())
		}
	})
}

// The whole path: a stop that meets one failed request reaches AniList
// without another call from Silo, and its later mark changes nothing.
func TestStopReachesAniListAfterOneFailedRequest(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	fake := flakyAniList(t, &down)
	srv := &server{mappings: featureMappingClient(), status: newTestStatus(), pending: pendingWith(&memoryStore{})}
	srv.retries = newPlayRetries(srv)
	srv.retries.store, srv.retries.first = func() instanceStore { return nil }, 20*time.Millisecond

	if result := applyOne(t, srv, completedStop("history-1", 3)); result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY {
		t.Fatalf("stop = %v", result)
	}
	down.Store(false)
	for deadline := time.Now().Add(20 * time.Second); srv.pending.has(context.Background(), "7:history-1"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the play was not retried")
		}
	}
	mutations := fake.mutations()
	if len(mutations) != 1 || mutations[0].Variables["progress"] != float64(3) {
		t.Fatalf("mutations = %#v", mutations)
	}
	if result := applyOne(t, srv, reconciledMark("history-1", 3)); result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE {
		t.Fatalf("Silo's later mark = %v", result)
	}
}
