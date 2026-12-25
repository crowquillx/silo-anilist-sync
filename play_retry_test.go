package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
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

// userEntry is AniList with one twelve-episode anime on the user's list.
type userEntry struct {
	mu       sync.Mutex
	status   string
	progress int
	repeat   int
	writes   int
	failing  bool
	delay    time.Duration
	// rejected are the tokens AniList no longer accepts, and used counts the
	// requests with each token.
	rejected map[string]bool
	used     map[string]int
}

func (l *userEntry) RoundTrip(req *http.Request) (*http.Response, error) {
	var request graphQLRequest
	if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
		return nil, err
	}
	l.mu.Lock()
	delay := l.delay
	l.mu.Unlock()
	select {
	case <-time.After(delay):
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	token := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
	if l.used == nil {
		l.used = make(map[string]int)
	}
	l.used[token]++
	recorder := httptest.NewRecorder()
	switch {
	case l.rejected[token]:
		recorder.WriteHeader(http.StatusBadRequest)
		writeJSON(recorder, map[string]any{"errors": []map[string]any{{"message": "Invalid token"}}})
	case l.failing:
		recorder.WriteHeader(http.StatusBadGateway)
	case strings.Contains(request.Query, "SaveMediaListEntry"):
		l.writes++
		if progress, ok := request.Variables["progress"].(float64); ok {
			l.progress = int(progress)
		}
		if status, ok := request.Variables["status"].(string); ok {
			l.status = status
		}
		if repeat, ok := request.Variables["repeat"].(float64); ok {
			l.repeat = int(repeat)
		}
		writeJSON(recorder, map[string]any{"data": map[string]any{"SaveMediaListEntry": map[string]any{"id": 1}}})
	default:
		writeJSON(recorder, mediaAnswer(map[string]any{"id": 1, "progress": l.progress, "status": l.status, "repeat": l.repeat, "score": 0}, 12))
	}
	return recorder.Result(), nil
}

func (l *userEntry) set(change func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	change()
}

func (l *userEntry) entry() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return fmt.Sprintf("%s %d repeat %d", l.status, l.progress, l.repeat)
}

// retryServer is a plugin process on the given AniList and saved state.
func retryServer(list *userEntry, store *memoryStore) *server {
	srv := &server{mappings: featureMappingClient(), status: newTestStatus(), pending: pendingWith(store), anilistHTTP: &http.Client{Transport: list}}
	srv.retries = newPlayRetries(srv)
	srv.retries.store = func() instanceStore { return nil }
	return srv
}

// sendAs is one of Silo's calls for a profile that sends manual marks as well.
func sendAs(srv *server, token string, events ...*pluginv1.WatchSyncEvent) *pluginv1.WatchSyncApplyEventsResponse {
	auth := authContext("7")
	auth.Credentials.AccessToken = token
	auth.ConnectionSettings = map[string]string{"sync_manual_watched": "true"}
	response, _ := srv.ApplyEvents(context.Background(), &pluginv1.WatchSyncApplyEventsRequest{Context: auth, Events: events})
	return response
}

func afterRetries(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// The whole path: a stop that meets one failed request reaches AniList
// without another call from Silo, and its later mark changes nothing.
func TestStopReachesAniListAfterOneFailedRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		list := &userEntry{status: "CURRENT", progress: 2, failing: true}
		srv := retryServer(list, &memoryStore{})
		if result := applyOne(t, srv, completedStop("history-1", 3)); result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY {
			t.Fatalf("stop = %v", result)
		}
		list.set(func() { list.failing = false })
		afterRetries(playRetryFirst + time.Second)
		if list.entry() != "CURRENT 3 repeat 0" {
			t.Fatalf("entry = %s", list.entry())
		}
		if result := applyOne(t, srv, reconciledMark("history-1", 3)); result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE {
			t.Fatalf("Silo's later mark = %v", result)
		}
	})
}

// Silo leaves an account out while it is deferred, so a play that ends then is
// lost. A rate limit must not defer it for as long as AniList's limit lasts,
// and a play that Silo sends meanwhile must wait for that limit.
func TestPlayThatEndsDuringARateLimitIsDelivered(t *testing.T) {
	onSimulatedTime(t, func(t *testing.T) {
		limitEnds, refused, progress := time.Now().Add(time.Minute), 0, 2
		var fake fakeAniList
		fake.serve(t, func(request graphQLRequest, w http.ResponseWriter) {
			if left := time.Until(limitEnds); left > 0 {
				refused++
				w.Header().Set("Retry-After", fmt.Sprint(int(left.Seconds())))
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			if saved, ok := request.Variables["progress"].(float64); ok {
				progress = int(saved)
			}
			writeJSON(w, mediaAnswer(map[string]any{"id": 1, "progress": progress, "status": "CURRENT"}, 12))
		})
		srv := retryServer(nil, &memoryStore{})
		srv.anilistHTTP = nil // the shared client, with its pacing

		var deferredUntil time.Time
		silo := func(event *pluginv1.WatchSyncEvent) {
			if time.Now().Before(deferredUntil) {
				t.Fatalf("Silo does not send %s: the account is deferred for another %v", event.GetWatchHistoryId(), time.Until(deferredUntil))
			}
			fault := applyOne(t, srv, event).GetFault()
			if fault.GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED {
				deferredUntil = time.Now().Add(fault.GetRetryAfter().AsDuration())
			}
		}
		silo(completedStop("a", 3))
		if deferredUntil.IsZero() {
			t.Fatal("the limit was not reported")
		}
		time.Sleep(10 * time.Second)
		silo(completedStop("b", 4))
		afterRetries(2 * time.Minute)
		if progress != 4 || refused != 1 {
			t.Fatalf("progress = %d after %d refused requests", progress, refused)
		}
	})
}

func TestImportReportsARateLimitBriefly(t *testing.T) {
	onSimulatedTime(t, func(t *testing.T) {
		var fake fakeAniList
		fake.serve(t, func(_ graphQLRequest, w http.ResponseWriter) {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
		})
		response, err := retryServer(nil, &memoryStore{}).ListRemoteState(context.Background(), &pluginv1.WatchSyncListRemoteStateRequest{Context: authContext("7")})
		fault := response.GetFault()
		if err != nil || fault.GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED || fault.GetRetryAfter().AsDuration() != siloRetryAfter {
			t.Fatalf("fault = %v, err = %v", fault, err)
		}
	})
}

// Silo sends a play it was told had failed again as a watched mark. Applying
// that after the plugin's own retry would undo what the user changed on
// AniList since, also when the plugin was restarted in between.
func TestEditAfterARetryIsKept(t *testing.T) {
	for _, test := range []struct {
		name    string
		episode int32
		edit    func(*userEntry)
	}{
		{"rewatch started", 12, func(l *userEntry) { l.status, l.progress = "REPEATING", 0 }},
		{"progress corrected", 3, func(l *userEntry) { l.progress = 2 }},
	} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, restart %v", test.name, restart), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					list := &userEntry{status: "CURRENT", progress: int(test.episode) - 1, failing: true}
					store := &memoryStore{}
					srv := retryServer(list, store)
					sendAs(srv, "token", completedStop("play", test.episode))
					list.set(func() { list.failing = false })
					afterRetries(playRetryFirst + time.Second)
					if list.writes != 1 {
						t.Fatalf("%d writes after the retry", list.writes)
					}
					list.set(func() { test.edit(list) })
					edited := list.entry()
					if restart {
						srv = retryServer(list, store)
					}
					// Silo sends it again when it did not get the answer, and a
					// late copy of the stop is the same play as well.
					for _, event := range []*pluginv1.WatchSyncEvent{reconciledMark("play", test.episode), reconciledMark("play", test.episode), completedStop("play", test.episode)} {
						time.Sleep(20 * time.Hour)
						if result := sendAs(srv, "token", event).GetResults()[0]; result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE {
							t.Fatalf("result = %v", result)
						}
					}
					if list.entry() != edited || list.writes != 1 {
						t.Fatalf("entry = %s after %d writes, want %s", list.entry(), list.writes, edited)
					}
					// A new mark in Silo has a watch history ID of its own.
					if result := sendAs(srv, "token", reconciledMark("marked-by-hand", test.episode)).GetResults()[0]; result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED {
						t.Fatalf("new mark = %v", result)
					}
				})
			})
		}
	}
}

// A plugin that stops after the AniList write and before saving leaves the
// play pending. Silo's mark then looks at AniList again and finds it there.
func TestPlayStaysPendingUntilItsRetryIsSaved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		list := &userEntry{status: "CURRENT", progress: 2, failing: true}
		store := &memoryStore{}
		srv := retryServer(list, store)
		applyOne(t, srv, completedStop("play", 3))
		before := &memoryStore{values: maps.Clone(store.values)}
		list.set(func() { list.failing = false })
		afterRetries(playRetryFirst + time.Second)
		if result := applyOne(t, retryServer(list, before), reconciledMark("play", 3)); result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED {
			t.Fatalf("result = %v", result)
		}
		if list.entry() != "CURRENT 3 repeat 0" || list.writes != 1 || list.used["token"] != 4 {
			t.Fatalf("entry = %s, requests = %v", list.entry(), list.used)
		}
	})
}

func needsReconnect(srv *server) bool {
	_, accounts := srv.status.snapshot(context.Background())
	return accounts[0].NeedsReconnect
}

func TestWaitingPlayUsesTheTokenOfAReconnect(t *testing.T) {
	reconnects := map[string]func(*server){
		"a call from Silo": func(srv *server) { sendAs(srv, "new", reconciledMark("other", 1)) },
		"a device code": func(srv *server) {
			srv.onAuthorized(context.Background(), anilist.Account{ID: 7, Name: "tester"}, "new")
		},
	}
	for name, reconnect := range reconnects {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				list := &userEntry{status: "CURRENT", progress: 2, failing: true}
				srv := retryServer(list, &memoryStore{})
				sendAs(srv, "old", completedStop("play", 3))
				used := list.used["old"]
				list.set(func() { list.failing, list.rejected = false, map[string]bool{"old": true} })
				reconnect(srv)
				afterRetries(playRetryFirst + time.Second)
				if list.entry() != "CURRENT 3 repeat 0" || list.used["old"] != used || needsReconnect(srv) {
					t.Fatalf("entry = %s, requests = %v, needs reconnect = %v", list.entry(), list.used, needsReconnect(srv))
				}
			})
		})
	}
}

// The old token's rejection can arrive after the reconnect.
func TestRejectionOfAnOutdatedTokenIsNotReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		list := &userEntry{status: "CURRENT", progress: 2, failing: true}
		srv := retryServer(list, &memoryStore{})
		sendAs(srv, "old", completedStop("play", 3))
		list.set(func() {
			list.failing, list.rejected, list.delay = false, map[string]bool{"old": true}, 5*time.Second
		})
		afterRetries(playRetryFirst + time.Second)
		srv.onAuthorized(context.Background(), anilist.Account{ID: 7, Name: "tester"}, "new")
		afterRetries(time.Minute)
		if list.used["old"] != 2 || list.entry() != "CURRENT 3 repeat 0" || needsReconnect(srv) {
			t.Fatalf("entry = %s, requests = %v, needs reconnect = %v", list.entry(), list.used, needsReconnect(srv))
		}
	})
}

func TestCredentialsReachOnlyTheirOwnConnection(t *testing.T) {
	credentials := func(user, token, profile string) *pluginv1.WatchSyncCredentials {
		return &pluginv1.WatchSyncCredentials{AccessToken: token, SecretAttributes: map[string]string{"user_id": user, "silo.profile_id": profile}}
	}
	r := &playRetries{}
	for _, play := range []struct{ user, capability, profile string }{{"7", "anilist", ""}, {"8", "anilist", ""}, {"7", siloVerifiedCapability, "a"}, {"7", siloVerifiedCapability, "b"}} {
		r.queue = append(r.queue, &retryPlay{auth: &pluginv1.WatchSyncAuthenticatedContext{CapabilityId: play.capability, Credentials: credentials(play.user, "old", play.profile)}})
	}
	r.useCredentials(siloVerifiedCapability, credentials("7", "new", "b"))
	r.useCredentials("anilist", credentials("8", "new", ""))
	var tokens []string
	for _, play := range r.queue {
		tokens = append(tokens, play.auth.GetCredentials().GetAccessToken())
	}
	if !slices.Equal(tokens, []string{"old", "new", "old", "new"}) {
		t.Fatalf("tokens = %v", tokens)
	}
}

func TestRejectedTokenEndsItsWaitingPlays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		list := &userEntry{status: "CURRENT", progress: 2, failing: true}
		srv := retryServer(list, &memoryStore{})
		for episode := int32(3); episode < 8; episode++ {
			sendAs(srv, "revoked", completedStop(fmt.Sprint(episode), episode))
		}
		sendAs(srv, "valid", completedStop("other", 8))
		// The last call brought a token for the same connection, so give the
		// others the revoked one back, as a second profile's plays have.
		srv.retries.mu.Lock()
		for _, play := range srv.retries.queue[:5] {
			play.auth.Credentials.AccessToken = "revoked"
		}
		srv.retries.mu.Unlock()
		used := list.used["revoked"]
		list.set(func() { list.failing, list.rejected = false, map[string]bool{"revoked": true} })
		afterRetries(time.Minute)
		if list.used["revoked"] != used+1 || list.entry() != "CURRENT 8 repeat 0" {
			t.Fatalf("entry = %s, requests = %v", list.entry(), list.used)
		}
		// Silo sends the others once the account is connected again.
		if !srv.pending.has(context.Background(), "7:3") {
			t.Fatal("a play the token could not send must stay pending")
		}
	})
}

func TestLongRateLimitEndsTheRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault {
			return &pluginv1.WatchSyncFault{Code: pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED, RetryAfter: durationpb.New(24 * time.Hour)}
		})
		rig.silo(completedStop("a", 3))
		synctest.Wait()
		if len(rig.tries) != 0 || !rig.idle() {
			t.Fatalf("tries = %v, idle = %v", rig.tries, rig.idle())
		}
	})
}

func TestWaitingPlaysAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := true
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault {
			if down {
				return temporaryFault()
			}
			return nil
		})
		for i := range maxPlayRetries + 5 {
			rig.silo(completedStop(fmt.Sprint(i), 3))
		}
		rig.set(func() { down = false })
		rig.sleep(time.Minute)
		if len(rig.applied) != maxPlayRetries || !rig.idle() {
			t.Fatalf("%d plays applied, idle = %v", len(rig.applied), rig.idle())
		}
		if !rig.r.pending.has(context.Background(), fmt.Sprintf("7:%d", maxPlayRetries)) {
			t.Fatal("a play beyond the limit must stay pending for Silo's sync")
		}
	})
}

// Silo stops a plugin it has not used for 30 minutes.
func TestRetriesKeepThePluginRunningOnlyWhileTheyLast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault { return temporaryFault() })
		host := &memoryStore{}
		rig.r.store = func() instanceStore { return host }
		reads := func() int {
			host.mu.Lock()
			defer host.mu.Unlock()
			return host.reads
		}
		rig.silo(completedStop("a", 3))
		rig.sleep(playRetryFor / 2)
		if got := reads(); got < 5 {
			t.Fatalf("%d calls to Silo in 30 minutes", got)
		}
		rig.sleep(playRetryFor)
		ended := reads()
		rig.sleep(playRetryFor)
		if !rig.idle() || reads() != ended {
			t.Fatalf("idle = %v, %d calls after the end", rig.idle(), reads()-ended)
		}
	})
}

func TestStuckRetryEndsAfterItsTimeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newRetryRig(func(string) *pluginv1.WatchSyncFault { return temporaryFault() })
		started := time.Now()
		var took time.Duration
		apply := rig.r.apply
		rig.r.apply = func(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) *pluginv1.WatchSyncApplyEventsResponse {
			rig.set(func() { rig.fault = func(string) *pluginv1.WatchSyncFault { return nil } })
			if took == 0 {
				<-ctx.Done()
				took = time.Since(started) - playRetryFirst
				return &pluginv1.WatchSyncApplyEventsResponse{Fault: temporaryFault()}
			}
			return apply(ctx, req)
		}
		rig.silo(completedStop("a", 3))
		rig.sleep(5 * time.Minute)
		if took != playRetryCall || !slices.Equal(rig.applied, []string{"a"}) {
			t.Fatalf("the try took %v, applied = %v", took, rig.applied)
		}
	})
}

func TestStatusPageShowsAWaitingPlayOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		list := &userEntry{status: "CURRENT", progress: 2, failing: true}
		srv := retryServer(list, &memoryStore{})
		applyOne(t, srv, completedStop("play", 3))
		afterRetries(30 * time.Minute)
		if list.used["token"] < 10 {
			t.Fatalf("requests = %v", list.used)
		}
		state, accounts := srv.status.snapshot(context.Background())
		if len(state.Problems) != 1 || accounts[0].Exports.Retried != 1 {
			t.Fatalf("problems = %v, exports = %+v", state.Problems, accounts[0].Exports)
		}
		list.set(func() { list.failing = false })
		afterRetries(playRetryMax + time.Second)
		if _, accounts = srv.status.snapshot(context.Background()); accounts[0].Exports.Applied != 1 {
			t.Fatalf("exports = %+v", accounts[0].Exports)
		}
	})
}
