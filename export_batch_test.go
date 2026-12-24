package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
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
	"github.com/crowquillx/silo-anilist-sync/mapping"
)

const (
	statusApplied  = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED
	statusNoChange = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
	statusRejected = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED
	statusRetry    = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY
)

// applyEvent applies one event as a batch of its own.
func applyEvent(ctx context.Context, client *anilist.Client, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, behavior watchBehavior) *pluginv1.WatchSyncApplyResult {
	export, result := planEvent(ctx, dataset, event, behavior, false, nil)
	if export == nil {
		return result
	}
	batch := &exportBatch{client: client, locks: &entryLocks{}, onlyExisting: behavior.onlyExistingEntries, exports: []*plannedExport{export}}
	if fault := batch.apply(ctx); fault != nil {
		return &pluginv1.WatchSyncApplyResult{EventId: event.GetEventId(), Status: pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY, Fault: fault}
	}
	return batch.result(export)
}

// listedAnime is an entry of batchAniList's list.
type listedAnime struct {
	id, progress, repeat, score int
	status                      string
}

// batchAniList is an AniList with one user's list. It answers in memory and
// takes delay per request.
type batchAniList struct {
	mu       sync.Mutex
	delay    time.Duration
	episodes map[int]int // 0 is an unknown count; an absent anime does not exist
	list     map[int]*listedAnime
	requests []graphQLRequest
	// fail answers a request, numbered from 1, in AniList's place. With
	// commit the request still takes effect, as when a connection drops
	// before the answer arrives.
	fail func(n int, request graphQLRequest) (status int, message string, commit bool)
}

func (f *batchAniList) RoundTrip(req *http.Request) (*http.Response, error) {
	var request graphQLRequest
	if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
		return nil, err
	}
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, request)
	if f.fail != nil {
		if status, message, commit := f.fail(len(f.requests), request); status != 0 {
			if commit {
				f.answer(request)
				return nil, errors.New(message)
			}
			return jsonResponse(req, status, map[string]any{"errors": []any{map[string]any{"message": message}}}), nil
		}
	}
	status, body := f.answer(request)
	return jsonResponse(req, status, body), nil
}

func jsonResponse(req *http.Request, status int, body any) *http.Response {
	data, _ := json.Marshal(body)
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(data))), Request: req}
}

func (f *batchAniList) answer(request graphQLRequest) (int, any) {
	number := func(name string) (int, bool) {
		value, ok := request.Variables[name].(float64)
		return int(value), ok
	}
	if strings.Contains(request.Query, "SaveMediaListEntry") {
		var entry *listedAnime
		if mediaID, ok := number("mediaId"); ok {
			if entry = f.list[mediaID]; entry == nil {
				entry = &listedAnime{id: 1000 + mediaID}
				f.list[mediaID] = entry
			}
		} else {
			id, _ := number("id")
			for _, listed := range f.list {
				if listed.id == id {
					entry = listed
				}
			}
		}
		for name, field := range map[string]*int{"progress": &entry.progress, "repeat": &entry.repeat, "scoreRaw": &entry.score} {
			if value, ok := number(name); ok {
				*field = value
			}
		}
		if status, ok := request.Variables["status"].(string); ok {
			entry.status = status
		}
		return http.StatusOK, map[string]any{"data": map[string]any{"SaveMediaListEntry": map[string]any{"id": entry.id}}}
	}
	media := func(id int) map[string]any {
		node := map[string]any{"id": id, "episodes": nil, "mediaListEntry": nil}
		if count := f.episodes[id]; count > 0 {
			node["episodes"] = count
		}
		if e := f.list[id]; e != nil {
			node["mediaListEntry"] = map[string]any{"id": e.id, "progress": e.progress, "status": e.status, "repeat": e.repeat, "score": e.score}
		}
		return node
	}
	if ids, ok := request.Variables["ids"].([]any); ok {
		found := []any{}
		for _, id := range ids {
			if _, ok := f.episodes[int(id.(float64))]; ok {
				found = append(found, media(int(id.(float64))))
			}
		}
		return http.StatusOK, map[string]any{"data": map[string]any{"Page": map[string]any{"media": found}}}
	}
	id, _ := number("id")
	if _, ok := f.episodes[id]; !ok {
		return http.StatusNotFound, map[string]any{"data": nil, "errors": []any{map[string]any{"message": "Not Found."}}}
	}
	return http.StatusOK, map[string]any{"data": map[string]any{"Media": media(id)}}
}

func (f *batchAniList) state() string {
	var out strings.Builder
	for id := range 100 {
		if e := f.list[id]; e != nil {
			fmt.Fprintf(&out, "%d:%s/%d/repeat %d/score %d ", id, e.status, e.progress, e.repeat, e.score)
		}
	}
	return out.String()
}

func (f *batchAniList) count() (reads, writes int) {
	for _, request := range f.requests {
		if strings.Contains(request.Query, "SaveMediaListEntry") {
			writes++
		} else {
			reads++
		}
	}
	return reads, writes
}

// batchMappings maps TVDB show n season 1 to AniList n, show 91 to AniList 1
// and 2, and TMDB movie 50 to AniList 50. TVDB show 95 needs ARM.
func batchMappings() mappingTransport {
	var out strings.Builder
	out.WriteString(`{"$meta":{"schema_version":"3.0.0"},"tvdb_show:91:s1":{"anilist:1":{"1-24":"1-24"},"anilist:2":{"1-24":"1-24"}},"tmdb_movie:50":{"anilist:50":{}}`)
	for show := 1; show <= 40; show++ {
		fmt.Fprintf(&out, `,"tvdb_show:%d:s1":{"anilist:%d":{"1-24":"1-24"}}`, show, show)
	}
	return mappingTransport(out.String() + "}")
}

func newBatchServer(f *batchAniList) *server {
	return &server{
		mappings: mapping.NewClient(&http.Client{Transport: batchMappings()}), status: newTestStatus(),
		pending: pendingWith(&memoryStore{}), anilistHTTP: &http.Client{Transport: f},
	}
}

func showEvent(id string, show int, episode int32) *pluginv1.WatchSyncEvent {
	event := episodeEvent(id, episode)
	event.Media.SeriesExternalIds = map[string]string{"tvdb": fmt.Sprint(show)}
	return event
}

func applyBatch(t *testing.T, srv *server, ctx context.Context, events ...*pluginv1.WatchSyncEvent) *pluginv1.WatchSyncApplyEventsResponse {
	t.Helper()
	response, err := srv.ApplyEvents(ctx, &pluginv1.WatchSyncApplyEventsRequest{Context: authContext("7"), Events: events})
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func wantStatuses(t *testing.T, response *pluginv1.WatchSyncApplyEventsResponse, want ...pluginv1.WatchSyncApplyStatus) {
	t.Helper()
	var got []pluginv1.WatchSyncApplyStatus
	for _, result := range response.GetResults() {
		got = append(got, result.GetStatus())
	}
	if response.GetFault() != nil || !slices.Equal(got, want) {
		t.Fatalf("statuses = %v, want %v; response = %v", got, want, response)
	}
}

func TestSeasonTakesOneReadAndOneWrite(t *testing.T) {
	for _, count := range []int32{1, 24} {
		fake := &batchAniList{episodes: map[int]int{1: 24}, list: map[int]*listedAnime{}}
		var events []*pluginv1.WatchSyncEvent
		for episode := int32(1); episode <= count; episode++ {
			events = append(events, showEvent(fmt.Sprint(episode), 1, episode))
		}
		response := applyBatch(t, newBatchServer(fake), context.Background(), events...)
		wantStatuses(t, response, slices.Repeat([]pluginv1.WatchSyncApplyStatus{statusApplied}, int(count))...)
		// One anime is read with the Media query, not a page.
		if reads, writes := fake.count(); reads != 1 || writes != 1 || !strings.Contains(fake.requests[0].Query, "Media(id: $id") {
			t.Fatalf("%d events: requests = %v", count, fake.requests)
		}
		if fake.list[1].progress != int(count) || (fake.list[1].status == "COMPLETED") != (count == 24) {
			t.Fatalf("list = %s", fake.state())
		}
	}
}

func TestReadsCoverTwelveAnimeAndConfirmOmittedOnes(t *testing.T) {
	fake := &batchAniList{episodes: map[int]int{}, list: map[int]*listedAnime{}}
	var events []*pluginv1.WatchSyncEvent
	want := slices.Repeat([]pluginv1.WatchSyncApplyStatus{statusApplied}, 24)
	for show := 1; show <= 24; show++ {
		if show != 5 {
			fake.episodes[show] = 12
		}
		events = append(events, showEvent(fmt.Sprint(show), show, 1))
	}
	want[4] = statusRejected
	response := applyBatch(t, newBatchServer(fake), context.Background(), events...)
	wantStatuses(t, response, want...)
	if message := response.GetResults()[4].GetFault().GetSafeMessage(); message != "AniList rejected the request (HTTP 404; AniList GraphQL: Not Found.)" {
		t.Fatalf("missing anime = %q", message)
	}
	var pages []int
	for _, request := range fake.requests {
		if ids, ok := request.Variables["ids"].([]any); ok {
			pages = append(pages, len(ids))
		}
	}
	if reads, writes := fake.count(); !slices.Equal(pages, []int{12, 12}) || reads != 3 || writes != 23 {
		t.Fatalf("pages = %v, reads = %d, writes = %d", pages, reads, writes)
	}
}

// A page AniList refuses must not reject plays that it accepts one by one.
func TestRefusedPageIsReadOneByOne(t *testing.T) {
	fake := &batchAniList{episodes: map[int]int{1: 12, 2: 12}, list: map[int]*listedAnime{}}
	fake.fail = func(_ int, request graphQLRequest) (int, string, bool) {
		if strings.Contains(request.Query, "Page(") {
			return http.StatusBadRequest, "validation", false
		}
		return 0, "", false
	}
	response := applyBatch(t, newBatchServer(fake), context.Background(), showEvent("a", 1, 3), showEvent("b", 2, 4))
	wantStatuses(t, response, statusApplied, statusApplied)
	if fake.list[1].progress != 3 || fake.list[2].progress != 4 {
		t.Fatalf("list = %s", fake.state())
	}
}

// batchCase is a random list and events that touch one, several, missing and
// too short anime.
type batchCase struct {
	episodes     map[int]int
	list         map[int]listedAnime
	events       []*pluginv1.WatchSyncEvent
	onlyExisting bool
}

func randomBatchCase(r *rand.Rand) batchCase {
	c := batchCase{episodes: map[int]int{50: 1}, list: map[int]listedAnime{}, onlyExisting: r.Intn(3) == 0}
	statuses := []string{"CURRENT", "PLANNING", "PAUSED", "DROPPED", "REPEATING", "COMPLETED"}
	for _, id := range []int{1, 2, 50} {
		if id != 50 {
			c.episodes[id] = []int{0, 3, 4, 5, 6}[r.Intn(5)]
		}
		if r.Intn(4) > 0 {
			c.list[id] = listedAnime{id: 500 + id, status: statuses[r.Intn(6)], progress: r.Intn(5), repeat: r.Intn(2), score: 10 * r.Intn(11)}
		}
	}
	for i := range 1 + r.Intn(8) {
		id := fmt.Sprint(i)
		switch r.Intn(4) {
		case 0:
			c.events = append(c.events, movieRatingEvent(id, "50", pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING, int32(1+r.Intn(10))))
		case 1:
			event := movieRatingEvent(id, "50", pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING, 0)
			if r.Intn(2) == 0 {
				event.Operation = pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED
				event.Origin = pluginv1.WatchSyncOrigin_WATCH_SYNC_ORIGIN_PLAYBACK_COMPLETION
			}
			c.events = append(c.events, event)
		default:
			// AniList does not have anime 3.
			c.events = append(c.events, showEvent(id, []int{1, 2, 3, 91, 91}[r.Intn(5)], int32(1+r.Intn(7))))
		}
	}
	return c
}

func (c batchCase) aniList() *batchAniList {
	fake := &batchAniList{episodes: c.episodes, list: map[int]*listedAnime{}}
	for id, entry := range c.list {
		fake.list[id] = &entry
	}
	return fake
}

// send delivers the events in batches of the given size until none is left to
// retry, and returns each event's last result.
func (c batchCase) send(t *testing.T, srv *server, fake *batchAniList, size int) map[string]string {
	t.Helper()
	srv.anilistHTTP = &http.Client{Transport: fake}
	auth := authContext("7")
	auth.ConnectionSettings = map[string]string{"only_existing_entries": fmt.Sprint(c.onlyExisting)}
	results := make(map[string]string)
	left := c.events
	for range 5 {
		var again []*pluginv1.WatchSyncEvent
		for events := range slices.Chunk(left, size) {
			response, err := srv.ApplyEvents(context.Background(), &pluginv1.WatchSyncApplyEventsRequest{Context: auth, Events: events})
			if err != nil {
				t.Fatal(err)
			}
			if response.GetFault() != nil {
				again = append(again, events...)
				continue
			}
			for i, result := range response.GetResults() {
				results[result.GetEventId()] = fmt.Sprint(result.GetStatus(), result.GetFault().GetCode(), result.GetFault().GetSafeMessage())
				if result.GetStatus() == statusRetry {
					again = append(again, events[i])
				}
			}
		}
		if left = again; len(left) == 0 {
			return results
		}
	}
	t.Fatalf("events still not settled: %v", results)
	return nil
}

func TestBatchMatchesEventsSentOneByOne(t *testing.T) {
	r, srv := rand.New(rand.NewSource(1)), newBatchServer(nil)
	for range 1500 {
		c := randomBatchCase(r)
		single, batch := c.aniList(), c.aniList()
		want, got := c.send(t, srv, single, 1), c.send(t, srv, batch, len(c.events))
		if fmt.Sprint(got) != fmt.Sprint(want) || batch.state() != single.state() {
			t.Fatalf("list %v, episodes %v, only existing %v, events %v\none by one: %s %v\nbatch: %s %v",
				c.list, c.episodes, c.onlyExisting, c.events, single.state(), want, batch.state(), got)
		}
		if len(batch.requests) > len(single.requests)+1 {
			t.Fatalf("batch took %d requests, one by one %d", len(batch.requests), len(single.requests))
		}
	}
}

// Whatever request fails, sending the retried events again must end in the
// state an undisturbed batch reaches, with a rewatch counted once.
func TestBatchRecoversFromAFailureAtAnyRequest(t *testing.T) {
	r, srv := rand.New(rand.NewSource(2)), newBatchServer(nil)
	for name, failure := range map[string]struct {
		status  int
		message string
		commit  bool
	}{
		"dropped after commit": {1, "connection reset by peer", true},
		"bad gateway":          {http.StatusBadGateway, "bad gateway", false},
		"rejected token":       {http.StatusBadRequest, "Invalid token", false},
	} {
		for range 200 {
			c := randomBatchCase(r)
			undisturbed := c.aniList()
			want := c.send(t, srv, undisturbed, len(c.events))
			for at := 1; at <= len(undisturbed.requests); at++ {
				fake := c.aniList()
				fake.fail = func(n int, _ graphQLRequest) (int, string, bool) {
					if n != at {
						return 0, "", false
					}
					return failure.status, failure.message, failure.commit
				}
				got := c.send(t, srv, fake, len(c.events))
				if fake.state() != undisturbed.state() {
					t.Fatalf("%s at request %d: list %v, only existing %v, events %v\nwant %s %v\ngot %s %v",
						name, at, c.list, c.onlyExisting, c.events, undisturbed.state(), want, fake.state(), got)
				}
			}
		}
	}
}

func TestFailedWriteRetriesOnlyTheEventsRelyingOnIt(t *testing.T) {
	fake := &batchAniList{episodes: map[int]int{1: 12, 2: 3}, list: map[int]*listedAnime{
		1: {id: 501, progress: 2, status: "CURRENT"}, 2: {id: 502, progress: 1, status: "CURRENT"},
	}}
	fake.fail = func(_ int, request graphQLRequest) (int, string, bool) {
		if request.Variables["id"] == float64(501) {
			return http.StatusBadGateway, "bad gateway", false
		}
		return 0, "", false
	}
	srv := newBatchServer(fake)
	events := []*pluginv1.WatchSyncEvent{
		showEvent("already there", 1, 2),
		showEvent("raises", 1, 5),
		showEvent("covered by the raise", 1, 4),
		showEvent("other anime", 2, 3),
		showEvent("rejected on the other", 91, 6), // progress 6 of 3 on anime 2
		showEvent("rejected on its only anime", 2, 9),
	}
	for _, event := range events {
		event.WatchHistoryId = event.GetEventId()
		event.Operation, event.Completed = pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP, true
	}
	response := applyBatch(t, srv, context.Background(), events...)
	wantStatuses(t, response, statusApplied, statusRetry, statusRetry, statusApplied, statusRetry, statusRejected)

	// Only the retried plays stay pending, and the status page counts each
	// event once.
	for i, event := range events {
		retried := response.GetResults()[i].GetStatus() == statusRetry
		if srv.pending.has(context.Background(), "7:"+event.GetEventId()) != retried {
			t.Errorf("%s: pending must be %v", event.GetEventId(), retried)
		}
	}
	state, accounts := srv.status.snapshot(context.Background())
	if e := accounts[0].Exports; e.Applied != 2 || e.Retried != 3 || e.Rejected != 1 || len(state.Problems) != 4 || accounts[0].LastError == "" {
		t.Fatalf("exports = %+v, problems = %v, last error = %q", e, state.Problems, accounts[0].LastError)
	}
}

func TestTokenRejectedMidBatchKeepsUnfinishedPlays(t *testing.T) {
	fake := &batchAniList{episodes: map[int]int{1: 12, 2: 12}, list: map[int]*listedAnime{}}
	fake.fail = func(n int, _ graphQLRequest) (int, string, bool) {
		if n >= 3 {
			return http.StatusBadRequest, "Invalid token", false
		}
		return 0, "", false
	}
	srv := newBatchServer(fake)
	first, second := completedStop("first", 3), completedStop("second", 3)
	first.Media.SeriesExternalIds, second.Media.SeriesExternalIds = map[string]string{"tvdb": "1"}, map[string]string{"tvdb": "2"}
	response := applyBatch(t, srv, context.Background(), first, second)
	if response.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL || len(response.GetResults()) != 0 || len(fake.requests) != 3 {
		t.Fatalf("response = %v after %d requests", response, len(fake.requests))
	}
	if !srv.pending.has(context.Background(), "7:first") || !srv.pending.has(context.Background(), "7:second") {
		t.Fatal("a failed batch must leave its plays pending")
	}
	_, accounts := srv.status.snapshot(context.Background())
	if !accounts[0].NeedsReconnect || accounts[0].Exports.Applied != 1 {
		t.Fatalf("account = %+v", accounts[0])
	}
	// The locks are free again.
	fake.fail = nil
	wantStatuses(t, applyBatch(t, srv, context.Background(), first, second), statusApplied, statusApplied)
}

func TestVerifiedZeroStopsJoinTheBatch(t *testing.T) {
	silo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/profiles" {
			_, _ = w.Write([]byte(`{"items":[{"id":"profile-a","is_primary":true}]}`))
			return
		}
		id, versions := strings.CutSuffix(strings.TrimPrefix(r.URL.Path, "/api/v2/catalog/items/"), "/versions")
		if versions {
			_, _ = w.Write([]byte(`{"items":[{"file_name":"Show.mkv"}]}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"content_id": id, "user_state": map[string]any{"played": id != "unwatched"}})
	}))
	defer silo.Close()
	fake := &batchAniList{episodes: map[int]int{1: 12}, list: map[int]*listedAnime{}}
	var events []*pluginv1.WatchSyncEvent
	for i, id := range []string{"watched-1", "watched-2", "unwatched"} {
		event := completedStop(id, int32(i+1))
		event.Completed, event.DurationSeconds = false, 1450
		event.Media.MediaItemId, event.Media.SeriesExternalIds = id, map[string]string{"tvdb": "1"}
		events = append(events, event)
	}
	response, err := newBatchServer(fake).ApplyEvents(context.Background(), &pluginv1.WatchSyncApplyEventsRequest{Context: verifiedContext(silo.URL), Events: events})
	if err != nil {
		t.Fatal(err)
	}
	wantStatuses(t, response, statusApplied, statusApplied, statusNoChange)
	if len(fake.requests) != 2 || fake.list[1].progress != 2 {
		t.Fatalf("requests = %v, list = %s", fake.requests, fake.state())
	}
}

func TestBatchDefersWhatTheDeadlineCuts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A request takes as long as one with AniList's pacing before it.
		fake := &batchAniList{delay: 5 * time.Second, episodes: map[int]int{}, list: map[int]*listedAnime{}}
		var events []*pluginv1.WatchSyncEvent
		for show := 1; show <= 24; show++ {
			fake.episodes[show] = 12
			events = append(events, showEvent(fmt.Sprint(show), show, 1))
		}
		srv := newBatchServer(fake)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		response := applyBatch(t, srv, ctx, events...)
		if ctx.Err() != nil {
			t.Fatal("the call outlived its deadline")
		}
		applied := 0
		for i, result := range response.GetResults() {
			if written := fake.list[i+1] != nil; written != (result.GetStatus() == statusApplied) {
				t.Fatalf("event %d: written = %v, result = %v", i+1, written, result)
			}
			if result.GetStatus() == statusApplied {
				applied++
			} else if result.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED {
				t.Fatalf("event %d = %v", i+1, result)
			}
		}
		// 22 requests start before 107 s: 2 reads and 20 writes.
		if applied != 20 {
			t.Fatalf("applied %d events", applied)
		}
		if state, _ := srv.status.snapshot(context.Background()); len(state.Problems) != 0 {
			t.Fatalf("deferred events are not problems: %v", state.Problems)
		}
	})
}

// hangingARM is the mapping data plus an Anime-Lists show only ARM can map,
// with an ARM that never answers.
type hangingARM struct{ mappingTransport }

func (h hangingARM) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.String() == mapping.DefaultAnimeListsURL {
		body := `<anime-list><anime anidbid="23" tvdbid="95" defaulttvdbseason="1"/></anime-list>`
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
	}
	if strings.HasPrefix(req.URL.String(), mapping.DefaultARMURL) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
	return h.mappingTransport.RoundTrip(req)
}

func TestHangingMappingServiceDoesNotStarveTheBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := &batchAniList{delay: 2 * time.Second, episodes: map[int]int{1: 12, 2: 12}, list: map[int]*listedAnime{}}
		srv := newBatchServer(fake)
		srv.mappings = mapping.NewClient(&http.Client{Transport: hangingARM{batchMappings()}, Timeout: 30 * time.Second})
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		response := applyBatch(t, srv, ctx, showEvent("mapped", 1, 1),
			showEvent("arm 1", 95, 1), showEvent("arm 2", 95, 2), showEvent("arm 3", 95, 3), showEvent("late", 2, 1))
		wantStatuses(t, response, statusApplied, statusRetry, statusRetry, statusRetry, statusRetry)
		if message := response.GetResults()[1].GetFault().GetSafeMessage(); !strings.Contains(message, "mapping service") {
			t.Fatalf("message = %q", message)
		}
		if ctx.Err() != nil || response.GetResults()[4].GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED {
			t.Fatalf("response = %v", response)
		}
	})
}

// A play that finishes while a batch holds an older copy of its anime must
// keep its progress, and must not wait near Silo's 120 s deadline.
func TestLivePlayDuringABatchKeepsItsProgress(t *testing.T) {
	var slowest time.Duration
	for arrival := time.Duration(0); arrival < 70*time.Second; arrival += 500 * time.Millisecond {
		synctest.Test(t, func(t *testing.T) {
			fake := &batchAniList{delay: 2500 * time.Millisecond, episodes: map[int]int{}, list: map[int]*listedAnime{}}
			var events []*pluginv1.WatchSyncEvent
			for show := 1; show <= 24; show++ {
				fake.episodes[show] = 12
				events = append(events, showEvent(fmt.Sprint(show), show, 1))
			}
			srv := newBatchServer(fake)
			var running sync.WaitGroup
			running.Go(func() { applyBatch(t, srv, context.Background(), events...) })
			time.Sleep(arrival)
			start := time.Now()
			wantStatuses(t, applyBatch(t, srv, context.Background(), showEvent("live", 10, 5)), statusApplied)
			slowest = max(slowest, time.Since(start))
			running.Wait()
			if fake.list[10].progress != 5 {
				t.Fatalf("play at %v: progress lowered to %d", arrival, fake.list[10].progress)
			}
		})
	}
	// Thirteen requests of the batch, then its own two.
	if slowest > 15*2500*time.Millisecond {
		t.Fatalf("a play waited %v", slowest)
	}
}

func TestEntryLocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var locks entryLocks
		ctx := context.Background()
		unlock, err := locks.lock(ctx, 7, []int{1, 2})
		if err != nil {
			t.Fatal(err)
		}
		// Another account's entry for the same anime is another lock.
		other, err := locks.lock(ctx, 8, []int{1, 2})
		if err != nil {
			t.Fatal(err)
		}
		other(1, 2)

		short, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		partial, err := locks.lock(short, 7, []int{0, 2, 3})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v", err)
		}
		partial(0, 2, 3)

		// Overlapping calls all get through, and nothing stays behind.
		var running sync.WaitGroup
		for _, ids := range [][]int{{1, 2, 3}, {2, 3}, {1, 3}, {3}} {
			running.Go(func() {
				release, err := locks.lock(ctx, 7, ids)
				if err != nil {
					t.Error(err)
				}
				time.Sleep(time.Second)
				release(ids...)
				release(ids...)
			})
		}
		unlock(1)
		unlock(2)
		running.Wait()
		if len(locks.held) != 0 {
			t.Fatalf("held = %v", locks.held)
		}
	})
}

// A call that cannot get an entry in time hands the event back while it can
// still answer.
func TestLockedEntryIsDeferredBeforeTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := &batchAniList{episodes: map[int]int{1: 12}, list: map[int]*listedAnime{}}
		srv := newBatchServer(fake)
		unlock, _ := srv.entryLocks.lock(context.Background(), 7, []int{1})
		defer unlock(1)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		response := applyBatch(t, srv, ctx, showEvent("a", 1, 1))
		if ctx.Err() != nil || response.GetResults()[0].GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED || len(fake.requests) != 0 {
			t.Fatalf("response = %v", response)
		}
	})
}
