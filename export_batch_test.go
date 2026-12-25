package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
	"github.com/crowquillx/silo-anilist-sync/internal/testhttp"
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
	batch := &exportBatch{client: client, locks: &entryLocks{}, pages: &pageHints{}, onlyExisting: behavior.onlyExistingEntries, exports: []*plannedExport{export}}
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
	// page answers with other rows than the right one for an anime of a page.
	page func(id int, row map[string]any) []any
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
			id := int(id.(float64))
			if _, ok := f.episodes[id]; !ok {
				continue
			}
			if f.page != nil {
				found = append(found, f.page(id, media(id))...)
			} else {
				found = append(found, media(id))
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

// batchOf24 is 24 shows, already on the list or new, with episode 1 of each
// played.
func batchOf24(listed bool) (*batchAniList, []*pluginv1.WatchSyncEvent) {
	fake := &batchAniList{episodes: map[int]int{}, list: map[int]*listedAnime{}}
	var events []*pluginv1.WatchSyncEvent
	for show := 1; show <= 24; show++ {
		fake.episodes[show] = 12
		if listed {
			fake.list[show] = &listedAnime{id: 500 + show, status: "PLANNING"}
		}
		events = append(events, showEvent(fmt.Sprint(show), show, 1))
	}
	return fake, events
}

// readsOf returns how many anime each page asked for, and the anime read on
// their own.
func (f *batchAniList) readsOf() (pages, alone []int) {
	for _, request := range f.requests {
		if ids, ok := request.Variables["ids"].([]any); ok {
			pages = append(pages, len(ids))
		} else if !strings.Contains(request.Query, "SaveMediaListEntry") {
			alone = append(alone, int(request.Variables["id"].(float64)))
		}
	}
	return pages, alone
}

func TestPagesSettleOnlyWhatNeedsNoWrite(t *testing.T) {
	fake, events := batchOf24(true)
	for _, entry := range fake.list {
		entry.status, entry.progress = "CURRENT", 1
	}
	delete(fake.episodes, 5) // AniList does not have it
	delete(fake.list, 5)
	fake.list[10].progress = 0
	delete(fake.list, 20) // new
	srv := newBatchServer(fake)
	srv.pageHints.learn(7, true)
	want := slices.Repeat([]pluginv1.WatchSyncApplyStatus{statusApplied}, 24)
	want[4] = statusRejected
	response := applyBatch(t, srv, context.Background(), events...)
	wantStatuses(t, response, want...)
	if message := response.GetResults()[4].GetFault().GetSafeMessage(); message != "AniList rejected the request (HTTP 404; AniList GraphQL: Not Found.)" {
		t.Fatalf("missing anime = %q", message)
	}
	pages, alone := fake.readsOf()
	if _, writes := fake.count(); !slices.Equal(pages, []int{12, 12}) || !slices.Equal(alone, []int{5, 10, 20}) || writes != 2 {
		t.Fatalf("pages = %v, read alone = %v, writes = %d", pages, alone, writes)
	}
}

// Anime that need a write take a read and a write each and never a page.
func TestPagesAreReadOnlyWhereTheySaveRequests(t *testing.T) {
	for _, listed := range []bool{true, false} {
		fake, events := batchOf24(listed)
		srv := newBatchServer(fake)
		applyBatch(t, srv, context.Background(), events...)
		if reads, writes := fake.count(); reads != 24 || writes != 24 {
			t.Fatalf("listed %v: %d reads and %d writes", listed, reads, writes)
		}
		// All of it again: the first read shows that a page is worth it, for
		// this account and for later calls.
		fake.requests = nil
		applyBatch(t, srv, context.Background(), events...)
		applyBatch(t, srv, context.Background(), events...)
		if pages, alone := fake.readsOf(); !slices.Equal(pages, []int{12, 11, 12, 12}) || len(alone) != 1 {
			t.Fatalf("pages = %v, read alone = %v", pages, alone)
		}
		if srv.pageHints.worthwhile(8) {
			t.Fatal("another account's anime say nothing about this one's")
		}
		// A page that settles nothing is the last one.
		fake.requests, fake.list = nil, map[int]*listedAnime{}
		applyBatch(t, srv, context.Background(), events...)
		if pages, alone := fake.readsOf(); !slices.Equal(pages, []int{12}) || len(alone) != 24 {
			t.Fatalf("pages = %v, read alone = %v", pages, alone)
		}
	}
}

// wrongPages are ways a page can show an entry other than it is.
var wrongPages = map[string]func(row map[string]any) []any{
	"no entry": func(row map[string]any) []any { row["mediaListEntry"] = nil; return []any{row} },
	"no row":   func(map[string]any) []any { return nil },
	"row twice": func(row map[string]any) []any {
		return []any{row, map[string]any{"id": row["id"], "episodes": row["episodes"], "mediaListEntry": nil}}
	},
	"other row": func(map[string]any) []any {
		return []any{map[string]any{"id": 99, "episodes": 1, "mediaListEntry": nil}}
	},
	"no id":    withoutField("id"),
	"progress": withoutField("progress"),
	"status":   withoutField("status"),
	"repeat":   withoutField("repeat"),
	"score":    withoutField("score"),
	"outdated": func(row map[string]any) []any {
		if entry, ok := row["mediaListEntry"].(map[string]any); ok {
			entry["status"], entry["progress"] = "CURRENT", entry["progress"].(int)/2
		}
		return []any{row}
	},
}

func withoutField(name string) func(row map[string]any) []any {
	return func(row map[string]any) []any {
		if entry, ok := row["mediaListEntry"].(map[string]any); ok {
			entry[name] = nil
		}
		return []any{row}
	}
}

// A listed anime that a page shows wrongly must not be written as a new one.
func TestWrongPageNeverLowersAnEntry(t *testing.T) {
	for name, wrong := range wrongPages {
		fake := &batchAniList{episodes: map[int]int{1: 24, 2: 24, 50: 1}, list: map[int]*listedAnime{
			1:  {id: 501, status: "COMPLETED", progress: 24, repeat: 2, score: 90},
			2:  {id: 502, status: "REPEATING", progress: 7, repeat: 1, score: 80},
			50: {id: 550, status: "COMPLETED", progress: 1, score: 70},
		}, page: func(_ int, row map[string]any) []any { return wrong(row) }}
		srv := newBatchServer(fake)
		srv.pageHints.learn(7, true)
		response := applyBatch(t, srv, context.Background(),
			showEvent("completed", 1, 3), showEvent("rewatched", 2, 5), showEvent("rewatched on", 2, 8),
			movieRatingEvent("same rating", "50", pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING, 7))
		wantStatuses(t, response, statusApplied, statusApplied, statusApplied, statusNoChange)
		if got := fake.state(); got != "1:COMPLETED/24/repeat 2/score 90 2:REPEATING/8/repeat 1/score 80 50:COMPLETED/1/repeat 0/score 70 " {
			t.Errorf("%s: list = %s", name, got)
		}
		if pages, _ := fake.readsOf(); len(pages) != 1 {
			t.Errorf("%s: %d pages", name, len(pages))
		}
	}
}

// Without pages, for whatever reason, exports go on one by one.
func TestFailedPageIsReadOneByOne(t *testing.T) {
	for name, failure := range map[string]struct {
		status  int
		message string
	}{"refused": {http.StatusBadRequest, "validation"}, "unavailable": {http.StatusBadGateway, "bad gateway"}, "no GraphQL": {http.StatusOK, "syntax"}} {
		synctest.Test(t, func(t *testing.T) {
			fake := &batchAniList{episodes: map[int]int{1: 12, 2: 12}, list: map[int]*listedAnime{}}
			fake.fail = func(_ int, request graphQLRequest) (int, string, bool) {
				if strings.Contains(request.Query, "Page(") {
					return failure.status, failure.message, false
				}
				return 0, "", false
			}
			srv := newBatchServer(fake)
			srv.pageHints.learn(7, true)
			for range 2 {
				wantStatuses(t, applyBatch(t, srv, context.Background(), showEvent("a", 1, 3), showEvent("b", 2, 4)), statusApplied, statusApplied)
			}
			if fake.list[1].progress != 3 || fake.list[2].progress != 4 {
				t.Fatalf("%s: list = %s", name, fake.state())
			}
			if pages, _ := fake.readsOf(); len(pages) != 1 {
				t.Fatalf("%s: %d pages, want none after the first failed", name, len(pages))
			}
			time.Sleep(pagePause)
			if !srv.pageHints.worthwhile(7) {
				t.Fatalf("%s: pages stay off", name)
			}
		})
	}
}

// A write whose answer is lost took effect, so nothing has to be sent again.
func TestLostAnswerIsCheckedAtOnce(t *testing.T) {
	for committed, wantWrites := range map[bool]int{true: 1, false: 2} {
		fake := &batchAniList{episodes: map[int]int{1: 24}, list: map[int]*listedAnime{1: {id: 501, progress: 3, repeat: 1, status: "REPEATING"}}}
		fake.fail = func(n int, _ graphQLRequest) (int, string, bool) {
			if n == 2 {
				return 1, "connection reset by peer", committed
			}
			return 0, "", false
		}
		var events []*pluginv1.WatchSyncEvent
		for episode := int32(1); episode <= 24; episode++ {
			events = append(events, showEvent(fmt.Sprint(episode), 1, episode))
		}
		response := applyBatch(t, newBatchServer(fake), context.Background(), events...)
		wantStatuses(t, response, slices.Repeat([]pluginv1.WatchSyncApplyStatus{statusApplied}, 24)...)
		if _, writes := fake.count(); fake.state() != "1:COMPLETED/24/repeat 2/score 0 " || writes != wantWrites || len(fake.requests) != 2+wantWrites {
			t.Fatalf("committed %v: list = %s after %d requests", committed, fake.state(), len(fake.requests))
		}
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
				results[result.GetEventId()] = describeResult(result)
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

// A batch must end like the sequential exports it replaced, on whatever pages.
func TestBatchMatchesSequentialExports(t *testing.T) {
	t.Parallel()
	names := slices.Sorted(maps.Keys(wrongPages))
	var paged, refused atomic.Int64
	generated(t, 4, func(t *testing.T, seed int64) {
		r, srv := rand.New(rand.NewSource(seed)), newBatchServer(nil)
		for i := range 750 {
			c := randomBatchCase(r)
			sequential, single, batch := c.aniList(), c.aniList(), c.aniList()
			if i%2 == 1 {
				batch.page = func(_ int, row map[string]any) []any {
					if r.Intn(2) == 0 {
						return []any{row}
					}
					return wrongPages[names[r.Intn(len(names))]](row)
				}
			}
			if i%3 == 0 {
				// AniList takes a rating and a play only apart.
				batch.fail = func(_ int, request graphQLRequest) (int, string, bool) {
					if request.Variables["scoreRaw"] != nil && request.Variables["progress"] != nil && request.Variables["mediaId"] == nil {
						refused.Add(1)
						return http.StatusBadRequest, "validation", false
					}
					return 0, "", false
				}
			}
			want := c.sequential(t, srv, sequential)
			srv.pageHints = pageHints{}
			if got := c.send(t, srv, single, 1); !maps.Equal(got, want) || single.state() != sequential.state() || len(single.requests) > len(sequential.requests) {
				t.Fatalf("list %v, episodes %v, only existing %v, events %v\nsequential: %s %v\none by one: %s %v",
					c.list, c.episodes, c.onlyExisting, c.events, sequential.state(), want, single.state(), got)
			}
			srv.pageHints.learn(7, i%4 < 2)
			if got := c.send(t, srv, batch, len(c.events)); !maps.Equal(got, want) || batch.state() != sequential.state() {
				t.Fatalf("list %v, episodes %v, only existing %v, events %v\nsequential: %s %v\nbatch: %s %v",
					c.list, c.episodes, c.onlyExisting, c.events, sequential.state(), want, batch.state(), got)
			}
			pages, _ := batch.readsOf()
			paged.Add(int64(len(pages)))
			// Only pages come on top of what sequential exports take.
			if batch.fail == nil && len(batch.requests) > len(sequential.requests)+len(pages) {
				t.Fatalf("batch took %d requests, sequential exports %d", len(batch.requests), len(sequential.requests))
			}
		}
	})
	if paged.Load() < 500 || refused.Load() < 20 {
		t.Fatalf("only %d pages and %d refused writes", paged.Load(), refused.Load())
	}
}

// Whatever request fails, sending the retried events again must end in the
// state an undisturbed batch reaches, with a rewatch counted once.
func TestBatchRecoversFromAFailureAtAnyRequest(t *testing.T) {
	t.Parallel()
	generated(t, 2, func(t *testing.T, seed int64) {
		r, srv := rand.New(rand.NewSource(seed)), newBatchServer(nil)
		for name, failure := range map[string]struct {
			status  int
			message string
			commit  bool
		}{
			"dropped after commit": {1, "connection reset by peer", true},
			"bad gateway":          {http.StatusBadGateway, "bad gateway", false},
			"rejected token":       {http.StatusBadRequest, "Invalid token", false},
		} {
			for range 100 {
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
	})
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

// When AniList refuses what several events add up to, each is tried alone. What
// it would have changed together with the others no longer counts.
func TestRefusedWriteIsSplitIntoItsEvents(t *testing.T) {
	fake := &batchAniList{episodes: map[int]int{50: 1}, list: map[int]*listedAnime{50: {id: 550, status: "PLANNING", score: 90}}}
	fake.fail = func(_ int, request graphQLRequest) (int, string, bool) {
		if strings.Contains(request.Query, "SaveMediaListEntry") {
			return http.StatusBadRequest, "validation", false
		}
		return 0, "", false
	}
	play := movieRatingEvent("play", "50", pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED, 0)
	play.Origin = pluginv1.WatchSyncOrigin_WATCH_SYNC_ORIGIN_PLAYBACK_COMPLETION
	set := pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING
	// The last rating changes the entry back after the other one, but alone
	// it finds the score already there.
	response := applyBatch(t, newBatchServer(fake), context.Background(), play, movieRatingEvent("lower", "50", set, 8), movieRatingEvent("back", "50", set, 9))
	wantStatuses(t, response, statusRejected, statusRejected, statusNoChange)
	if reads, writes := fake.count(); reads != 4 || writes != 3 {
		t.Fatalf("%d reads and %d writes, want all three together, then each alone", reads, writes)
	}
}

// While AniList fails, a call repeats one write and not one for every anime.
func TestFailedWriteIsRepeatedOncePerCall(t *testing.T) {
	fake := &batchAniList{episodes: map[int]int{1: 12, 2: 12, 3: 12}, list: map[int]*listedAnime{}}
	fake.fail = func(_ int, request graphQLRequest) (int, string, bool) {
		if strings.Contains(request.Query, "SaveMediaListEntry") {
			return http.StatusBadGateway, "bad gateway", false
		}
		return 0, "", false
	}
	srv := newBatchServer(fake)
	events := []*pluginv1.WatchSyncEvent{showEvent("first", 1, 1), showEvent("second", 2, 1), showEvent("third", 3, 1)}
	for call := range 2 {
		fake.requests = nil
		wantStatuses(t, applyBatch(t, srv, context.Background(), events...), statusRetry, statusRetry, statusRetry)
		if reads, writes := fake.count(); reads != 4 || writes != 4 {
			t.Fatalf("call %d: %d reads and %d writes, want 4 of each", call, reads, writes)
		}
	}
}

func TestTokenRejectedMidBatchKeepsUnfinishedPlays(t *testing.T) {
	fake := &batchAniList{episodes: map[int]int{1: 12, 2: 12}, list: map[int]*listedAnime{1: {id: 501, status: "CURRENT"}, 2: {id: 502, status: "CURRENT"}}}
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
	silo := testhttp.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	// 22 requests start before 107 s.
	for _, listed := range []bool{true, false} {
		testDeadline(t, listed, 11)
	}
}

// hiddenNames is a Silo at its default limit of 20 requests a second that
// shows file names to the primary profile only, so an episode's file takes
// two reads. With blocked it refuses everything for a minute.
type hiddenNames struct {
	mu                sync.Mutex
	tokens            float64
	last              time.Time
	requests, refused int
	blocked           bool
}

func (h *hiddenNames) RoundTrip(r *http.Request) (*http.Response, error) {
	time.Sleep(2 * time.Millisecond)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.requests++
	h.tokens = min(20, h.tokens+time.Since(h.last).Seconds()*20)
	h.last = time.Now()
	if h.tokens < 1 || h.blocked {
		h.refused++
		response := siloResponse(http.StatusTooManyRequests, "")
		response.Header.Set("Retry-After", map[bool]string{false: "1", true: "60"}[h.blocked])
		return response, nil
	}
	h.tokens--
	switch {
	case r.URL.Path == "/api/v2/profiles":
		return siloResponse(http.StatusOK, `{"items":[{"id":"main","is_primary":true},{"id":"profile-a"}]}`), nil
	case !strings.HasSuffix(r.URL.Path, "/versions"):
		id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		return siloResponse(http.StatusOK, `{"content_id":"`+id+`","user_state":{"played":true}}`), nil
	case r.Header.Get("X-Profile-Id") != "main":
		return siloResponse(http.StatusOK, `{"items":[{}]}`), nil
	}
	return siloResponse(http.StatusOK, `{"items":[{"file_name":"Show.mkv"}]}`), nil
}

func TestBatchWaitsOutSilosRequestLimit(t *testing.T) {
	for _, tc := range []struct{ zeroStops, blocked bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		synctest.Test(t, func(t *testing.T) {
			silo := &hiddenNames{blocked: tc.blocked}
			old := http.DefaultTransport
			http.DefaultTransport = silo
			defer func() { http.DefaultTransport = old }()
			fake, events := batchOf24(true)
			for _, event := range events {
				event.Media.MediaItemId = "item-" + event.GetEventId()
				if tc.zeroStops {
					event.Operation, event.DurationSeconds = pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP, 1450
				}
			}
			srv := newBatchServer(fake)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			response, err := srv.ApplyEvents(ctx, &pluginv1.WatchSyncApplyEventsRequest{Context: verifiedContext("http://silo"), Events: events})
			if err != nil {
				t.Fatal(err)
			}
			if !tc.blocked {
				wantStatuses(t, response, slices.Repeat([]pluginv1.WatchSyncApplyStatus{statusApplied}, 24)...)
				if silo.refused == 0 {
					t.Fatal("the batch never reached the limit")
				}
				return
			}
			wantStatuses(t, response, slices.Repeat([]pluginv1.WatchSyncApplyStatus{statusRetry}, 24)...)
			for _, result := range response.GetResults() {
				if fault := result.GetFault(); fault.GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED || fault.GetRetryAfter().AsDuration() != deferredRetryAfter {
					t.Fatalf("result = %v", result)
				}
			}
			if len(fake.requests) != 0 {
				t.Fatalf("AniList requests = %v", fake.requests)
			}
		})
	}
}

func testDeadline(t *testing.T, listed bool, want int) {
	synctest.Test(t, func(t *testing.T) {
		// A request takes as long as one with AniList's pacing before it.
		fake, events := batchOf24(listed)
		fake.delay = 5 * time.Second
		srv := newBatchServer(fake)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		response := applyBatch(t, srv, ctx, events...)
		if ctx.Err() != nil {
			t.Fatal("the call outlived its deadline")
		}
		applied := 0
		for i, result := range response.GetResults() {
			if written := fake.list[i+1] != nil && fake.list[i+1].progress == 1; written != (result.GetStatus() == statusApplied) {
				t.Fatalf("event %d: written = %v, result = %v", i+1, written, result)
			}
			if result.GetStatus() == statusApplied {
				applied++
			} else if result.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED {
				t.Fatalf("event %d = %v", i+1, result)
			}
		}
		if applied != want {
			t.Fatalf("listed %v: applied %d events", listed, applied)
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
	t.Parallel()
	for _, listed := range []bool{true, false} {
		t.Run(fmt.Sprintf("listed %v", listed), func(t *testing.T) {
			t.Parallel()
			var slowest time.Duration
			mappings := newBatchServer(nil).mappings // read once
			for arrival := time.Duration(0); arrival < 130*time.Second; arrival += 500 * time.Millisecond {
				synctest.Test(t, func(t *testing.T) {
					fake, events := batchOf24(listed)
					fake.delay = 2500 * time.Millisecond
					srv := newBatchServer(fake)
					srv.mappings = mappings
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
			// An anime is locked for one read and one write.
			if slowest > 4*2500*time.Millisecond {
				t.Fatalf("a play waited %v", slowest)
			}
		})
	}
}

func TestEntryLocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var locks entryLocks
		ctx := context.Background()
		unlock, err := locks.lock(ctx, 7, 1)
		if err != nil {
			t.Fatal(err)
		}
		// Another account's entry for the same anime is another lock.
		other, err := locks.lock(ctx, 8, 1)
		if err != nil {
			t.Fatal(err)
		}
		other()

		short, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		refused, err := locks.lock(short, 7, 1)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v", err)
		}
		refused()

		// Waiting calls all get through one at a time, and nothing stays
		// behind.
		var running sync.WaitGroup
		holders := 0
		for range 4 {
			running.Go(func() {
				release, err := locks.lock(ctx, 7, 1)
				if err != nil {
					t.Error(err)
				}
				if holders++; holders != 1 {
					t.Errorf("%d calls hold the lock", holders)
				}
				time.Sleep(time.Second)
				holders--
				release()
			})
		}
		synctest.Wait()
		unlock()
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
		unlock, _ := srv.entryLocks.lock(context.Background(), 7, 1)
		defer unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		response := applyBatch(t, srv, ctx, showEvent("a", 1, 1))
		if ctx.Err() != nil || response.GetResults()[0].GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED || len(fake.requests) != 0 {
			t.Fatalf("response = %v", response)
		}
	})
}
