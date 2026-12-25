package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
	"github.com/crowquillx/silo-anilist-sync/mapping"
)

const (
	mappingsBefore = `{"$meta":{"schema_version":"3.0.0"},"tmdb_movie:500":{"anilist:50":{}},"tvdb_show:100:s1":{"anilist:10":{"1-2":"1-2"}},"anidb:7:R":{"anilist:10":{"1-2":"1-2"}}}`
	// mappingsAfter adds a film and episodes to a show and an AniDB anime.
	mappingsAfter = `{"$meta":{"schema_version":"3.0.0"},"tmdb_movie:500":{"anilist:50":{}},"tmdb_movie:900":{"anilist:90":{}},"tvdb_show:100:s1":{"anilist:10":{"1-4":"1-4"}},"anidb:7:R":{"anilist:10":{"1-4":"1-4"}}}`
)

// mappingHost serves AniBridge with an ETag and an empty Anime-Lists.
type mappingHost struct {
	mu       sync.Mutex
	body     string
	answer   func(*http.Request) (*http.Response, error) // replaces the AniBridge answer when set
	requests atomic.Int32
}

func (h *mappingHost) set(body string, answer func(*http.Request) (*http.Response, error)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.body, h.answer = body, answer
}

func (h *mappingHost) RoundTrip(req *http.Request) (*http.Response, error) {
	h.mu.Lock()
	body, answer := h.body, h.answer
	h.mu.Unlock()
	switch req.URL.String() {
	case mapping.DefaultAnimeListsURL:
		h.requests.Add(1)
		body = `<anime-list/>`
	case mapping.DefaultURL:
		h.requests.Add(1)
		if answer != nil {
			return answer(req)
		}
	default:
		body = "null" // ARM's answer for an anime it does not know
	}
	response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": {strconv.Itoa(len(body))}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}
	if req.Header.Get("If-None-Match") == response.Header.Get("Etag") {
		response.StatusCode, response.Body = http.StatusNotModified, http.NoBody
	}
	return response, nil
}

// start is a fresh plugin process with the given state directory. The test
// ends once its background work did.
func (h *mappingHost) start(t *testing.T, dir string) *server {
	mappings := mapping.NewClient(&http.Client{Transport: h})
	t.Cleanup(func() { _, _ = mappings.Checked(context.Background()) })
	mappings.ConfigureAnimap("", dir)
	return &server{mappings: mappings, status: newTestStatus()}
}

// oldCopy saves mappingsBefore, last checked age ago.
func oldCopy(t *testing.T, host *mappingHost, age time.Duration) string {
	t.Helper()
	dir := t.TempDir()
	host.set(mappingsBefore, nil)
	if _, err := host.start(t, dir).mappings.Checked(context.Background()); err != nil {
		t.Fatal(err)
	}
	host.requests.Store(0)
	setMeta(t, dir, "checked_at", time.Now().Add(-age))
	return dir
}

func setMeta(t *testing.T, dir, key string, value any) {
	t.Helper()
	for _, file := range []string{"anibridge.json.meta", "anime-list.xml.meta"} {
		path := filepath.Join(dir, file)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var meta map[string]any
		if err := json.Unmarshal(data, &meta); err != nil {
			t.Fatal(err)
		}
		meta[key] = value
		if data, err = json.Marshal(meta); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func moviePlay(tmdb string) *pluginv1.WatchSyncEvent {
	return &pluginv1.WatchSyncEvent{
		EventId: tmdb, Operation: pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED,
		Origin: pluginv1.WatchSyncOrigin_WATCH_SYNC_ORIGIN_PLAYBACK_COMPLETION,
		Media:  &pluginv1.WatchSyncMedia{MediaType: pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE, Title: "Film", ExternalIds: map[string]string{"tmdb": tmdb}},
	}
}

func applyPlays(t *testing.T, srv *server, ctx context.Context, events ...*pluginv1.WatchSyncEvent) []*pluginv1.WatchSyncApplyResult {
	t.Helper()
	response, err := srv.ApplyEvents(ctx, &pluginv1.WatchSyncApplyEventsRequest{Context: authContext("7"), Events: events})
	if err != nil || response.GetFault() != nil {
		t.Fatalf("response = %v, %v", response, err)
	}
	return response.GetResults()
}

const (
	applyApplied   = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED
	applyUnchanged = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
	applyRejected  = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED
	applyRetry     = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY
)

// alreadyWatched answers every AniList read with a completed film, so a
// mapped rating removal needs one request and changes nothing.
func alreadyWatched(t *testing.T, onRead func()) *fakeAniList {
	fake := &fakeAniList{}
	fake.serve(t, func(_ graphQLRequest, w http.ResponseWriter) {
		if onRead != nil {
			onRead()
		}
		writeJSON(w, mediaAnswer(map[string]any{"id": 1, "progress": 1, "status": "COMPLETED", "repeat": 0, "score": 0}, 1))
	})
	return fake
}

func unscored(tmdb string) *pluginv1.WatchSyncEvent {
	return movieRatingEvent(tmdb, tmdb, pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING, 0)
}

// A play the old copy does not cover waits for the new file; a mapped one in
// the same batch is sent before that file arrives.
func TestUnmappedPlayWaitsForTheRunningCheck(t *testing.T) {
	host := &mappingHost{}
	dir := oldCopy(t, host, 6*24*time.Hour)
	mappedSent := make(chan struct{})
	var once sync.Once
	alreadyWatched(t, func() { once.Do(func() { close(mappedSent) }) })
	host.set(mappingsAfter, func(req *http.Request) (*http.Response, error) {
		select {
		case <-mappedSent:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(mappingsAfter)), Request: req}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	results := applyPlays(t, host.start(t, dir), ctx, unscored("900"), unscored("500"))
	for _, result := range results {
		if result.GetStatus() != applyUnchanged {
			t.Fatalf("result = %v", result)
		}
	}
}

func TestUnmappedPlayByAgeOfTheCopy(t *testing.T) {
	alreadyWatched(t, nil)
	for name, tc := range map[string]struct {
		age      time.Duration
		status   pluginv1.WatchSyncApplyStatus
		requests int32
	}{
		"fresh":  {time.Hour, applyRejected, 0},
		"2 days": {2 * 24 * time.Hour, applyApplied, 2},
		"8 days": {8 * 24 * time.Hour, applyApplied, 2},
	} {
		host := &mappingHost{}
		dir := oldCopy(t, host, tc.age)
		host.set(mappingsAfter, nil)
		result := applyPlays(t, host.start(t, dir), context.Background(), moviePlay("900"))[0]
		if result.GetStatus() != tc.status || host.requests.Load() != tc.requests {
			t.Errorf("%s: result = %v after %d mapping requests", name, result, host.requests.Load())
		}
	}
}

func TestUnmappedPlayIsFinalWhenTheCheckFails(t *testing.T) {
	for name, answer := range map[string]func(*http.Request) (*http.Response, error){
		"unreachable": func(*http.Request) (*http.Response, error) { return nil, errors.New("connection refused") },
		"dropped": func(req *http.Request) (*http.Response, error) {
			cut := io.MultiReader(strings.NewReader(mappingsAfter[:150]), failingReader{})
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(cut), Request: req}, nil
		},
	} {
		for _, age := range []time.Duration{2 * 24 * time.Hour, 8 * 24 * time.Hour} {
			host := &mappingHost{}
			dir := oldCopy(t, host, age)
			host.set(mappingsAfter, answer)
			if result := applyPlays(t, host.start(t, dir), context.Background(), moviePlay("900"))[0]; result.GetStatus() != applyRejected {
				t.Errorf("%s: result = %v, want a final answer from the held copy", name, result)
			}
		}
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

// While the host hangs, the play is handed back once, for itself only. A
// later sync answers it from the held copy when a check failed meanwhile.
func TestUnmappedPlayWhileTheHostHangs(t *testing.T) {
	host := &mappingHost{}
	dir := oldCopy(t, host, 6*24*time.Hour)
	release := make(chan struct{})
	defer close(release)
	host.set(mappingsAfter, func(*http.Request) (*http.Response, error) { <-release; return nil, errors.New("gone") })
	call := func() *pluginv1.WatchSyncApplyResult {
		ctx, cancel := context.WithTimeout(context.Background(), exportAllowance()+500*time.Millisecond)
		defer cancel()
		return applyPlays(t, host.start(t, dir), ctx, moviePlay("900"))[0]
	}
	if result := call(); result.GetStatus() != applyRetry || result.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY {
		t.Fatalf("result = %v, want a retry that does not defer the connection", result)
	}
	setMeta(t, dir, "check_failed", true)
	for hour := range 3 {
		if result := call(); result.GetStatus() != applyRejected {
			t.Fatalf("restart %d after a failed check: %v", hour, result)
		}
	}
}

// A title no source knows is rejected by the first sync, and later restarts
// neither wait nor ask the host again.
func TestNeverMappedPlayOverRestarts(t *testing.T) {
	host := &mappingHost{}
	dir := oldCopy(t, host, 6*24*time.Hour)
	host.set(mappingsAfter, nil)
	for hour := range 4 {
		if result := applyPlays(t, host.start(t, dir), context.Background(), moviePlay("12345"))[0]; result.GetStatus() != applyRejected {
			t.Fatalf("restart %d: %v", hour, result)
		}
		if host.requests.Load() != 2 {
			t.Fatalf("restart %d: %d mapping requests, want one check of each file", hour, host.requests.Load())
		}
	}
}

func TestUnmappedShokoEpisodeWaitsForTheCheck(t *testing.T) {
	host := &mappingHost{}
	dir := oldCopy(t, host, 6*24*time.Hour)
	host.set(mappingsAfter, func(*http.Request) (*http.Response, error) { return nil, errors.New("connection refused") })
	held, err := host.start(t, dir).mappings.Checked(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	host.set(mappingsAfter, nil)
	checked, err := host.start(t, dir).mappings.Checked(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	event := episodeEvent("a", 3)
	event.Media.MediaItemId = "item"
	shoko := func(context.Context, string) (shokoEpisode, error) {
		return shokoEpisode{anime: "7", season: 1, number: 3, placed: true}, nil
	}
	for name, catalog := range map[string]mapping.Catalog{"held": held, "checked": checked} {
		result := &pluginv1.WatchSyncApplyResult{}
		targets, failed := mappedEventTargets(context.Background(), catalog, event, result, shoko)
		if maps := mapsEvent(context.Background(), catalog, event, shoko); maps != (name == "checked") {
			t.Errorf("%s copy: maps = %v, targets = %v, %v", name, maps, targets, failed)
		}
	}
}

func importAll(t *testing.T, srv *server, ctx context.Context, cursor string, kinds ...pluginv1.WatchSyncRemoteStateKind) (items int, last *pluginv1.WatchSyncListRemoteStateResponse) {
	t.Helper()
	token := ""
	for {
		response, err := srv.ListRemoteState(ctx, &pluginv1.WatchSyncListRemoteStateRequest{
			Context: authContext("7"), PageSize: 1, PageToken: token, Cursor: cursor, StateKinds: kinds,
		})
		if err != nil {
			t.Fatal(err)
		}
		items += len(response.GetItems())
		if token = response.GetNextPageToken(); token == "" || response.GetFault() != nil {
			return items, response
		}
	}
}

// The show has four watched episodes, of which the old copy places two, and
// the film is only in the new file: neither may be lost, since the cursor
// moves past both.
func TestImportPlacesEntriesWithCheckedMappings(t *testing.T) {
	fake := &fakeAniList{}
	fake.serve(t, func(_ graphQLRequest, w http.ResponseWriter) {
		writeJSON(w, listAnswer(listEntry(1, 10, "TV", "Show", 4, 0), listEntry(2, 90, "MOVIE", "Film", 1, 80)))
	})
	list, err := newImportCache().list(context.Background(), anilist.NewClient("token", http.DefaultClient), 7)
	if err != nil {
		t.Fatal(err)
	}
	refused := func(*http.Request) (*http.Response, error) { return nil, errors.New("connection refused") }
	const rating = pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_RATING
	for name, tc := range map[string]struct {
		cursor string
		kinds  []pluginv1.WatchSyncRemoteStateKind
		age    time.Duration
		answer func(*http.Request) (*http.Response, error)
		items  int
		asked  int32
	}{
		"full":                      {"", nil, 6 * 24 * time.Hour, nil, 5, 2},
		"incremental":               {"inc:500", nil, 2 * 24 * time.Hour, nil, 5, 2},
		"ratings":                   {"", []pluginv1.WatchSyncRemoteStateKind{rating}, 6 * 24 * time.Hour, nil, 1, 2},
		"fresh copy":                {"", nil, time.Hour, nil, 2, 0},
		"over a week":               {"", nil, 8 * 24 * time.Hour, nil, 5, 2},
		"unreachable, held copy":    {"", nil, 6 * 24 * time.Hour, refused, 2, 2},
		"nothing changed, no check": {"inc:5000", nil, time.Hour, nil, 0, 0},
	} {
		host := &mappingHost{}
		dir := oldCopy(t, host, tc.age)
		host.set(mappingsAfter, tc.answer)
		srv := host.start(t, dir)
		srv.imports = newImportCache()
		srv.imports.lists[7] = list
		items, last := importAll(t, srv, context.Background(), tc.cursor, tc.kinds...)
		if last.GetFault() != nil || items != tc.items || host.requests.Load() != tc.asked || last.GetNextCursor() == "" {
			t.Errorf("%s: %d items after %d mapping requests, last page %v", name, items, host.requests.Load(), last)
		}
	}
}

// While a new file downloads, an account whose import needs it waits, pages
// of a prepared import and imports with nothing changed do not, and the
// waiting import ends in a retry, never in a cursor.
func TestImportWaitsWithoutHoldingUpOthers(t *testing.T) {
	fake := &fakeAniList{}
	fake.serve(t, func(_ graphQLRequest, w http.ResponseWriter) {
		writeJSON(w, listAnswer(listEntry(1, 10, "TV", "Show", 4, 0)))
	})
	list, err := newImportCache().list(context.Background(), anilist.NewClient("token", http.DefaultClient), 7)
	if err != nil {
		t.Fatal(err)
	}
	host := &mappingHost{}
	dir := oldCopy(t, host, 6*24*time.Hour)
	asked, release := make(chan struct{}), make(chan struct{})
	host.set(mappingsAfter, func(*http.Request) (*http.Response, error) {
		close(asked)
		<-release
		return nil, errors.New("gone")
	})
	srv := host.start(t, dir)
	srv.imports = newImportCache()
	srv.imports.lists[7] = list
	ctx, cancel := context.WithCancel(context.Background())
	waiting := make(chan *pluginv1.WatchSyncListRemoteStateResponse, 1)
	go func() {
		response, _ := srv.ListRemoteState(ctx, &pluginv1.WatchSyncListRemoteStateRequest{Context: authContext("7"), PageSize: 1})
		waiting <- response
	}()
	<-asked
	if items, last := importAll(t, srv, context.Background(), "inc:5000"); items != 0 || last.GetFault() != nil {
		t.Fatalf("an import with nothing changed: %d items, %v", items, last)
	}
	select {
	case response := <-waiting:
		t.Fatalf("the import did not wait: %v", response)
	default:
	}
	cancel()
	response := <-waiting
	if response.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY || response.GetNextCursor() != "" {
		t.Fatalf("response = %v", response)
	}
	close(release)
}

func TestConfigureStartsReadingTheMappings(t *testing.T) {
	t.Setenv("SILO_PLUGIN_CACHE_DIR", t.TempDir())
	host := &mappingHost{body: mappingsBefore}
	asked := make(chan struct{})
	host.set(mappingsBefore, func(*http.Request) (*http.Response, error) {
		close(asked)
		return nil, errors.New("connection refused")
	})
	srv := &server{mappings: mapping.NewClient(&http.Client{Transport: host})}
	t.Cleanup(func() { _, _ = srv.mappings.Checked(context.Background()) })
	srv.warmOnce.Do(func() {}) // no animap check
	if err := srv.configureMappings(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-asked:
	case <-time.After(10 * time.Second):
		t.Fatal("configuring did not start reading the mappings")
	}
}

func TestMappingPageRowShowsLastCheckWithTheFailure(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	row := func(checked time.Duration, failure string) (mappingRow, []notice) {
		var notices []notice
		return mappingPageRow(mapping.SourceStatus{
			Name: "AniBridge", LoadedAt: now.Add(-30 * 24 * time.Hour), CheckedAt: now.Add(-checked), Entries: 5,
			LastError: failure, ErrorAt: now.Add(-time.Hour), RetryAt: now.Add(time.Hour),
		}, now, &notices), notices
	}
	got, notices := row(2*24*time.Hour, "download AniBridge mappings: HTTP 503")
	if !got.Warn || !strings.Contains(got.Problem, "Checked for a new release 2 days ago") || !strings.Contains(got.Problem, "HTTP 503") || len(notices) != 0 {
		t.Fatalf("row = %+v, notices = %v", got, notices)
	}
	got, notices = row(8*24*time.Hour, "")
	if !got.Warn || len(notices) != 1 || !strings.Contains(notices[0].Text, "AniBridge mapping data was last checked 8 days ago") {
		t.Fatalf("row = %+v, notices = %v", got, notices)
	}
}
