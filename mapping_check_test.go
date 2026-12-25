package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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
	mappingsBefore = `{"$meta":{"schema_version":"3.0.0"},"tmdb_movie:500":{"anilist:50":{}},"tvdb_show:100:s1":{"anilist:10":{"1-2":"1-2"}},"anidb:7:R":{"anilist:10":{"1-2":"1-2"}}}`
	// mappingsAfter adds a film and episodes to a show and an AniDB anime.
	mappingsAfter = `{"$meta":{"schema_version":"3.0.0"},"tmdb_movie:500":{"anilist:50":{}},"tmdb_movie:900":{"anilist:90":{}},"tvdb_show:100:s1":{"anilist:10":{"1-4":"1-4"}},"anidb:7:R":{"anilist:10":{"1-4":"1-4"}}}`

	mappedFilm, newFilm, unknownFilm = "500", "900", "12345"
	// siloCall is Silo's deadline for one call.
	siloCall = 2 * time.Minute
)

// mappingHost serves the mapping files and ARM in memory. It is set up
// between the calls of a synctest bubble.
type mappingHost struct {
	mu   sync.Mutex
	body string
	arm  string // ARM's answer, "null" when empty
	// armWait is before each of ARM's answers, wait before the others.
	armWait, wait time.Duration
	lists         string // Anime-Lists' rows
	// state is "" while the host is up, or "refusing", "silent" or "dropped".
	state    string
	requests int
}

func (h *mappingHost) RoundTrip(req *http.Request) (*http.Response, error) {
	h.mu.Lock()
	body, arm, armWait, lists, wait, state := h.body, h.arm, h.armWait, h.lists, h.wait, h.state
	file := req.URL.String() == mapping.DefaultURL || req.URL.String() == mapping.DefaultAnimeListsURL
	if file {
		h.requests++
	}
	h.mu.Unlock()
	switch {
	case !file:
		body, state, wait = arm, "", armWait
		if body == "" {
			body = "null" // for an anime ARM does not know
		}
	case req.URL.String() == mapping.DefaultAnimeListsURL:
		body = "<anime-list>" + lists + "</anime-list>"
	}
	if state == "refusing" {
		return nil, errors.New("connection refused")
	}
	if state == "silent" {
		wait = time.Hour
	}
	// No timer for an answer without delay: under the race detector Go's runtime
	// can crash when two requests in simulated time find an expired timer at once.
	if wait > 0 {
		select {
		case <-time.After(wait):
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
	response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": {strconv.Itoa(len(body))}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}
	switch {
	case state == "dropped":
		response.Body = io.NopCloser(io.MultiReader(strings.NewReader(body[:len(body)/2]), droppedConnection{}))
	case req.Header.Get("If-None-Match") == response.Header.Get("Etag"):
		response.StatusCode, response.Body = http.StatusNotModified, http.NoBody
	}
	return response, nil
}

type droppedConnection struct{}

func (droppedConnection) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

// start is a fresh plugin process with the given state directory. The bubble
// ends once its background checks did.
func (h *mappingHost) start(t *testing.T, dir string) (*server, *batchAniList) {
	t.Cleanup(func() { time.Sleep(time.Minute) })
	fake := &batchAniList{episodes: map[int]int{10: 12, 50: 1, 77: 12, 90: 1}, list: map[int]*listedAnime{}}
	srv := newBatchServer(fake)
	srv.mappings = mapping.NewClient(&http.Client{Transport: h, Timeout: 30 * time.Second})
	srv.mappings.ConfigureAnimap("", dir)
	return srv, fake
}

// oldCopy lets an earlier process save mappingsBefore, then lets age pass. It
// returns the host with mappingsAfter published.
func oldCopy(t *testing.T, dir string, age time.Duration) *mappingHost {
	t.Helper()
	host := &mappingHost{body: mappingsBefore}
	srv, _ := host.start(t, dir)
	if _, err := srv.mappings.Dataset(context.Background()); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	time.Sleep(age)
	host.body, host.requests = mappingsAfter, 0
	return host
}

func moviePlay(tmdb string) *pluginv1.WatchSyncEvent {
	return &pluginv1.WatchSyncEvent{
		EventId: tmdb, Operation: pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED,
		Origin: pluginv1.WatchSyncOrigin_WATCH_SYNC_ORIGIN_PLAYBACK_COMPLETION,
		Media:  &pluginv1.WatchSyncMedia{MediaType: pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE, Title: "Film", ExternalIds: map[string]string{"tmdb": tmdb}},
	}
}

// answers applies the events in one call and describes what Silo does with
// each: "applied", "rejected", which it never sends again, or "retry", which
// it counts as one of five attempts without holding back the connection.
func answers(t *testing.T, srv *server, events ...*pluginv1.WatchSyncEvent) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), siloCall)
	defer cancel()
	response := applyBatch(t, srv, ctx, events...)
	describe := func(status pluginv1.WatchSyncApplyStatus, fault *pluginv1.WatchSyncFault) string {
		switch {
		case status == statusApplied:
			return "applied"
		case status == statusRejected:
			return "rejected"
		case status == statusRetry && fault.GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY:
			return "retry"
		}
		return fmt.Sprint(status, fault)
	}
	out := make([]string, len(events))
	for i := range events {
		if fault := response.GetFault(); fault != nil {
			out[i] = describe(statusRetry, fault)
			continue
		}
		out[i] = describe(response.GetResults()[i].GetStatus(), response.GetResults()[i].GetFault())
	}
	return out
}

// TestPlayByCopyAgeHostAndMapping states what the first call of a process
// answers for a play, by the age of the saved copy's last check, the state of
// the mapping host and whether the mappings know the title.
//
// main is what 0.12's plugin without saved copies answers. It downloads the
// files at every start, so the copy's age means nothing to it. There are two
// kinds of difference:
//
//   - A title the copy maps is applied while the host is down, where main
//     only retries, up to Silo's five attempts.
//   - A copy checked under a minute ago is not checked again. A title it lacks
//     is rejected, as main does with a file it downloaded up to a day ago. A
//     fresh main process would find a title published within that minute.
func TestPlayByCopyAgeHostAndMapping(t *testing.T) {
	ages := []time.Duration{10 * time.Second, 2 * time.Minute, 30 * time.Minute, 10 * time.Hour, 48 * time.Hour, 200 * time.Hour}
	all := func(answer string) []string { return slices.Repeat([]string{answer}, len(ages)) }
	const justChecked = "rejected"
	except := func(first, rest string) []string { return append([]string{first}, all(rest)[1:]...) }
	for _, tc := range []struct {
		host, film, main string
		here             []string
	}{
		{"unchanged", mappedFilm, "applied", all("applied")},
		{"unchanged", newFilm, "rejected", all("rejected")},
		{"unchanged", unknownFilm, "rejected", all("rejected")},
		{"changed", mappedFilm, "applied", all("applied")},
		{"changed", newFilm, "applied", except(justChecked, "applied")},
		{"changed", unknownFilm, "rejected", all("rejected")},
		{"refusing", mappedFilm, "retry", all("applied")},
		{"refusing", newFilm, "retry", except(justChecked, "retry")},
		{"refusing", unknownFilm, "retry", except(justChecked, "retry")},
		{"silent", mappedFilm, "retry", all("applied")},
		{"silent", newFilm, "retry", except(justChecked, "retry")},
		{"silent", unknownFilm, "retry", except(justChecked, "retry")},
		{"dropped", mappedFilm, "retry", all("applied")},
		{"dropped", newFilm, "retry", except(justChecked, "retry")},
		{"dropped", unknownFilm, "retry", except(justChecked, "retry")},
	} {
		for i, age := range ages {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				host := oldCopy(t, dir, age)
				switch tc.host {
				case "unchanged":
					host.body = mappingsBefore
				case "changed":
				default:
					host.state = tc.host
				}
				srv, _ := host.start(t, dir)
				if got := answers(t, srv, moviePlay(tc.film))[0]; got != tc.here[i] {
					t.Errorf("copy checked %s ago, host %s, film %s: %s, want %s (main: %s)", age, tc.host, tc.film, got, tc.here[i], tc.main)
				}
			})
		}
	}
}

// While the host is down a play the copy lacks is never rejected, however
// many syncs and restarts that takes. It is applied once the host is back.
func TestUnmappedPlayIsKeptThroughAnOutage(t *testing.T) {
	for _, state := range []string{"refusing", "silent", "dropped"} {
		for _, restarts := range []bool{true, false} {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				host := oldCopy(t, dir, 10*time.Hour)
				host.state = state
				srv, _ := host.start(t, dir)
				for hour := range 30 {
					if got := answers(t, srv, moviePlay(newFilm), moviePlay(mappedFilm)); !slices.Equal(got, []string{"retry", "applied"}) {
						t.Fatalf("%s, hour %d: %v", state, hour, got)
					}
					time.Sleep(time.Hour)
					if restarts {
						srv, _ = host.start(t, dir)
					}
				}
				synctest.Wait()
				host.state = ""
				if got := answers(t, srv, moviePlay(newFilm)); got[0] != "applied" {
					t.Fatalf("%s, then the host is back: %v", state, got)
				}
			})
		}
	}
}

// Plays the copy maps are written while the host is slow to answer. The
// others wait in the same call, together, for one check.
func TestUnmappedPlaysWaitTogetherAfterTheOthers(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		host := oldCopy(t, dir, 10*time.Hour)
		host.wait = 20 * time.Second
		srv, fake := host.start(t, dir)
		started := time.Now()
		done := make(chan []string)
		go func() {
			done <- answers(t, srv, moviePlay(newFilm), moviePlay(unknownFilm), moviePlay(mappedFilm), moviePlay(newFilm))
		}()
		time.Sleep(15 * time.Second)
		synctest.Wait()
		fake.mu.Lock()
		early := fake.state()
		fake.mu.Unlock()
		if !strings.HasPrefix(early, "50:COMPLETED") || strings.Contains(early, "90:") {
			t.Errorf("list while the host is asked: %s", early)
		}
		if got, want := <-done, []string{"applied", "rejected", "applied", "applied"}; !slices.Equal(got, want) {
			t.Errorf("answers = %v, want %v", got, want)
		}
		if took := time.Since(started); took > 35*time.Second || host.requests != 2 {
			t.Errorf("took %s and %d mapping requests, want one check of each file", took, host.requests)
		}
		// The next batch relies on that check.
		if got := answers(t, srv, moviePlay(unknownFilm))[0]; got != "rejected" || host.requests != 2 {
			t.Errorf("next batch: %s after %d mapping requests", got, host.requests)
		}
	})
}

// A download that takes the whole call leaves the play for the next sync,
// which finds the file.
func TestDownloadOutlastingTheCallKeepsThePlay(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		host := oldCopy(t, dir, 10*time.Hour)
		srv, _ := host.start(t, dir)
		srv.mappings.LoadSaved()
		synctest.Wait() // the check at start is done
		host.body, host.wait = strings.Replace(mappingsAfter, "3.0.0", "3.0.10", 1), 29*time.Second
		time.Sleep(time.Hour)
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		result := applyBatch(t, srv, ctx, moviePlay(unknownFilm)).GetResults()[0]
		if result.GetStatus() != statusRetry || result.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY || ctx.Err() != nil {
			t.Fatalf("result = %v, %v", result, ctx.Err())
		}
		time.Sleep(30 * time.Second)
		if got := answers(t, srv, moviePlay(unknownFilm))[0]; got != "rejected" {
			t.Fatalf("after the download: %s", got)
		}
	})
}

// ARM knows an AniDB anime's AniList entry but only guesses the episode in
// it. So an episode the held files lack waits for newer files, which here
// name another entry than ARM. ARM answers once the files are confirmed.
func TestShokoEpisodeWaitsForTheCheckBeforeARM(t *testing.T) {
	for name, tc := range map[string]struct {
		state, body, want, list string
	}{
		"corrected by the new file": {"", mappingsAfter, "applied", "10:CURRENT/3"},
		"not in the new file":       {"", mappingsBefore, "applied", "77:CURRENT/3"},
		"host down":                 {"refusing", mappingsAfter, "retry", ""},
	} {
		for _, animap := range []string{"", mapping.DefaultAnimapURL} { // off, or on and never loaded
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				host := oldCopy(t, dir, 10*time.Hour)
				host.state, host.body, host.arm = tc.state, tc.body, `{"anidb":7,"anilist":77}`
				srv, fake := host.start(t, dir)
				srv.mappings.ConfigureAnimap(animap, dir)
				auth := authContext("7")
				auth.CapabilityId = siloVerifiedCapability
				srv.shokoItemCache().put(siloConnectionKey(siloConfig(auth))+"\x00item", shokoEpisode{anime: "7", season: 1, number: 3, placed: true})
				event := episodeEvent("a", 3)
				event.Media.MediaItemId = "item"
				ctx, cancel := context.WithTimeout(context.Background(), siloCall)
				defer cancel()
				response, err := srv.ApplyEvents(ctx, &pluginv1.WatchSyncApplyEventsRequest{Context: auth, Events: []*pluginv1.WatchSyncEvent{event}})
				if err != nil || len(response.GetResults()) != 1 {
					t.Fatalf("response = %v, %v", response, err)
				}
				status := map[string]pluginv1.WatchSyncApplyStatus{"applied": statusApplied, "retry": statusRetry}[tc.want]
				if got := fake.state(); response.GetResults()[0].GetStatus() != status || !strings.HasPrefix(got, tc.list) || (got == "") != (tc.list == "") {
					t.Errorf("%s, animap %q: %v, list %q", name, animap, response, got)
				}
			})
		}
	}
}

// watchedList is an account whose show has four watched episodes, of which
// mappingsBefore places two, and whose film is only in mappingsAfter.
func watchedList(t *testing.T) []anilist.ListEntry {
	t.Helper()
	fake := &fakeAniList{}
	fake.serve(t, func(_ graphQLRequest, w http.ResponseWriter) {
		writeJSON(w, listAnswer(listEntry(1, 10, "TV", "Show", 4, 0), listEntry(2, 90, "MOVIE", "Film", 1, 80)))
	})
	list, err := newImportCache().list(context.Background(), anilist.NewClient("token", http.DefaultClient), 7)
	if err != nil {
		t.Fatal(err)
	}
	return list.entries
}

// importAll runs one import as Silo does, which keeps its cursor when the
// last page has none.
func importAll(t *testing.T, srv *server, entries []anilist.ListEntry, cursor string, kinds ...pluginv1.WatchSyncRemoteStateKind) (items int, next string, last *pluginv1.WatchSyncListRemoteStateResponse) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), siloCall)
	defer cancel()
	srv.imports = newImportCache()
	srv.imports.lists[7] = &listSnapshot{entries: entries, fetchedAt: time.Now()}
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
			if next = response.GetNextCursor(); next == "" {
				next = cursor
			}
			return items, next, response
		}
	}
}

func TestImportPlacesEntriesWithCheckedMappings(t *testing.T) {
	entries := watchedList(t)
	const rating = pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_RATING
	for name, tc := range map[string]struct {
		cursor string
		kinds  []pluginv1.WatchSyncRemoteStateKind
		age    time.Duration
		items  int
		asked  int
	}{
		"full":            {"", nil, 10 * time.Hour, 5, 2},
		"incremental":     {"inc:500", nil, 48 * time.Hour, 5, 2},
		"ratings":         {"", []pluginv1.WatchSyncRemoteStateKind{rating}, 10 * time.Hour, 1, 2},
		"over a week":     {"", nil, 200 * time.Hour, 5, 2},
		"just checked":    {"", nil, 10 * time.Second, 2, 0},
		"nothing changed": {"inc:5000", nil, 10 * time.Hour, 0, 0},
	} {
		dir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			host := oldCopy(t, dir, tc.age)
			srv, _ := host.start(t, dir)
			items, next, last := importAll(t, srv, entries, tc.cursor, tc.kinds...)
			if last.GetFault() != nil || items != tc.items || host.requests != tc.asked || next == tc.cursor || last.GetCompleteSnapshot() == strings.HasPrefix(tc.cursor, "inc:") {
				t.Errorf("%s: %d items after %d mapping requests, cursor %q, last page %v", name, items, host.requests, next, last)
			}
		})
	}
}

// While the host is down an import still brings what the copy places, but
// Silo's cursor and a requested rescan stay open, so nothing is skipped once
// the host is back.
func TestImportDuringAnOutageKeepsTheCursor(t *testing.T) {
	entries := watchedList(t)
	for _, state := range []string{"refusing", "silent", "dropped"} {
		for _, cursor := range []string{"", "inc:500"} {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				host := oldCopy(t, dir, 10*time.Hour)
				host.state = state
				srv, _ := host.start(t, dir)
				srv.status.requestRescan(context.Background())
				for hour := range 8 {
					items, next, last := importAll(t, srv, entries, cursor)
					if items != 2 || last.GetFault() != nil || next != cursor || !strings.Contains(strings.Join(last.GetWarnings(), " "), "read again at the next sync") {
						t.Fatalf("%s, hour %d: %d items, cursor %q, last page %v", state, hour, items, next, last)
					}
					const rating = pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_RATING
					if items, _, last := importAll(t, srv, entries, "", rating); items != 0 || last.GetFault() != nil || last.GetCompleteSnapshot() {
						t.Fatalf("%s, hour %d: %d ratings, last page %v", state, hour, items, last)
					}
					if !srv.status.fullScanDue(context.Background(), 7, false) {
						t.Fatalf("%s, hour %d: the rescan counts as done", state, hour)
					}
					time.Sleep(time.Hour)
				}
				synctest.Wait()
				host.state = ""
				items, next, last := importAll(t, srv, entries, cursor)
				if items != 5 || last.GetFault() != nil || next == cursor || srv.status.fullScanDue(context.Background(), 7, false) {
					t.Fatalf("%s, then the host is back: %d items, cursor %q, last page %v", state, items, next, last)
				}
			})
		}
	}
}

// A play only the new file maps is found while animap, too, has never loaded.
func TestUnmappedPlayIsCheckedForWithoutAnimap(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		host := oldCopy(t, dir, 10*time.Hour)
		srv, _ := host.start(t, dir)
		srv.mappings.ConfigureAnimap(mapping.DefaultAnimapURL, dir)
		srv.mappings.LoadSaved()
		synctest.Wait()
		host.body = strings.Replace(mappingsAfter, "900", "9001", 1) // published after the start
		time.Sleep(time.Hour)
		if got := answers(t, srv, moviePlay("9001"), moviePlay(mappedFilm)); !slices.Equal(got, []string{"applied", "applied"}) {
			t.Fatalf("answers = %v", got)
		}
	})
}

// While animap is on but has never loaded, every sync imports what the other
// files place, and Silo's cursor and a requested rescan stay open for the
// entries only animap places.
func TestImportBeforeAnimapsFirstLoadKeepsTheCursor(t *testing.T) {
	onlyAnimap := anilist.ListEntry{ID: 3, MediaID: 77, Status: "CURRENT", Progress: 1, UpdatedAt: 1000}
	onlyAnimap.Media.ID, onlyAnimap.Media.Format = 77, "TV"
	entries := append(watchedList(t), onlyAnimap)
	for _, cursor := range []string{"", "inc:500"} {
		dir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			host := oldCopy(t, dir, 10*time.Hour)
			srv, _ := host.start(t, dir)
			srv.mappings.ConfigureAnimap(mapping.DefaultAnimapURL, dir)
			srv.status.requestRescan(context.Background())
			for hour := range 3 {
				items, next, last := importAll(t, srv, entries, cursor)
				if items != 5 || last.GetFault() != nil || next != cursor || !strings.Contains(strings.Join(last.GetWarnings(), " "), "animap mappings are not loaded") || !srv.status.fullScanDue(context.Background(), 7, false) {
					t.Fatalf("hour %d: %d items, cursor %q, last page %v", hour, items, next, last)
				}
				time.Sleep(time.Hour)
			}
			synctest.Wait()
			body := `{"version":2,"generated_at":"2026-12-07T09:10:22Z","sources":{},"attribution":{"license":"ODbL-1.0"},"anime":[` +
				`{"anidb_id":70,"tvdb_id":700,"last":{"regular":12},"episodes":[{"kind":"regular","start":1,"end":1,"tvdb":[{"season":1,"episode":1,"episode_ids":[7001]}]}]}],` +
				`"entries":[{"anilist_id":77,"ids":{"anidb":[70]},"parts":[{"anidb_id":70,"kind":"regular"}]}]}`
			for name, data := range map[string]string{"animap.json": body, "animap.meta.json": fmt.Sprintf(`{"tag":"v2026.12.07","sha256":"%x"}`, sha256.Sum256([]byte(body)))} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			srv, _ = host.start(t, dir)
			srv.mappings.ConfigureAnimap(mapping.DefaultAnimapURL, dir)
			items, next, last := importAll(t, srv, entries, cursor)
			if items != 6 || last.GetFault() != nil || next == cursor {
				t.Fatalf("once animap loaded: %d items, cursor %q, last page %v", items, next, last)
			}
		})
	}
}

// An import waiting for a slow host does not hold up an import with nothing
// changed, nor the admin page.
func TestImportWaitsWithoutHoldingUpOthers(t *testing.T) {
	entries := watchedList(t)
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		host := oldCopy(t, dir, 10*time.Hour)
		host.wait = 25 * time.Second
		srv, _ := host.start(t, dir)
		srv.imports = newImportCache()
		srv.imports.lists[7] = &listSnapshot{entries: entries, fetchedAt: time.Now()}
		list := func(cursor string) *pluginv1.WatchSyncListRemoteStateResponse {
			response, err := srv.ListRemoteState(context.Background(), &pluginv1.WatchSyncListRemoteStateRequest{Context: authContext("7"), PageSize: 100, Cursor: cursor})
			if err != nil {
				t.Error(err)
			}
			return response
		}
		waiting := make(chan *pluginv1.WatchSyncListRemoteStateResponse)
		go func() { waiting <- list("") }()
		time.Sleep(10 * time.Second)
		started := time.Now()
		if response := list("inc:5000"); response.GetFault() != nil || response.GetNextCursor() == "" {
			t.Errorf("an import with nothing changed: %v", response)
		}
		srv.mappingStatus()
		if waited := time.Since(started); waited != 0 {
			t.Errorf("others waited %s", waited)
		}
		if response := <-waiting; len(response.GetItems()) != 5 {
			t.Errorf("the waiting import: %v", response)
		}
	})
}

func TestConfigureStartsReadingTheMappings(t *testing.T) {
	t.Setenv("SILO_PLUGIN_CACHE_DIR", t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		host := &mappingHost{body: mappingsBefore}
		srv, _ := host.start(t, "")
		srv.warmOnce.Do(func() {}) // no animap check
		if err := srv.configureMappings(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(time.Second)
		if host.requests != 2 {
			t.Fatalf("mapping requests = %d before any call", host.requests)
		}
	})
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
