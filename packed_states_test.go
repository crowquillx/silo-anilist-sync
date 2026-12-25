package main

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
	"github.com/crowquillx/silo-anilist-sync/mapping"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// remoteStates is every message of an expansion without Shoko VFS shows.
func remoteStates(entries []anilist.ListEntry, dataset mapping.Catalog) ([]*pluginv1.WatchSyncRemoteState, []anilist.ListEntry) {
	states, unmapped, _ := remoteStatesWithShoko(entries, dataset, nil)
	return states, unmapped
}

func remoteStatesWithShoko(entries []anilist.ListEntry, dataset mapping.Catalog, shows *shokoIndex) ([]*pluginv1.WatchSyncRemoteState, []anilist.ListEntry, int) {
	states, unmapped, skipped := watchedStates(entries, dataset, shows)
	return states.page(0, states.len()), unmapped, skipped
}

func packedTestEntry(id, mediaID int, format string, progress, updatedAt int) anilist.ListEntry {
	entry := anilist.ListEntry{ID: id, MediaID: mediaID, Status: "CURRENT", Progress: progress, UpdatedAt: updatedAt}
	entry.Media.ID, entry.Media.Format = mediaID, format
	entry.Media.Title.Romaji = "Romaji"
	entry.Media.StartDate.Year = 2020
	return entry
}

// packedShokoFixture covers each kind of watched state: VFS episodes and a
// VFS special named by their own IDs or by animap's TVDB episode ID, other
// shows' episodes with one or several show IDs, a movie, and entries with no
// state.
func packedShokoFixture(t *testing.T) ([]anilist.ListEntry, mapping.Catalog, *shokoIndex) {
	t.Helper()
	index := newShokoIndex()
	index.shows["tvdb"] = map[string]struct{}{"100": {}}
	index.animes["24"] = struct{}{}
	index.episodes[shokoAniDBKey{"24", "R", 1}] = &shokoIndexedEpisode{contentID: "r1", ids: map[string]string{"tvdb": "7001", "imdb": "tt1"}}
	index.episodes[shokoAniDBKey{"24", "S", 1}] = &shokoIndexedEpisode{contentID: "s1", ids: map[string]string{"tmdb": "8001"}}
	english := packedTestEntry(1, 42, "TV", 3, 1756500000)
	english.Media.Title.English = "English"
	entries := []anilist.ListEntry{
		english,
		packedTestEntry(2, 43, "TV", 1, 100), // only the VFS show: skipped
		packedTestEntry(3, 44, "TV", 2, 0),
		packedTestEntry(4, 45, "MOVIE", 1, 200),
		packedTestEntry(5, 46, "TV", 1, 300), // unmapped
		packedTestEntry(6, 44, "TV", 0, 400), // not started
	}
	dataset, err := mapping.Catalog{AniBridge: mapping.NewDataset(mapping.Descriptors{
		"tvdb_show:100:s1": {"anilist:43": {"1-12": "1-12"}},
		"tvdb_show:200:s2": {"anilist:44": {"1-12": "1-12"}},
		"tmdb_show:201:s2": {"anilist:44": {"1-1": "1-1"}},
		"tmdb_movie:500":   {"anilist:45": {}},
	})}.WithAnimap(strings.NewReader(`{"version":2,` +
		`"generated_at":"2026-12-07T09:10:22Z","sources":{},"attribution":{"license":"ODbL-1.0"},"anime":[` +
		`{"anidb_id":24,"tvdb_id":300,"last":{"regular":2,"special":1},"episodes":[` +
		`{"kind":"regular","start":1,"end":2,"tvdb":[{"season":1,"episode":1,"episode_ids":[24001,24002]}]},` +
		`{"kind":"special","start":1,"end":1,"tvdb":[{"season":0,"episode":1,"episode_ids":[24101]}]}]}],` +
		`"entries":[{"anilist_id":42,"ids":{"anidb":[24]},"parts":[{"anidb_id":24,"kind":"regular"},{"anidb_id":24,"kind":"special"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return entries, dataset, index
}

func TestPackedPagesHoldTheSameMessages(t *testing.T) {
	entries, dataset, index := packedShokoFixture(t)
	const episodeType, movieType = pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE, pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE
	watched := func(unix int64) *pluginv1.WatchSyncRemoteWatchedState {
		state := &pluginv1.WatchSyncRemoteWatchedState{PlayCount: 1}
		if unix > 0 {
			state.LastWatchedAt = &timestamppb.Timestamp{Seconds: unix}
		}
		return state
	}
	vfs := func(key string, ids map[string]string) *pluginv1.WatchSyncRemoteState {
		return &pluginv1.WatchSyncRemoteState{ProviderItemKey: key, Watched: watched(1756500000), Media: &pluginv1.WatchSyncMedia{
			MediaType: episodeType, Title: "English", SeriesTitle: "English", ExternalIds: ids,
		}}
	}
	show := func(key, title string, unix int64, season, episode int32, ids map[string]string) *pluginv1.WatchSyncRemoteState {
		return &pluginv1.WatchSyncRemoteState{ProviderItemKey: key, Watched: watched(unix), Media: &pluginv1.WatchSyncMedia{
			MediaType: episodeType, Title: title, Year: 2020, SeriesTitle: title, SeriesYear: 2020,
			SeriesExternalIds: ids, SeasonNumber: season, EpisodeNumber: episode,
		}}
	}
	want := []*pluginv1.WatchSyncRemoteState{
		vfs("anilist:1:anidb:24:r1", map[string]string{"tvdb": "7001", "imdb": "tt1"}),
		vfs("anilist:1:anidb:24:r2", map[string]string{"tvdb": "24002"}),
		vfs("anilist:1:anidb:24:s1", map[string]string{"tmdb": "8001"}),
		show("anilist:1:s0:e1", "English", 1756500000, 0, 1, map[string]string{"tvdb": "300", "anilist": "42"}),
		show("anilist:1:s1:e1", "English", 1756500000, 1, 1, map[string]string{"tvdb": "300", "anilist": "42"}),
		show("anilist:3:s2:e1", "Romaji", 0, 2, 1, map[string]string{"tvdb": "200", "tmdb": "201", "anilist": "44"}),
		show("anilist:3:s2:e2", "Romaji", 0, 2, 2, map[string]string{"tvdb": "200", "anilist": "44"}),
		{ProviderItemKey: "anilist:4:movie", Watched: watched(200), Media: &pluginv1.WatchSyncMedia{
			MediaType: movieType, Title: "Romaji", Year: 2020, ExternalIds: map[string]string{"tmdb": "500", "anilist": "45"},
		}},
	}
	states, unmapped, skipped := watchedStates(entries, dataset, index)
	if len(unmapped) != 1 || unmapped[0].ID != 5 || skipped != 1 {
		t.Fatalf("unmapped = %v, skipped = %d", unmapped, skipped)
	}
	for _, size := range []int{1, 3, len(want)} {
		var got []*pluginv1.WatchSyncRemoteState
		for start := 0; start < states.len(); start += size {
			got = append(got, states.page(start, min(start+size, states.len()))...)
		}
		if len(got) != len(want) {
			t.Fatalf("page size %d: %d states, want %d: %v", size, len(got), len(want), got)
		}
		for i := range want {
			if !proto.Equal(got[i], want[i]) {
				t.Errorf("page size %d, state %d = %v, want %v", size, i, got[i], want[i])
			}
		}
	}
	if states.page(0, 0) != nil {
		t.Error("an empty page must have no items")
	}
	// Episodes of one show with the same IDs share them.
	if len(states.ids) != 2+1+1+1+2+1+1 {
		t.Errorf("stored IDs = %v", states.ids)
	}
}

// releaseServer holds a list of a three-episode show and a scored movie. Any
// AniList request fails, so an answer without a fault used the held list.
func releaseServer(t *testing.T) *server {
	old := anilist.Endpoint
	anilist.Endpoint = "http://127.0.0.1:0"
	t.Cleanup(func() { anilist.Endpoint = old })
	movie := packedTestEntry(2, 50, "MOVIE", 1, 200)
	movie.Score = 80
	return &server{
		mappings: mapping.NewClient(&http.Client{Transport: mappingTransport(featureMappings)}),
		imports:  seededImports(7, []anilist.ListEntry{packedTestEntry(1, 10, "TV", 3, 100), movie}, time.Now()),
	}
}

func releasePage(t *testing.T, srv *server, token string, size int32, kind pluginv1.WatchSyncRemoteStateKind) *pluginv1.WatchSyncListRemoteStateResponse {
	t.Helper()
	response, err := srv.ListRemoteState(context.Background(), &pluginv1.WatchSyncListRemoteStateRequest{
		Context: authContext("7"), PageSize: size, PageToken: token, StateKinds: []pluginv1.WatchSyncRemoteStateKind{kind},
	})
	if err != nil || response.GetFault() != nil {
		t.Fatalf("response = %v, err = %v", response, err)
	}
	return response
}

const (
	watchedKind = pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_WATCHED
	ratingKind  = pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_RATING
)

// heldImports counts the lists and expansions held, and whether the release
// timer is set.
func heldImports(c *importCache) (lists, prepared int, timer bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.lists), len(c.prepared), c.release != nil
}

func TestFinishedExpansionIsReleasedAndItsLastPageCanBeRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := releaseServer(t)
		first := releasePage(t, srv, "", 3, watchedKind)
		last := releasePage(t, srv, first.GetNextPageToken(), 3, watchedKind)
		if last.GetNextPageToken() != "" || len(last.GetItems()) != 1 {
			t.Fatalf("last page = %v", last)
		}
		retry := func(when string) {
			t.Helper()
			if got := releasePage(t, srv, first.GetNextPageToken(), 3, watchedKind); !proto.Equal(got, last) {
				t.Fatalf("last page retried %s = %v, want %v", when, got, last)
			}
		}
		slot := preparedSlot{userID: 7}
		held := srv.imports.prepared[slot]
		time.Sleep(preparedGrace - time.Second)
		retry("within the grace")
		if held == nil || srv.imports.prepared[slot] != held {
			t.Fatal("the retry did not use the held expansion")
		}
		// The retry finished the traversal again.
		time.Sleep(preparedGrace - time.Second)
		if _, prepared, _ := heldImports(srv.imports); prepared != 1 {
			t.Fatal("the expansion was dropped within the grace of its last use")
		}
		time.Sleep(2 * time.Second)
		if lists, prepared, _ := heldImports(srv.imports); lists != 1 || prepared != 0 {
			t.Fatalf("after the grace: %d lists, %d expansions", lists, prepared)
		}
		retry("after the grace")
		ratings := releasePage(t, srv, "", 10, ratingKind)
		if len(ratings.GetItems()) != 1 || ratings.GetItems()[0].GetRating().GetRating() != 8 {
			t.Fatalf("ratings from the held list = %v", ratings)
		}
	})
}

func TestExpansionStaysWhileAnotherTraversalPagesThroughIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := releaseServer(t)
		token := releasePage(t, srv, "", 1, watchedKind).GetNextPageToken()
		held := srv.imports.prepared[preparedSlot{userID: 7}]
		releasePage(t, srv, "", 10, watchedKind) // another traversal ends
		token = releasePage(t, srv, token, 1, watchedKind).GetNextPageToken()
		time.Sleep(3 * preparedGrace)
		releasePage(t, srv, token, 1, watchedKind)
		if held == nil || srv.imports.prepared[preparedSlot{userID: 7}] != held {
			t.Fatal("the expansion was dropped under a running traversal")
		}
	})
}

func TestExpiredListsAreReleasedWithoutAnotherImport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := releaseServer(t)
		// Account 7 stops after its first page, and account 8's list is
		// newer.
		cache := srv.imports
		time.Sleep(10 * time.Minute)
		cache.lists[8] = &listSnapshot{fetchedAt: time.Now()}
		releasePage(t, srv, "", 1, watchedKind)
		releasePage(t, srv, "", 10, ratingKind)
		time.Sleep(20*time.Minute - time.Second)
		if lists, prepared, _ := heldImports(cache); lists != 2 || prepared != 1 {
			t.Fatalf("before the expiry: %d lists, %d expansions", lists, prepared)
		}
		time.Sleep(2 * time.Second)
		if lists, prepared, timer := heldImports(cache); lists != 1 || prepared != 0 || !timer {
			t.Fatalf("after the first expiry: %d lists, %d expansions, timer = %v", lists, prepared, timer)
		}
		time.Sleep(10 * time.Minute)
		if lists, _, timer := heldImports(cache); lists != 0 || timer {
			t.Fatalf("after the last expiry: %d lists, timer = %v", lists, timer)
		}
	})
}

// An expansion that finishes after its list was replaced answers its own
// page but is not kept, since nothing would drop it.
func TestExpansionWithoutItsListIsNotKept(t *testing.T) {
	srv := releaseServer(t)
	old := srv.imports.lists[7]
	key := preparedKey{userID: 7, snapshotAt: old.fetchedAt}
	prepared, err := srv.imports.prepare(context.Background(), key, func(dataset mapping.Catalog) *preparedImport {
		srv.imports.lists[7] = &listSnapshot{fetchedAt: old.fetchedAt.Add(time.Minute)}
		states, _, _ := watchedStates(old.entries, dataset, nil)
		return &preparedImport{states: states}
	}, srv.mappings.Dataset)
	if err != nil || prepared.states.len() != 4 {
		t.Fatalf("prepared = %v, err = %v", prepared, err)
	}
	if _, held, _ := heldImports(srv.imports); held != 0 {
		t.Fatalf("%d expansions kept without their list", held)
	}
}
