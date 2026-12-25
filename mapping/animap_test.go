package mapping

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// animapFixture is a tiny animap.json:
//
//   - AniDB 100 is on TVDB 500. Regular 1-2 land on S1E1-2, regular 3-4
//     only by Anime-Lists' default, special 1 on another series (600), and
//     special 2 nowhere.
//   - AniDB 101 is on TVDB 500 season 2.
//   - AniDB 200 is a film in two AniDB parts, TMDB movie 777, not on TVDB.
//   - AniDB 201 is a film in three AniDB parts, TMDB movie 888.
//   - AniDB 300 is on TVDB 900, in no entry with parts.
//
// AniList 1000 is all of AniDB 100; 1001 is AniDB 101 then special 1 of
// AniDB 100; 1002 is AniDB 200 combined into one episode; 1003 is
// ambiguous; 1004 is special 2 of AniDB 100 alone; 1005 is a MOVIE entry
// that names AniDB 201's three parts without combining them.
const animapFixture = `{"version":2,"generated_at":"2026-12-07T09:10:22Z",` +
	`"sources":{"mapping":{"revision":"abc"},"anidb":{"titles_dump":"2026-12-07"}},` +
	`"attribution":{"license":"ODbL-1.0","contents_license":"DbCL-1.0","notice":"n"},` +
	`"anime":[` +
	`{"anidb_id":100,"type":"TV","tvdb_id":500,"last":{"regular":4,"special":2},"episodes_listed":true,"episodes":[` +
	`{"kind":"regular","start":1,"end":2,"anidb_episode_ids":[1,2],"tvdb":[{"season":1,"episode":1,"episode_ids":[9001,9002]}]},` +
	`{"kind":"regular","start":3,"end":4,"anidb_episode_ids":[3,4],"tvdb":[{"season":1,"episode":3,"episode_ids":[9003,9004],"default":true}]},` +
	`{"kind":"special","start":1,"end":1,"anidb_episode_ids":[5],"tvdb":[{"series":600,"season":0,"episode":5,"episode_ids":[9601]}]},` +
	`{"kind":"special","start":2,"end":2,"anidb_episode_ids":[6],"tvdb":[]}]},` +
	`{"anidb_id":101,"type":"TV","tvdb_id":500,"last":{"regular":3},"episodes":[` +
	`{"kind":"regular","start":1,"end":3,"tvdb":[{"season":2,"episode":1,"episode_ids":[9011,9012,9013]}]}]},` +
	`{"anidb_id":200,"type":"MOVIE","last":{"regular":2},"episodes":[` +
	`{"kind":"regular","start":1,"end":2,"tmdb_movies":[777]}]},` +
	`{"anidb_id":201,"type":"MOVIE","last":{"regular":3},"episodes":[` +
	`{"kind":"regular","start":1,"end":3,"tmdb_movies":[888]}]},` +
	`{"anidb_id":300,"type":"TV","tvdb_id":900,"last":{"regular":2},"episodes":[` +
	`{"kind":"regular","start":1,"end":2,"tvdb":[{"season":1,"episode":1,"episode_ids":[9901,9902]}]}]}],` +
	`"entries":[` +
	`{"anilist_id":1000,"type":"TV","ids":{"anidb":[100]},"parts":[{"anidb_id":100,"kind":"regular"}]},` +
	`{"anilist_id":1001,"type":"TV","ids":{"anidb":[100,101]},"parts":[{"anidb_id":101,"kind":"regular","start":1,"end":3},{"anidb_id":100,"kind":"special","start":1,"end":1}]},` +
	`{"anilist_id":1002,"type":"MOVIE","ids":{"anidb":[200]},"parts":[{"anidb_id":200,"kind":"regular","combined":true}]},` +
	`{"anilist_id":1003,"type":"TV","ids":{"anidb":[300,301]}},` +
	`{"anilist_id":1004,"type":"SPECIAL","ids":{"anidb":[100]},"parts":[{"anidb_id":100,"kind":"special","start":2,"end":2}]},` +
	`{"anilist_id":1005,"type":"MOVIE","ids":{"anidb":[201]},"parts":[{"anidb_id":201,"kind":"regular"}]}]}`

func fixtureIndex(t *testing.T) *animapIndex {
	t.Helper()
	index, err := parseAnimap(strings.NewReader(animapFixture))
	if err != nil {
		t.Fatal(err)
	}
	return index
}

func TestAnimapResolvesAniDBEpisodesThroughEntryParts(t *testing.T) {
	catalog := Catalog{animap: fixtureIndex(t), AniBridge: NewDataset(Descriptors{
		"anidb:100:R": {"anilist:9999": {"1-4": "1-4"}},
		"anidb:300:R": {"anilist:3000": {"1-2": "1-2"}},
	})}
	for _, tc := range []struct {
		name, anime, scope string
		episode            int
		want               []Target
	}{
		{"whole anime", "100", "R", 2, []Target{{1000, 2}}},
		{"first part of a multi-part entry", "101", "R", 3, []Target{{1001, 3}}},
		{"special after the regular part", "100", "S", 1, []Target{{1001, 4}}},
		{"special alone", "100", "S", 2, []Target{{1004, 1}}},
		{"combined part completes with its last episode", "200", "R", 2, []Target{{1002, 1}}},
		{"a film in parts is one AniList episode", "201", "R", 3, []Target{{1005, 1}}},
		{"no entry names the anime: AniBridge", "300", "R", 2, []Target{{3000, 2}}},
	} {
		got, err := catalog.ResolveAniDB(context.Background(), tc.anime, tc.scope, tc.episode)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v, %v; want %v", tc.name, got, err, tc.want)
		}
	}
	// An earlier part of a combined film is no progress of its own, and no
	// fallback mapping exists for it.
	for _, anime := range []string{"200", "201"} {
		if got, err := catalog.ResolveAniDB(context.Background(), anime, "R", 1); err != nil || len(got) != 0 {
			t.Fatalf("AniDB %s part 1 = %v, %v", anime, got, err)
		}
	}
}

func TestAnimapReverseAniDBListsEntryParts(t *testing.T) {
	catalog := Catalog{animap: fixtureIndex(t), AniBridge: NewDataset(Descriptors{
		"anidb:300:R": {"anilist:1003": {"1-2": "1-2"}},
	})}
	got := catalog.ReverseAniDB(1001, 4)
	want := []AniDBSource{{"100", "S", 1}, {"101", "R", 1}, {"101", "R", 2}, {"101", "R", 3}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ReverseAniDB = %v, want %v", got, want)
	}
	if got := catalog.ReverseAniDB(1001, 2); !reflect.DeepEqual(got, want[1:3]) {
		t.Fatalf("partial progress = %v", got)
	}
	if got := catalog.ReverseAniDB(1005, 1); !reflect.DeepEqual(got, []AniDBSource{{"201", "R", 1}, {"201", "R", 2}, {"201", "R", 3}}) {
		t.Fatalf("film in parts = %v", got)
	}
	// An ambiguous entry has no parts, so AniBridge answers.
	if got := catalog.ReverseAniDB(1003, 1); !reflect.DeepEqual(got, []AniDBSource{{"300", "R", 1}}) {
		t.Fatalf("ambiguous entry = %v", got)
	}
}

func TestAnimapResolvesTVDBEpisodesAndTMDBMovies(t *testing.T) {
	catalog := Catalog{animap: fixtureIndex(t), AniBridge: NewDataset(Descriptors{
		"tvdb_show:500:s1": {"anilist:9999": {"1-4": "1-4"}},
		"tvdb_show:900:s1": {"anilist:3000": {"1-2": "1-2"}},
	})}
	for _, tc := range []struct {
		name, provider, id string
		season, episode    int
		want               []Target
	}{
		{"stated placement wins over AniBridge", "tvdb", "500", 1, 2, []Target{{1000, 2}}},
		{"season of another anime", "tvdb", "500", 2, 2, []Target{{1001, 2}}},
		{"cross-series special", "tvdb", "600", 0, 5, []Target{{1001, 4}}},
		{"default-only placement falls back", "tvdb", "500", 1, 3, []Target{{9999, 3}}},
		{"anime in no entry falls back", "tvdb", "900", 1, 1, []Target{{3000, 1}}},
		{"TMDB movie", "tmdb", "777", -1, 1, []Target{{1002, 1}}},
		{"TMDB movie in parts", "tmdb", "888", -1, 1, []Target{{1005, 1}}},
	} {
		got, err := catalog.Resolve(context.Background(), tc.provider, tc.id, tc.season, tc.episode)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v, %v; want %v", tc.name, got, err, tc.want)
		}
	}
	if _, ok := catalog.ResolveAnimap("tmdb", "777", 1, 1); ok {
		t.Fatal("a TMDB TV show must not map through animap")
	}
	if _, ok := catalog.ResolveAnimap("imdb", "tt1", -1, 1); ok {
		t.Fatal("IMDb must not map through animap")
	}
}

func TestAnimapReverseMapsStatedPlacements(t *testing.T) {
	aniBridge := NewDataset(Descriptors{
		"tvdb_show:500:s1": {"anilist:1000": {"1-4": "1-4"}, "anilist:1004": {"1": "1"}},
		"tmdb_show:42:s1":  {"anilist:1000": {"1-4": "1-4"}},
		"tmdb_movie:777":   {"anilist:1002": {}},
		"imdb_movie:tt7":   {"anilist:1002": {}},
		"tvdb_show:900:s1": {"anilist:1003": {"1-2": "1-2"}},
	})
	catalog := Catalog{animap: fixtureIndex(t), AniBridge: aniBridge}
	show := func(tvdb string, season, episode int, more ...string) MediaSource {
		ids := map[string]string{"tvdb": tvdb}
		for i := 0; i+1 < len(more); i += 2 {
			ids[more[i]] = more[i+1]
		}
		return MediaSource{Season: season, Episode: episode, ExternalIDs: ids}
	}
	for _, tc := range []struct {
		name     string
		catalog  Catalog
		anilist  int
		progress int
		want     []MediaSource
	}{
		{"stated episodes keep animap's placement and gain AniBridge's TMDB id", catalog, 1000, 2,
			[]MediaSource{show("500", 1, 1, "tmdb", "42"), show("500", 1, 2, "tmdb", "42")}},
		{"multi-part entry with a cross-series special", catalog, 1001, 4,
			[]MediaSource{show("500", 2, 1), show("500", 2, 2), show("500", 2, 3), show("600", 0, 5)}},
		{"a default-only episode hands the entry to AniBridge", catalog, 1000, 3,
			[]MediaSource{show("500", 1, 1, "tmdb", "42"), show("500", 1, 2, "tmdb", "42"), show("500", 1, 3, "tmdb", "42")}},
		{"defaults are used when AniBridge has nothing", Catalog{animap: catalog.animap}, 1000, 3,
			[]MediaSource{show("500", 1, 1), show("500", 1, 2), show("500", 1, 3)}},
		{"film gains AniBridge's IMDb id", catalog, 1002, 1,
			[]MediaSource{{Movie: true, ExternalIDs: map[string]string{"tmdb": "777", "imdb": "tt7"}}}},
		{"lands nowhere is trusted over AniBridge", catalog, 1004, 1, nil},
		{"ambiguous entry falls back", catalog, 1003, 1, []MediaSource{show("900", 1, 1)}},
		{"AniBridge's movie is kept when animap names none", Catalog{animap: catalog.animap, AniBridge: NewDataset(Descriptors{
			"tmdb_movie:4004": {"anilist:1004": {}},
		})}, 1004, 1, []MediaSource{{Movie: true, ExternalIDs: map[string]string{"tmdb": "4004"}}}},
	} {
		got := tc.catalog.Reverse(tc.anilist, tc.progress)
		if len(got) == 0 && len(tc.want) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s:\n got %v\nwant %v", tc.name, got, tc.want)
		}
	}
}

func TestAnimapNamesTVDBEpisodeIDs(t *testing.T) {
	catalog := Catalog{animap: fixtureIndex(t)}
	for _, tc := range []struct {
		source AniDBSource
		want   string
	}{
		{AniDBSource{"100", "R", 2}, "9002"},
		{AniDBSource{"100", "S", 1}, "9601"},
		{AniDBSource{"100", "S", 2}, ""}, // lands nowhere
		{AniDBSource{"100", "R", 3}, ""}, // default only
		{AniDBSource{"200", "R", 1}, ""}, // not on TVDB
		{AniDBSource{"999", "R", 1}, ""}, // no row
	} {
		got, ok := catalog.AniDBTVDBEpisode(tc.source)
		if ok != (tc.want != "") || got.EpisodeID != tc.want {
			t.Errorf("%v = %v, %v; want %q", tc.source, got, ok, tc.want)
		}
	}
	if got, _ := catalog.AniDBTVDBEpisode(AniDBSource{"100", "S", 1}); got.Series != 600 || got.Season != 0 || got.Episode != 5 {
		t.Fatalf("cross-series placement = %+v", got)
	}
}

func TestAnimapRefusesBrokenDocuments(t *testing.T) {
	for name, doc := range map[string]string{
		"other version":       strings.Replace(animapFixture, `"version":2`, `"version":3`, 1),
		"version not first":   `{"generated_at":"2026-12-07T09:10:22Z","version":2}`,
		"earlier v2 shape":    strings.Replace(animapFixture, `"mapping":{"revision":"abc"}`, `"anime_lists":{}`, 1),
		"anime out of order":  strings.Replace(animapFixture, `"anidb_id":101,"type":"TV"`, `"anidb_id":99,"type":"TV"`, 1),
		"part names no row":   strings.Replace(animapFixture, `"parts":[{"anidb_id":100,"kind":"regular"}]`, `"parts":[{"anidb_id":555,"kind":"regular"}]`, 1),
		"part past last":      strings.Replace(animapFixture, `"start":1,"end":3},{"anidb_id":100`, `"start":1,"end":4},{"anidb_id":100`, 1),
		"episode ids missing": strings.Replace(animapFixture, `"episode_ids":[9011,9012,9013]`, `"episode_ids":[9011]`, 1),
		"truncated":           animapFixture[:len(animapFixture)/2],
	} {
		if _, err := parseAnimap(strings.NewReader(doc)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// animapServer serves the fixture as a GitHub release: the latest download
// URL redirects to the tagged asset, which has a .sha256 sidecar.
type animapServer struct {
	*httptest.Server
	tag       atomic.Value
	body      atomic.Value
	checksum  atomic.Value
	downloads atomic.Int32
	down      atomic.Bool
}

func newAnimapServer(t *testing.T) *animapServer {
	s := &animapServer{}
	s.tag.Store("v2026.12.07")
	s.setBody(animapFixture)
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.down.Load() {
			http.Error(w, "offline", http.StatusServiceUnavailable)
			return
		}
		tag := s.tag.Load().(string)
		switch r.URL.Path {
		case "/latest/animap.json":
			http.Redirect(w, r, "/releases/download/"+tag+"/animap.json", http.StatusFound)
		case "/releases/download/" + tag + "/animap.json":
			s.downloads.Add(1)
			_, _ = w.Write([]byte(s.body.Load().(string)))
		case "/releases/download/" + tag + "/animap.json.sha256":
			_, _ = w.Write([]byte(s.checksum.Load().(string) + "  animap.json\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *animapServer) setBody(body string) {
	sum := sha256.Sum256([]byte(body))
	s.body.Store(body)
	s.checksum.Store(hex.EncodeToString(sum[:]))
}

func animapTestClient(server *animapServer, dir string, now *time.Time) *Client {
	client := NewClient(server.Client())
	client.animapMinRows = 1
	client.now = func() time.Time { return *now }
	client.ConfigureAnimap(server.URL+"/latest/animap.json", dir)
	return client
}

func TestAnimapSyncChecksTagVerifiesAndPersists(t *testing.T) {
	server := newAnimapServer(t)
	dir := t.TempDir()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	client := animapTestClient(server, dir, &now)

	client.WarmAnimap(context.Background())
	status := client.Status()[0]
	if status.Name != "animap" || status.Release != "v2026.12.07" || status.Entries != 5 || status.LastError != "" ||
		!status.BuiltAt.Equal(time.Date(2026, 12, 7, 9, 10, 22, 0, time.UTC)) {
		t.Fatalf("status = %+v", status)
	}
	if _, err := os.Stat(filepath.Join(dir, animapFile)); err != nil {
		t.Fatalf("last good copy not saved: %v", err)
	}

	// A day later the same tag downloads nothing.
	now = now.Add(25 * time.Hour)
	client.WarmAnimap(context.Background())
	if server.downloads.Load() != 1 {
		t.Fatalf("downloads = %d, want 1", server.downloads.Load())
	}
	if status := client.Status()[0]; !status.CheckedAt.Equal(now) {
		t.Fatalf("checked at = %v", status.CheckedAt)
	}

	// A new release whose checksum does not match is refused, and the held
	// copy stays.
	now = now.Add(25 * time.Hour)
	server.tag.Store("v2026.12.14")
	server.body.Store(strings.Replace(animapFixture, `"tmdb_movies":[777]`, `"tmdb_movies":[778]`, 1))
	client.WarmAnimap(context.Background())
	status = client.Status()[0]
	if !strings.Contains(status.LastError, "checksum") || status.Release != "v2026.12.07" {
		t.Fatalf("status after bad checksum = %+v", status)
	}
	catalog, _ := client.catalog(client.now())
	if targets, ok := catalog.ResolveAnimap("tmdb", "777", -1, 1); !ok || targets[0].AniListID != 1002 {
		t.Fatalf("held copy lost: %v", targets)
	}

	// A fresh process with the upstream down loads the saved copy.
	server.down.Store(true)
	restarted := animapTestClient(server, dir, &now)
	restarted.WarmAnimap(context.Background())
	catalog, _ = restarted.catalog(restarted.now())
	if targets, ok := catalog.ResolveAnimap("tvdb", "500", 1, 1); !ok || !reflect.DeepEqual(targets, []Target{{1000, 1}}) {
		t.Fatalf("saved copy not used: %v", targets)
	}
	if status := restarted.Status()[0]; status.LastError == "" || status.Release != "v2026.12.07" {
		t.Fatalf("restarted status = %+v", status)
	}
}

func TestAnimapFailureFallsBackToAniBridge(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/anibridge":
			_, _ = w.Write([]byte(`{"$meta":{"schema_version":"3.0.0"},"tvdb_show:500:s1":{"anilist:9999":{"1-4":"1-4"}}}`))
		case "/anime-list.xml":
			_, _ = w.Write([]byte(`<anime-list/>`))
		default:
			http.Error(w, "offline", http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	client := NewClient(server.Client())
	client.url = server.URL + "/anibridge"
	client.animeListsURL = server.URL + "/anime-list.xml"
	client.ConfigureAnimap(server.URL+"/animap.json", "")
	client.WarmAnimap(context.Background())
	catalog, err := client.Dataset(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	targets, err := catalog.Resolve(context.Background(), "tvdb", "500", 1, 2)
	if err != nil || !reflect.DeepEqual(targets, []Target{{9999, 2}}) {
		t.Fatalf("targets = %v, %v", targets, err)
	}
	if status := client.Status()[0]; status.Name != "animap" || !strings.Contains(status.LastError, "503") {
		t.Fatalf("status = %+v", status)
	}
}

func TestAnimapWorksWhenItCannotBeSaved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write to every directory")
	}
	server := newAnimapServer(t)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	client := animapTestClient(server, dir, &now)
	client.WarmAnimap(context.Background())
	if status := client.Status()[0]; status.LastError != "" || status.Release != "v2026.12.07" || status.Entries != 5 {
		t.Fatalf("status = %+v", status)
	}
}
