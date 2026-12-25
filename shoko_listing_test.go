package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"path"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crowquillx/silo-anilist-sync/internal/testhttp"
	"github.com/crowquillx/silo-anilist-sync/silostate"
)

// siloModel answers like a Silo server, in memory: the profile's own reads
// with their limits, hidden names and folded multi-episode files, and the
// administrator listing, which has none of those. Its rules follow
// silo-server's catalog.AccessFilter, FoldSpannedEpisodes, buildEpisodeResponses
// and ListAdminCatalogItems.
type siloModel struct {
	disabled map[int]bool // libraries that are turned off
	series   []*modelSeries
	profiles map[string]modelProfile // "main" is the primary profile
	// hideNames leaves file names out for every profile but the primary one.
	hideNames bool
	pageSize  int
	// answer replaces the answer to a path when it returns one.
	answer func(path string, page int) *http.Response
	// afterPage changes the catalog after a page of the admin listing.
	afterPage func(page int)

	mu       sync.Mutex
	requests int
	pages    int
	seasons  int // season lists read, one for each series the listing does not answer for
}

const modelLibraries = 3

type modelProfile struct {
	allowed map[int]bool // nil without a library limit
	hidden  map[int]bool // libraries the profile hid itself
	quality int          // highest playable height, 0 without a limit
	rated   bool         // cannot see series above its rating
}

type modelSeries struct {
	id       string
	mature   bool
	episodes []*modelEpisode
}

type modelEpisode struct {
	id             string
	season, number int
	files          []modelFile
}

type modelFile struct {
	library, height int
	path            string
	// last is the last episode a multi-episode file holds, or 0.
	last int
}

func (p modelProfile) library(id int) bool {
	return (p.allowed == nil || p.allowed[id]) && !p.hidden[id]
}

func (p modelProfile) plays(f modelFile) bool {
	return p.library(f.library) && (p.quality == 0 || f.height <= p.quality)
}

func (p modelProfile) sees(s *modelSeries) bool {
	if s.mature && p.rated {
		return false
	}
	seen := false
	for _, e := range s.episodes {
		for _, f := range e.files {
			if p.hidden[f.library] {
				return false
			}
			seen = seen || p.library(f.library)
		}
	}
	return seen
}

// served are the files that play an episode: its own, then those of earlier
// episodes that reach it. Each comes with the episode it is linked to.
func (s *modelSeries) served(e *modelEpisode) (files []modelFile, owners []*modelEpisode) {
	for _, owner := range s.episodes {
		if owner.season != e.season || owner.number > e.number {
			continue
		}
		for _, f := range owner.files {
			if owner == e || f.last >= e.number {
				files, owners = append(files, f), append(owners, owner)
			}
		}
	}
	return files, owners
}

func (s *modelSeries) season(number int) []*modelEpisode {
	var out []*modelEpisode
	for _, e := range s.episodes {
		if files, _ := s.served(e); e.season == number && len(files) > 0 {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b *modelEpisode) int { return cmp.Compare(a.number, b.number) })
	return out
}

// listed is a season as a profile's episode list shows it.
func (s *modelSeries) listed(p modelProfile, number int) []*modelEpisode {
	plays := func(e *modelEpisode) (files []modelFile, owners []*modelEpisode) {
		served, by := s.served(e)
		for i, f := range served {
			if p.plays(f) {
				files, owners = append(files, f), append(owners, by[i])
			}
		}
		return files, owners
	}
	var out []*modelEpisode
	folded := map[*modelEpisode]bool{}
	reached := map[*modelEpisode]int{}
	for _, e := range s.season(number) {
		files, owners := plays(e)
		if len(files) == 0 && p.quality != 0 {
			continue
		}
		if len(owners) > 0 && owners[0] != e && !slices.ContainsFunc(owners, func(o *modelEpisode) bool { return o != owners[0] }) && !folded[owners[0]] {
			first := owners[0]
			firstFiles, _ := plays(first)
			all := !slices.ContainsFunc(firstFiles, func(f modelFile) bool { return f.last < e.number })
			if reached[first] == 0 {
				reached[first] = first.number
			}
			if all && e.number == reached[first]+1 {
				reached[first], folded[e] = e.number, true
				continue
			}
		}
		out = append(out, e)
	}
	return out
}

func modelJSON(v any) *http.Response {
	data, _ := json.Marshal(v)
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(string(data)))}
}

func modelStatus(status int) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{}`))}
}

type object = map[string]any

func (m *siloModel) RoundTrip(r *http.Request) (*http.Response, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests++
	p := strings.TrimPrefix(r.URL.Path, "/api/v2")
	if p == "/admin/catalog/items" {
		m.pages++
	}
	if m.answer != nil {
		if response := m.answer(p, m.pages); response != nil {
			return response, nil
		}
	}
	id := r.Header.Get("X-Profile-Id")
	profile := m.profiles[id]
	parts := strings.Split(strings.Trim(p, "/"), "/")
	if admin := parts[0] == "admin" || p == "/libraries"; admin && id != "main" {
		return modelStatus(http.StatusForbidden), nil
	}
	items := []object{}
	switch {
	case p == "/profiles":
		return modelJSON(object{"items": []object{{"id": "main", "is_primary": true}, {"id": "p"}}}), nil
	case p == "/account/me":
		return modelJSON(object{"id": "7"}), nil
	case p == "/admin/catalog/capabilities":
		return modelJSON(object{"item_file_paths": true}), nil
	case p == "/libraries", strings.HasPrefix(p, "/admin/users/7/profiles/"):
		for library := range modelLibraries {
			if p == "/libraries" || (m.profiles[parts[len(parts)-2]].library(library) && !m.disabled[library]) {
				items = append(items, object{"id": strconv.Itoa(library), "enabled": !m.disabled[library]})
			}
		}
	case p == "/admin/catalog/items":
		return m.listing(r.URL.Query().Get("cursor")), nil
	case p == "/catalog":
		for _, s := range m.series {
			if profile.sees(s) {
				items = append(items, object{"content_id": s.id, "type": "series", "tvdb_id": s.id[1:]})
			}
		}
	case parts[1] == "series":
		i := slices.IndexFunc(m.series, func(s *modelSeries) bool { return s.id == parts[2] })
		if i < 0 || !profile.sees(m.series[i]) {
			return modelStatus(http.StatusNotFound), nil
		}
		s := m.series[i]
		if len(parts) == 4 {
			m.seasons++
			for season := range 10 {
				if len(s.season(season)) > 0 {
					items = append(items, object{"season_number": season})
				}
			}
			break
		}
		season, _ := strconv.Atoi(parts[4])
		for _, e := range s.listed(profile, season) {
			items = append(items, object{"content_id": e.id, "season_number": e.season, "episode_number": e.number, "tvdb_id": e.id})
		}
	default: // versions
		for _, s := range m.series {
			for _, e := range s.episodes {
				if e.id != parts[2] || !profile.sees(s) {
					continue
				}
				files, _ := s.served(e)
				for _, f := range files {
					if version := (object{}); profile.plays(f) {
						if id == "main" || !m.hideNames {
							version["file_name"] = path.Base(f.path)
						}
						items = append(items, version)
					}
				}
				return modelJSON(object{"items": items}), nil
			}
		}
		return modelStatus(http.StatusNotFound), nil
	}
	return modelJSON(object{"items": items}), nil
}

func (m *siloModel) listing(after string) *http.Response {
	type row struct {
		series  *modelSeries
		episode *modelEpisode
	}
	var rows []row
	for _, s := range m.series {
		for _, e := range s.episodes {
			if e.id <= after {
				continue
			}
			served, _ := s.served(e)
			if slices.ContainsFunc(served, func(f modelFile) bool { return !m.disabled[f.library] }) {
				rows = append(rows, row{s, e})
			}
		}
	}
	slices.SortFunc(rows, func(a, b row) int { return cmp.Compare(a.episode.id, b.episode.id) })
	page := object{"has_more": false}
	if len(rows) > m.pageSize {
		rows = rows[:m.pageSize]
		page = object{"has_more": true, "next_cursor": rows[m.pageSize-1].episode.id}
	}
	var items []object
	for _, row := range rows {
		versions := []object{}
		for _, f := range row.episode.files {
			if !m.disabled[f.library] {
				versions = append(versions, object{"library_id": strconv.Itoa(f.library), "resolution": strconv.Itoa(f.height) + "p", "file_path": f.path})
			}
		}
		e := row.episode
		items = append(items, object{"content_id": e.id, "type": "episode", "series_id": row.series.id, "season_number": e.season, "episode_number": e.number, "tvdb_id": e.id, "versions": versions})
	}
	if m.afterPage != nil {
		m.afterPage(m.pages)
	}
	return modelJSON(object{"items": items, "page": page})
}

// modelPacer is shared, as a new one holds its second request back until it
// knows that the server has no limit.
var modelPacer = silostate.NewPacer(time.Microsecond)

// indexes builds the profile's index from its own reads and with the listing.
// The first is nil when those reads fail.
func (m *siloModel) indexes(t *testing.T, profile string) (own, listed *shokoIndex, err error) {
	t.Helper()
	silo := testhttp.Serve(m)
	defer silo.Close()
	client := silostate.NewClient(silostate.Config{BaseURL: silo.URL, APIKey: "key", ProfileID: profile})
	own, _ = buildShokoIndex(context.Background(), client, time.Unix(0, 0))
	m.requests, m.pages, m.seasons = 0, 0, 0
	listed, err = buildShokoIndex(context.Background(), &listedCatalog{Client: client.Paced(modelPacer)}, time.Unix(0, 0))
	return own, listed, err
}

// indexDiff names the first difference of two indexes.
func indexDiff(own, listed *shokoIndex) string {
	if own == nil || listed == nil {
		return fmt.Sprintf("own reads gave %v, the listing %v", own, listed)
	}
	if !reflect.DeepEqual(own.shows, listed.shows) || !reflect.DeepEqual(own.animes, listed.animes) {
		return fmt.Sprintf("shows %v and %v, animes %v and %v", own.shows, listed.shows, own.animes, listed.animes)
	}
	for key := range own.episodes {
		if !reflect.DeepEqual(own.episodes[key], listed.episodes[key]) {
			return fmt.Sprintf("%v is %+v and %+v", key, own.episodes[key], listed.episodes[key])
		}
	}
	if len(own.episodes) != len(listed.episodes) {
		return fmt.Sprintf("%d and %d episodes", len(own.episodes), len(listed.episodes))
	}
	return ""
}

func vfsName(show, anime, season, number int) string {
	return fmt.Sprintf("Show %d - S%02dE%02d [Shoko Series=1] [AniDB Anime=%d] [Shoko File=9].mkv", show, season, number, anime)
}

// modelShow makes a show of two seasons of four episodes and two specials.
func modelShow(i int, kind string) *modelSeries {
	s := &modelSeries{id: "s" + strconv.Itoa(1000+i)}
	add := func(season, number int, name string) {
		s.episodes = append(s.episodes, &modelEpisode{
			id: fmt.Sprintf("e%d-%d-%d", 1000+i, season, number), season: season, number: number,
			files: []modelFile{{library: 0, height: 1080, path: "/media/" + s.id + "/" + name}},
		})
	}
	for n := range 8 {
		season, number := n/4+1, n%4+1
		switch kind {
		case "vfs":
			add(season, number, vfsName(i, i*10+season, season, number))
		case "renumbered":
			add(1, n+1, vfsName(i, i*10+season, season, number))
		default:
			add(season, number, fmt.Sprintf("Show %d - S%02dE%02d.mkv", i, season, number))
		}
	}
	for n := 1; n <= 2; n++ {
		if kind == "ordinary" {
			add(0, n, fmt.Sprintf("Show %d - S00E%02d.mkv", i, n))
		} else {
			add(0, n, vfsName(i, i*10+1, 0, n))
		}
	}
	return s
}

func newSiloModel(shows int, kind func(i int) string) *siloModel {
	m := &siloModel{pageSize: 7, profiles: map[string]modelProfile{"main": {}, "p": {}}}
	for i := range shows {
		m.series = append(m.series, modelShow(i, kind(i)))
	}
	return m
}

func mostly(kind string) func(int) string {
	return func(i int) string {
		if i%5 == 4 {
			return map[bool]string{true: "vfs", false: "ordinary"}[kind == "ordinary"]
		}
		return kind
	}
}

func TestListingGivesTheIndexOfTheProfilesOwnReads(t *testing.T) {
	for _, kind := range []string{"ordinary", "vfs", "renumbered"} {
		for _, hidden := range []bool{false, true} {
			m := newSiloModel(20, mostly(kind))
			m.hideNames, m.pageSize = hidden, 200
			own, listed, err := m.indexes(t, "p")
			if err != nil || indexDiff(own, listed) != "" {
				t.Fatalf("%s, hidden %v: err %v, %s", kind, hidden, err, indexDiff(own, listed))
			}
			// The series, five questions about the listing, and its one page.
			if m.requests != 7 {
				t.Errorf("%s, hidden %v: %d requests", kind, hidden, m.requests)
			}
		}
	}
}

// randomModel mixes everything that makes a profile's reads differ from the
// listing: several libraries and versions, quality, ratings, hidden libraries,
// multi-episode files, ordinary files among links, and paths of Windows.
func randomModel(rng *rand.Rand) *siloModel {
	kinds := []string{"ordinary", "vfs", "vfs", "renumbered"}
	m := newSiloModel(shokoListingMinSeries+15, func(int) string { return kinds[rng.IntN(len(kinds))] })
	m.pageSize = 1 + rng.IntN(30)
	m.hideNames = rng.IntN(2) == 0
	chance := func(n int) bool { return rng.IntN(n) == 0 }
	set := func(n int) map[int]bool {
		out := map[int]bool{}
		for library := range modelLibraries {
			out[library] = chance(n)
		}
		return out
	}
	p := modelProfile{rated: chance(2)}
	if chance(3) {
		p.allowed = set(2)
		p.allowed[0] = true
	}
	if chance(3) {
		p.hidden = set(3)
		p.hidden[0] = false
	}
	if chance(3) {
		p.quality = []int{1080, 2160}[rng.IntN(2)]
	}
	m.profiles["p"] = p
	if chance(10) {
		m.disabled = set(2)
	}
	windows := chance(5)
	for _, s := range m.series {
		s.mature = chance(5)
		home := rng.IntN(modelLibraries)
		odd := chance(2)
		for i, e := range s.episodes {
			if len(e.files) == 0 {
				continue // held by the file before it
			}
			f := &e.files[0]
			f.library = home
			if !odd {
				continue
			}
			switch rng.IntN(20) {
			case 0: // a second version in another library
				e.files = append(e.files, modelFile{library: rng.IntN(modelLibraries), height: 720, path: f.path})
			case 1: // merged with an ordinary file
				e.files = append(e.files, modelFile{library: rng.IntN(modelLibraries), height: 720, path: "/other/plain.mkv"})
			case 2:
				f.height = 2160
			case 3:
				f.library = rng.IntN(modelLibraries)
			case 4: // a file with several episodes
				place, last := fmt.Sprintf("E%02d", e.number), e.number+1+rng.IntN(2)
				if !strings.Contains(f.path, place) {
					break // renumbered, where the model has no file numbers
				}
				f.path, f.last = strings.Replace(f.path, place, fmt.Sprintf("%s-E%02d", place, last), 1), last
				if i+1 < len(s.episodes) && chance(2) {
					s.episodes[i+1].files = nil
				}
			case 5: // an ordinary file where a link was, or a link among them
				f.path = []string{"/other/plain.mkv", "/other/" + vfsName(900, 900, 5, 5), "/other/X [AniDB Anime=77].mkv"}[rng.IntN(3)]
			case 6: // links that disagree
				e.files = append(e.files, modelFile{library: home, height: 1080, path: "/other/" + vfsName(900, 901, 5, 5)})
			case 7: // a folder that looks like a link
				f.path = "/media/[AniDB Anime=66]/" + path.Base(f.path)
			}
		}
		// A file name cannot hold a backslash in a Windows path, but can
		// in others.
		for _, e := range s.episodes {
			for i := range e.files {
				if !windows && chance(10) {
					e.files[i].path = path.Dir(e.files[i].path) + `/A\B ` + path.Base(e.files[i].path)
				}
			}
		}
	}
	return m
}

func TestListingGivesTheSameIndexForRandomCatalogs(t *testing.T) {
	t.Parallel()
	var compared, used atomic.Int64
	generated(t, 60, func(t *testing.T, seed int64) {
		m := randomModel(rand.New(rand.NewPCG(uint64(seed), 1)))
		for _, profile := range []string{"p", "main"} {
			own, listed, err := m.indexes(t, profile)
			if own == nil {
				t.Fatal("the profile's own reads failed")
			}
			if err != nil || indexDiff(own, listed) != "" {
				t.Fatalf("profile %s %+v: err %v, %s", profile, m.profiles[profile], err, indexDiff(own, listed))
			}
			compared.Add(1)
			if m.pages > 0 {
				used.Add(1)
			}
		}
	})
	if used.Load() < compared.Load()/2 {
		t.Errorf("only %d of %d indexes used the listing", used.Load(), compared.Load())
	}
}

func TestIndexIsReadAsTheProfileWithoutAUsableListing(t *testing.T) {
	status := func(at string, code int) func(string, int) *http.Response {
		return func(p string, _ int) *http.Response {
			if strings.HasSuffix(p, at) {
				return modelStatus(code)
			}
			return nil
		}
	}
	secondPage := func(row string) func(string, int) *http.Response {
		return func(p string, page int) *http.Response {
			if p != "/admin/catalog/items" || page != 2 {
				return nil
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"items":[` + row + `],"page":{"has_more":false}}`))}
		}
	}
	for name, answer := range map[string]func(string, int) *http.Response{
		"older server":          status("/capabilities", http.StatusNotFound),
		"not an administrator":  status("/capabilities", http.StatusForbidden),
		"no profile libraries":  status("/profiles/p/libraries", http.StatusNotFound),
		"listing refused":       status("/admin/catalog/items", http.StatusForbidden),
		"listing keeps failing": status("/admin/catalog/items", http.StatusBadGateway),
		"row out of order":      secondPage(`{"content_id":"a","type":"episode","series_id":"s1001","season_number":1,"episode_number":1,"versions":[]}`),
		"row without a season":  secondPage(`{"content_id":"z","type":"episode","series_id":"s1000","episode_number":1,"versions":[]}`),
		"row without versions":  secondPage(`{"content_id":"z","type":"episode","series_id":"s1000","season_number":1,"episode_number":1}`),
		"file without its path": secondPage(`{"content_id":"z","type":"episode","series_id":"s1000","season_number":1,"episode_number":1,"versions":[{"library_id":"0"}]}`),
		"another type of item":  secondPage(`{"content_id":"z","type":"movie","series_id":"s1000","season_number":1,"episode_number":1,"versions":[]}`),
		"page that is not JSON": secondPage(`<html>`),
		"answer without a page": func(p string, _ int) *http.Response {
			return map[bool]*http.Response{true: modelJSON(object{"items": []object{}})}[p == "/admin/catalog/items"]
		},
		"file paths not allowed": func(p string, _ int) *http.Response {
			return map[bool]*http.Response{true: modelJSON(object{"item_file_paths": false})}[p == "/admin/catalog/capabilities"]
		},
	} {
		m := newSiloModel(12, mostly("vfs"))
		m.answer = answer
		own, listed, err := m.indexes(t, "p")
		if err != nil || indexDiff(own, listed) != "" {
			t.Errorf("%s: err %v, %s", name, err, indexDiff(own, listed))
		}
		// The first page has most of one show. It must be dropped as well.
		if m.seasons != 12 {
			t.Errorf("%s: %d of 12 series were read as the profile", name, m.seasons)
		}
	}
}

func TestIndexKeepsToTheProfilesReads(t *testing.T) {
	t.Run("a library is turned off", func(t *testing.T) {
		m := newSiloModel(12, mostly("ordinary"))
		// Silo still shows this series, and the listing has only the
		// ordinary half of it.
		m.disabled = map[int]bool{1: true}
		show := modelShow(50, "vfs")
		for _, e := range show.episodes[:4] {
			e.files[0].library = 1
		}
		for _, e := range show.episodes[4:] {
			e.files[0].path = "/media/plain.mkv"
		}
		m.series = append(m.series, show)
		own, listed, err := m.indexes(t, "p")
		if err != nil || indexDiff(own, listed) != "" || m.pages != 0 {
			t.Fatalf("err %v, %d pages, %s", err, m.pages, indexDiff(own, listed))
		}
		if !listed.isShow(map[string]string{"tvdb": "1050"}) {
			t.Error("the VFS show is missing")
		}
	})
	t.Run("a large server around a small profile", func(t *testing.T) {
		m := newSiloModel(400, mostly("ordinary"))
		for _, s := range m.series[12:] {
			for _, e := range s.episodes {
				e.files[0].library = 1
			}
		}
		m.profiles["p"] = modelProfile{allowed: map[int]bool{0: true}}
		own, listed, err := m.indexes(t, "p")
		if err != nil || indexDiff(own, listed) != "" {
			t.Fatalf("err %v, %s", err, indexDiff(own, listed))
		}
		if m.pages != 12*shokoListingPagesPerSeries {
			t.Errorf("read %d pages for 12 series", m.pages)
		}
	})
	t.Run("a series on two catalog pages", func(t *testing.T) {
		m := newSiloModel(12, mostly("ordinary"))
		m.answer = func(p string, _ int) *http.Response {
			if p != "/catalog" {
				return nil
			}
			items := []object{}
			for _, s := range append(slices.Clone(m.series), m.series[0]) {
				items = append(items, object{"content_id": s.id, "type": "series", "tvdb_id": s.id[1:]})
			}
			return modelJSON(object{"items": items})
		}
		own, listed, err := m.indexes(t, "p")
		if err != nil || indexDiff(own, listed) != "" || m.pages == 0 {
			t.Fatalf("err %v, %d pages, %s", err, m.pages, indexDiff(own, listed))
		}
	})
	t.Run("a rejected key", func(t *testing.T) {
		m := newSiloModel(12, mostly("vfs"))
		m.answer = func(string, int) *http.Response { return modelStatus(http.StatusUnauthorized) }
		_, listed, err := m.indexes(t, "p")
		var siloErr *silostate.Error
		if listed != nil || !errors.As(err, &siloErr) || siloErr.Kind != silostate.InvalidCredential {
			t.Errorf("index %v err %v", listed, err)
		}
		if m.requests != 1 {
			t.Errorf("%d requests with a rejected key", m.requests)
		}
	})
}

// Shows change while the listing is read: episodes move to other IDs, before
// or after the cursor, so their rows go missing or come twice.
func TestVFSShowsAreFoundWhileTheCatalogChanges(t *testing.T) {
	t.Parallel()
	generated(t, 60, func(t *testing.T, seed int64) {
		rng := rand.New(rand.NewPCG(uint64(seed), 2))
		kind := mostly([]string{"ordinary", "vfs", "renumbered"}[seed%3])
		m := newSiloModel(15, kind)
		want := map[string]bool{}
		for i, s := range m.series {
			want[s.id[1:]] = kind(i) != "ordinary"
		}
		silo := testhttp.Serve(m)
		defer silo.Close()
		client := silostate.NewClient(silostate.Config{BaseURL: silo.URL, APIKey: "key", ProfileID: "p"})
		m.afterPage = func(int) {
			for _, s := range m.series {
				for _, e := range s.episodes {
					if rng.IntN(4) == 0 {
						e.id = fmt.Sprintf("e%04d-%s", rng.IntN(3000), e.id)
					}
				}
			}
		}
		index, err := buildShokoIndex(context.Background(), &listedCatalog{Client: client}, time.Unix(0, 0))
		if err != nil {
			t.Fatal(err)
		}
		for id, vfs := range want {
			if index.isShow(map[string]string{"tvdb": id}) != vfs {
				t.Fatalf("show %s VFS = %v, want %v", id, !vfs, vfs)
			}
		}
	})
}
