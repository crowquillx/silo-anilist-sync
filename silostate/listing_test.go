package silostate

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestListedFileNames(t *testing.T) {
	for path, want := range map[string]string{
		"/media/Show/Show - S01E01.mkv":   "Show - S01E01.mkv",
		`D:\Media\Show\Show - S01E01.mkv`: "Show - S01E01.mkv",
		`\\nas\media\Show - S01E01.mkv`:   "Show - S01E01.mkv",
		`D:\Media/Show/Show - S01E01.mkv`: "Show - S01E01.mkv",
		`/media/Show/A\B - S01E01.mkv`:    `A\B - S01E01.mkv`,
		"Show - S01E01.mkv":               "Show - S01E01.mkv",
		"/media/Show/":                    "",
	} {
		if got := (ListedFile{Path: path}).Name(); got != want {
			t.Errorf("name of %s = %q, want %q", path, got, want)
		}
	}
}

// listingServer answers as Silo does for an administrator whose profile "p"
// browses library 1 of 2. A page under an endpoint's path replaces its answer.
func listingServer(t *testing.T, pages map[string]string) *Client {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		profile := "main"
		answers := map[string]string{
			"/api/v2/admin/catalog/capabilities":         `{"item_file_paths":true}`,
			"/api/v2/account/me":                         `{"id":"7"}`,
			"/api/v2/libraries":                          `{"items":[{"id":"1","enabled":true},{"id":"2","enabled":true}]}`,
			"/api/v2/admin/users/7/profiles/p/libraries": `{"items":[{"id":"1"}]}`,
			"/api/v2/admin/catalog/items":                pages[r.URL.Query().Get("cursor")],
			"/api/v2/profiles":                           `{"items":[{"id":"main","is_primary":true},{"id":"p"}]}`,
		}
		if answer, ok := pages[r.URL.Path]; ok {
			answers[r.URL.Path] = answer
		}
		if r.URL.Path == "/api/v2/profiles" {
			profile = "p"
		}
		if r.Header.Get("X-Profile-Id") != profile || r.Header.Get("Authorization") != "Bearer api-secret" {
			t.Errorf("%s asked as profile %q", r.URL.Path, r.Header.Get("X-Profile-Id"))
		}
		if q := r.URL.Query(); r.URL.Path == "/api/v2/admin/catalog/items" &&
			(q.Get("type") != "episode" || q.Get("limit") != "200" || q.Get("include_file_paths") != "true") {
			t.Errorf("listing asked with %q", r.URL.RawQuery)
		}
		if answers[r.URL.Path] == "" {
			w.WriteHeader(http.StatusNotFound)
		}
		_, _ = w.Write([]byte(answers[r.URL.Path]))
	}))
	t.Cleanup(upstream.Close)
	return NewClient(Config{upstream.URL, "api-secret", "p"})
}

func TestEpisodeListing(t *testing.T) {
	row := func(id, versions string) string {
		return `{"content_id":"` + id + `","type":"episode","series_id":"s","season_number":1,"episode_number":2,"tvdb_id":"5","versions":[` + versions + `]}`
	}
	client := listingServer(t, map[string]string{
		"":  `{"items":[` + row("a", `{"library_id":"1","resolution":"1080p","file_path":"/m/a.mkv"},{"library_id":"1","resolution":"2160p","file_path":"/m/a4k.mkv"},{"library_id":"2","file_path":"/m/a2.mkv"}`) + `],"page":{"has_more":true,"next_cursor":"n"}}`,
		"n": `{"items":[` + row("b", "") + `],"page":{"has_more":false}}`,
	})
	listing, err := client.EpisodeListing(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var got []ListedEpisode
	add := func(e ListedEpisode) { got = append(got, e) }
	if err := listing.Each(context.Background(), 2, add); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].SeriesID != "s" || got[0].ContentID != "a" || got[0].SeasonNumber != 1 ||
		got[0].EpisodeNumber != 2 || got[0].TvdbID != "5" || len(got[0].Files) != 3 || len(got[1].Files) != 0 {
		t.Fatalf("episodes %+v", got)
	}
	for i, want := range []bool{true, false, false} {
		if file := got[0].Files[i]; listing.Playable(file) != want {
			t.Errorf("playable(%+v) = %v", file, !want)
		}
	}
	var siloErr *Error
	if err := listing.Each(context.Background(), 1, add); !errors.As(err, &siloErr) || !strings.Contains(err.Error(), "too long") {
		t.Errorf("one page allowed: %v", err)
	}
}

func TestEpisodeListingSaysALibraryIsOff(t *testing.T) {
	client := listingServer(t, map[string]string{
		"/api/v2/libraries": `{"items":[{"id":"1","enabled":true},{"id":"2","enabled":false}]}`,
	})
	if _, err := client.EpisodeListing(context.Background()); err == nil || !strings.Contains(err.Error(), "turned off") {
		t.Errorf("a library that is turned off: %v", err)
	}
}
