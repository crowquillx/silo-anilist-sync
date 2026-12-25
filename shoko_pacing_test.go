package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/crowquillx/silo-anilist-sync/silostate"
)

func init() { siloReadBackoff = time.Millisecond }

// limitedCatalog serves a catalog of VFS shows, one season of two episodes
// each, under Silo's default limit for a standard API key: 20 requests a
// second with a burst of 20. It runs in a synctest bubble.
type limitedCatalog struct {
	shows int
	// fail replaces the answer to the nth request, from 1, when it returns
	// one.
	fail func(n int) *http.Response

	mu       sync.Mutex
	requests int
	refused  int
	tokens   float64
	last     time.Time
}

func siloResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"X-Ratelimit-Limit": {"20"}}, Body: io.NopCloser(strings.NewReader(body))}
}

func (c *limitedCatalog) RoundTrip(r *http.Request) (*http.Response, error) {
	time.Sleep(2 * time.Millisecond)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests++
	now := time.Now()
	if c.last.IsZero() {
		c.tokens = 20
	}
	c.tokens = min(20, c.tokens+now.Sub(c.last).Seconds()*20)
	c.last = now
	if c.tokens < 1 {
		c.refused++
		response := siloResponse(http.StatusTooManyRequests, "")
		response.Header.Set("Retry-After", "1")
		return response, nil
	}
	c.tokens--
	if c.fail != nil {
		if response := c.fail(c.requests); response != nil {
			return response, nil
		}
	}
	path := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v2/catalog"), "/")
	switch {
	case len(path) == 1:
		items := make([]string, c.shows)
		for i := range items {
			items[i] = fmt.Sprintf(`{"content_id":"show%d","type":"series","tvdb_id":"%d"}`, i, i+1)
		}
		return siloResponse(http.StatusOK, `{"items":[`+strings.Join(items, ",")+`]}`), nil
	case path[len(path)-1] == "seasons":
		return siloResponse(http.StatusOK, `{"items":[{"season_number":1}]}`), nil
	case path[len(path)-1] == "episodes":
		return siloResponse(http.StatusOK, fmt.Sprintf(`{"items":[{"content_id":"%[1]s-1","season_number":1,"episode_number":1},{"content_id":"%[1]s-2","season_number":1,"episode_number":2}]}`, path[2])), nil
	default: // /items/show<i>-<episode>/versions
		show, episode, _ := strings.Cut(strings.TrimPrefix(path[2], "show"), "-")
		number, _ := strconv.Atoi(show)
		return siloResponse(http.StatusOK, `{"items":[{"file_name":"`+link(strconv.Itoa(number+1), "S01E0"+episode)+`"}]}`), nil
	}
}

// serve sends every Silo request of the test to c.
func (c *limitedCatalog) serve(t *testing.T) {
	old := http.DefaultTransport
	http.DefaultTransport = c
	t.Cleanup(func() { http.DefaultTransport = old })
}

// syncUntilIndexed imports once an hour, as Silo does, and returns the sync
// that got the index.
func syncUntilIndexed(srv *server, profile string) (*shokoIndex, int, error) {
	auth := verifiedContext("http://silo")
	auth.Credentials.SecretAttributes["silo.profile_id"] = profile
	var err error
	for sync := 1; sync <= 3; sync++ {
		var index *shokoIndex
		if index, err = srv.importShokoIndex(context.Background(), auth); index != nil {
			return index, sync, nil
		}
		time.Sleep(time.Hour)
	}
	return nil, 0, err
}

func TestShokoIndexIsReadUnderSilosDefaultLimit(t *testing.T) {
	// The series listing, one question that finds no administrator listing
	// here, and four reads for each show.
	const shows, requests = 300, 2 + 4*300
	cut := func() *http.Response {
		response := siloResponse(http.StatusOK, "")
		response.Body = io.NopCloser(io.MultiReader(strings.NewReader(`{"items":[`), cutBody{}))
		return response
	}
	for _, tc := range []struct {
		name     string
		fail     func(n int) *http.Response
		requests int
	}{
		{"no failure", nil, requests},
		{"502 and a cut connection near the end", func(n int) *http.Response {
			switch n {
			case requests - 10:
				return siloResponse(http.StatusBadGateway, "")
			case requests - 5:
				return cut()
			}
			return nil
		}, requests + 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				silo := &limitedCatalog{shows: shows, fail: tc.fail}
				silo.serve(t)
				index, sync, err := syncUntilIndexed(&server{}, "a")
				if err != nil || sync != 2 || silo.requests != tc.requests || silo.refused != 0 {
					t.Fatalf("err=%v sync=%d requests=%d refused=%d", err, sync, silo.requests, silo.refused)
				}
				if len(index.shows["tvdb"]) != shows || len(index.episodes) != 2*shows {
					t.Fatalf("shows=%d episodes=%d", len(index.shows["tvdb"]), len(index.episodes))
				}
			})
		})
	}
}

type cutBody struct{}

func (cutBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestShokoIndexesOfOneAccountShareTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		silo := &limitedCatalog{shows: 300}
		silo.serve(t)
		srv := &server{}
		var wg sync.WaitGroup
		for _, profile := range []string{"a", "b", "c"} {
			wg.Go(func() {
				if _, sync, err := syncUntilIndexed(srv, profile); err != nil || sync != 2 {
					t.Errorf("profile %s: sync=%d err=%v", profile, sync, err)
				}
			})
		}
		wg.Wait()
		if silo.refused != 0 {
			t.Fatalf("refused %d requests", silo.refused)
		}
	})
}

func TestShokoIndexIsNotUsedWhenAReadKeepsFailing(t *testing.T) {
	for _, tc := range []struct {
		status, requests int
		kind             silostate.Kind
	}{
		{http.StatusInternalServerError, 5, silostate.Temporary},
		{http.StatusForbidden, 1, silostate.PermissionDenied},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				failed := 0
				silo := &limitedCatalog{shows: 1}
				// The last file read of the only show.
				silo.fail = func(n int) *http.Response {
					if n < 5 {
						return nil
					}
					failed++
					return siloResponse(tc.status, "")
				}
				silo.serve(t)
				index, err := (&server{}).importShokoIndex(context.Background(), verifiedContext("http://silo"))
				var siloErr *silostate.Error
				if index != nil || !errors.As(err, &siloErr) || siloErr.Kind != tc.kind || failed != tc.requests {
					t.Fatalf("index=%v err=%v failed=%d", index, err, failed)
				}
			})
		})
	}
}
