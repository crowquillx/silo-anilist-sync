package mapping

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/crowquillx/silo-anilist-sync/internal/testhttp"
)

// shippedMinRows are the limits outside tests, whose files hold a few rows.
var shippedMinRows = MinRows

func TestMain(m *testing.M) {
	MinRows.AniBridge, MinRows.AnimeLists = 0, 0
	os.Exit(m.Run())
}

func TestAlmostEmptyFilesDoNotReplaceGoodOnes(t *testing.T) {
	aniBridge := func(kept int) string {
		var out strings.Builder
		out.WriteString(`{"$meta":{"schema_version":"3.0.3"}`)
		for id := 1; id <= kept; id++ {
			fmt.Fprintf(&out, `,"tmdb_movie:%d":{"anilist:%d":{}}`, id, id)
		}
		// These descriptors count for the status page only.
		for id := range 2 * shippedMinRows.AniBridge {
			fmt.Fprintf(&out, `,"mal:%d":{"anilist:1":{}},"tvdb_movie:%d":{"mal:1":{}}`, id, id)
		}
		return out.String() + "}"
	}
	animeLists := func(rows int) string {
		var out strings.Builder
		for id := 1; id <= rows; id++ {
			fmt.Fprintf(&out, `<anime anidbid="%d" tvdbid="%d" defaulttvdbseason="1"/>`, id, id)
		}
		return "<anime-list>" + out.String() + "</anime-list>"
	}
	MinRows = shippedMinRows
	defer func() { MinRows.AniBridge, MinRows.AnimeLists = 0, 0 }()
	few := [2]string{aniBridge(MinRows.AniBridge - 1), animeLists(MinRows.AnimeLists - 1)}
	enough := [2]string{aniBridge(MinRows.AniBridge), animeLists(MinRows.AnimeLists)}
	served := few
	server := testhttp.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/anime-list.xml" {
			_, _ = w.Write([]byte(served[1]))
			return
		}
		_, _ = w.Write([]byte(served[0]))
	}))
	defer server.Close()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	client := NewClient(server.Client())
	client.url, client.animeListsURL = server.URL, server.URL+"/anime-list.xml"
	client.now = func() time.Time { return now }
	wantErrors := func() {
		t.Helper()
		for i, want := range []string{"AniBridge maps only 9999 descriptors to AniList, fewer than 10000", "Anime-Lists maps only 4999 descriptors, fewer than 5000"} {
			if status := client.Status()[i]; status.LastError != want || !status.RetryAt.Equal(now.Add(retryBackoffBase)) {
				t.Fatalf("status = %+v, want error %q", status, want)
			}
		}
	}

	if _, err := client.Dataset(context.Background()); err == nil {
		t.Fatal("almost empty files were used")
	}
	wantErrors()

	served, now = enough, now.Add(time.Hour)
	if _, err := client.Dataset(context.Background()); err != nil {
		t.Fatal(err)
	}
	served, now = few, now.Add(25*time.Hour)
	catalog, err := client.Dataset(context.Background())
	if err != nil || len(catalog.AnimeLists) != MinRows.AnimeLists {
		t.Fatalf("%d Anime-Lists rows, %v; want the held copy", len(catalog.AnimeLists), err)
	}
	if targets, err := catalog.Resolve(context.Background(), "tmdb", "10000", -1, 1); err != nil || len(targets) != 1 {
		t.Fatalf("targets = %v, %v; want the held copy", targets, err)
	}
	wantErrors()
}

// A file with a bad value that a repeat of its key replaces is refused too,
// which costs no more than a failed download.
func TestRepeatedKeyWithABadValueKeepsTheHeldCopy(t *testing.T) {
	body := `{"$meta":{"schema_version":"3.0.3"},"tmdb_movie:1":{"anilist:2":{}}}`
	server := testhttp.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/anime-list.xml" {
			_, _ = w.Write([]byte(`<anime-list/>`))
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	client := NewClient(server.Client())
	client.url, client.animeListsURL = server.URL, server.URL+"/anime-list.xml"
	client.now = func() time.Time { return now }
	if _, err := client.Dataset(context.Background()); err != nil {
		t.Fatal(err)
	}
	body, now = `{"$meta":{"schema_version":"3.0.3"},"mal:1":[],"mal:1":{},"tmdb_movie:1":{"anilist:3":{}}}`, now.Add(25*time.Hour)
	catalog, err := client.Dataset(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	targets, err := catalog.Resolve(context.Background(), "tmdb", "1", -1, 1)
	if err != nil || len(targets) != 1 || targets[0].AniListID != 2 {
		t.Fatalf("targets = %v, %v; want the held copy", targets, err)
	}
	if status := client.Status()[0]; !strings.Contains(status.LastError, `descriptor "mal:1"`) || !status.RetryAt.Equal(now.Add(retryBackoffBase)) {
		t.Fatalf("status = %+v", status)
	}
}
