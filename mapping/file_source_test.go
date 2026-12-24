package mapping

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	bridgeOld = `{"$meta":{"schema_version":"3.0.3"},"tmdb_movie:1":{"anilist:2":{"1":"1"}}}`
	bridgeNew = `{"$meta":{"schema_version":"3.0.4"},"tmdb_movie:1":{"anilist:3":{"1":"1"}}}`
)

// waitForRefresh waits until no download or read of a saved copy is running.
func waitForRefresh(c *Client) {
	for {
		c.mu.RLock()
		running, ended := c.aniBridge.running || c.animeList.running, c.stepEnded
		c.mu.RUnlock()
		if !running {
			return
		}
		<-ended
	}
}

// fileHost serves both files with ETags, as their real hosts do.
type fileHost struct {
	*httptest.Server
	mu                         sync.Mutex
	bridge                     string
	before                     func(w http.ResponseWriter, r *http.Request) bool // true when it answered
	requests, unchanged, plain atomic.Int32
}

func newFileHost(t *testing.T) *fileHost {
	h := &fileHost{bridge: bridgeOld}
	h.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.requests.Add(1)
		h.mu.Lock()
		body, before := h.bridge, h.before
		h.mu.Unlock()
		if r.URL.Path == "/lists" {
			body = `<anime-list><anime anidbid="23" tvdbid="76885" defaulttvdbseason="1"/></anime-list>`
		}
		if before != nil && before(w, r) {
			return
		}
		etag := `"` + checksum([]byte(body)) + `"`
		w.Header().Set("ETag", etag)
		switch r.Header.Get("If-None-Match") {
		case etag:
			h.unchanged.Add(1)
			w.WriteHeader(http.StatusNotModified)
			return
		case "":
			h.plain.Add(1)
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(h.Close)
	return h
}

func (h *fileHost) set(bridge string, before func(http.ResponseWriter, *http.Request) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.bridge, h.before = bridge, before
}

func offline(w http.ResponseWriter, _ *http.Request) bool {
	http.Error(w, "offline", http.StatusServiceUnavailable)
	return true
}

func (h *fileHost) client(dir string, now time.Time) *Client {
	client := NewClient(h.Server.Client())
	client.url, client.animeListsURL = h.URL+"/bridge", h.URL+"/lists"
	client.now = func() time.Time { return now }
	client.ConfigureAnimap("", dir)
	return client
}

// movieTarget is the AniList ID the catalog maps the fixture's movie to.
func movieTarget(t *testing.T, client *Client) int {
	t.Helper()
	catalog, err := client.Dataset(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.ReverseUnavailable(); err != nil {
		t.Fatal(err)
	}
	if catalog.AnimeLists == nil {
		t.Fatal("Anime-Lists is not loaded")
	}
	targets, err := catalog.Resolve(context.Background(), "tmdb", "1", -1, 1)
	if err != nil || len(targets) != 1 {
		t.Fatalf("targets = %v, %v", targets, err)
	}
	return targets[0].AniListID
}

var fileTestStart = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

// savedDir is a state directory holding both files as of fileTestStart.
func savedDir(t *testing.T, host *fileHost) string {
	t.Helper()
	dir := t.TempDir()
	client := host.client(dir, fileTestStart)
	movieTarget(t, client)
	waitForRefresh(client)
	host.requests.Store(0)
	host.plain.Store(0)
	return dir
}

func TestRestartUsesSavedCopyWithoutRequests(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	client := host.client(dir, fileTestStart.Add(23*time.Hour))
	client.LoadSaved()
	if got := movieTarget(t, client); got != 2 {
		t.Fatalf("target = %d", got)
	}
	waitForRefresh(client)
	if host.requests.Load() != 0 {
		t.Fatalf("requests = %d, want none within a day", host.requests.Load())
	}
	for _, status := range client.Status() {
		if status.Entries != 1 || !status.LoadedAt.Equal(fileTestStart) || !status.CheckedAt.Equal(fileTestStart) || status.LastError != "" {
			t.Fatalf("status = %+v", status)
		}
	}
	if leftovers, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(leftovers) != 0 {
		t.Fatalf("temporary files left: %v", leftovers)
	}
}

func TestDueCheckRunsBesideTheSavedCopy(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	release := make(chan struct{})
	host.set(bridgeOld, func(http.ResponseWriter, *http.Request) bool { <-release; return false })

	now := fileTestStart.Add(25 * time.Hour)
	client := host.client(dir, now)
	// The host does not answer yet, so each of these would hang if it waited.
	for range 5 {
		if got := movieTarget(t, client); got != 2 {
			t.Fatalf("target = %d", got)
		}
		client.Status()
	}
	close(release)
	waitForRefresh(client)
	if host.requests.Load() != 2 || host.unchanged.Load() != 2 {
		t.Fatalf("requests = %d, unchanged = %d; want one conditional check per file", host.requests.Load(), host.unchanged.Load())
	}
	for _, status := range client.Status() {
		if !status.LoadedAt.Equal(fileTestStart) || !status.CheckedAt.Equal(now) || status.Entries != 1 {
			t.Fatalf("status after an unchanged check = %+v", status)
		}
	}

	// The check is saved too, so the next start asks nothing.
	next := host.client(dir, now.Add(time.Hour))
	movieTarget(t, next)
	waitForRefresh(next)
	if host.requests.Load() != 2 {
		t.Fatalf("requests = %d after another restart", host.requests.Load())
	}
}

func TestChangedFileReplacesTheSavedCopy(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	host.set(bridgeNew, nil)
	now := fileTestStart.Add(25 * time.Hour)
	client := host.client(dir, now)
	movieTarget(t, client)
	waitForRefresh(client)
	if got := movieTarget(t, client); got != 3 {
		t.Fatalf("target after the refresh = %d", got)
	}
	host.set("", offline)
	if got := movieTarget(t, host.client(dir, now)); got != 3 {
		t.Fatalf("target after a restart = %d", got)
	}
}

func TestVeryOldSavedCopyWaitsForTheCheck(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	now := fileTestStart.Add(maxUnchecked + time.Hour)

	host.set("", offline)
	client := host.client(dir, now)
	if got := movieTarget(t, client); got != 2 {
		t.Fatalf("target with the host down = %d", got)
	}
	if status := client.Status()[0]; status.LastError == "" || status.Entries != 1 {
		t.Fatalf("the check was not waited for: %+v", status)
	}

	host.set(bridgeNew, nil)
	if got := movieTarget(t, host.client(dir, now)); got != 3 {
		t.Fatalf("target = %d, want the new file's", got)
	}
}

func TestUnusableSavedCopyIsDownloadedAgain(t *testing.T) {
	write := func(t *testing.T, path, data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, damage := range map[string]func(t *testing.T, file string){
		"truncated":        func(t *testing.T, file string) { write(t, file, bridgeOld[:20]) },
		"changed":          func(t *testing.T, file string) { write(t, file, bridgeNew) },
		"file missing":     func(t *testing.T, file string) { os.Remove(file) },
		"meta missing":     func(t *testing.T, file string) { os.Remove(file + ".meta") },
		"meta unreadable":  func(t *testing.T, file string) { write(t, file+".meta", `{"url":`) },
		"empty after loss": func(t *testing.T, file string) { write(t, file, ""); write(t, file+".meta", "") },
		"another schema": func(t *testing.T, file string) {
			const data = `{"$meta":{"schema_version":"4.0.0"}}`
			meta := readMeta(t, file)
			meta.SHA256 = checksum([]byte(data))
			write(t, file, data)
			writeMeta(t, file, meta)
		},
		"another URL": func(t *testing.T, file string) {
			meta := readMeta(t, file)
			meta.URL += "/other"
			writeMeta(t, file, meta)
		},
	} {
		t.Run(name, func(t *testing.T) {
			host := newFileHost(t)
			dir := savedDir(t, host)
			damage(t, filepath.Join(dir, "anibridge.json"))
			client := host.client(dir, fileTestStart)
			if got := movieTarget(t, client); got != 2 {
				t.Fatalf("target = %d", got)
			}
			if host.requests.Load() != 1 || host.plain.Load() != 1 {
				t.Fatalf("requests = %d, plain = %d; want one full download", host.requests.Load(), host.plain.Load())
			}
			// The download repaired the saved copy.
			movieTarget(t, host.client(dir, fileTestStart))
			if host.requests.Load() != 1 {
				t.Fatalf("requests = %d after a restart", host.requests.Load())
			}
		})
	}
}

func readMeta(t *testing.T, file string) fileMeta {
	t.Helper()
	data, err := os.ReadFile(file + ".meta")
	if err != nil {
		t.Fatal(err)
	}
	var meta fileMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		t.Fatal(err)
	}
	return meta
}

func writeMeta(t *testing.T, file string, meta fileMeta) {
	t.Helper()
	if err := saveMeta(filepath.Dir(file), filepath.Base(file), meta); err != nil {
		t.Fatal(err)
	}
}

func TestSavedCheckFromTheFutureIsNotTrusted(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	client := host.client(dir, fileTestStart.Add(-30*24*time.Hour))
	movieTarget(t, client)
	waitForRefresh(client)
	if host.unchanged.Load() != 2 {
		t.Fatalf("checks = %d, want both files checked", host.unchanged.Load())
	}
}

func TestDatasetWorksWithoutAWritableDirectory(t *testing.T) {
	host := newFileHost(t)
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"", filepath.Join(file, "state")} {
		client := host.client(dir, fileTestStart)
		if got := movieTarget(t, client); got != 2 {
			t.Fatalf("dir %q: target = %d", dir, got)
		}
		if status := client.Status()[0]; status.LastError != "" {
			t.Fatalf("dir %q: status = %+v", dir, status)
		}
	}
}

func TestCancelledCallerDoesNotFailTheSharedDownload(t *testing.T) {
	host := newFileHost(t)
	release, started := make(chan struct{}), make(chan struct{}, 2)
	host.set(bridgeOld, func(http.ResponseWriter, *http.Request) bool {
		started <- struct{}{}
		<-release
		return false
	})
	client := host.client("", fileTestStart)
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() {
		_, err := client.Dataset(ctx)
		first <- err
	}()
	<-started
	cancel()
	var temporary *TemporaryError
	if err := <-first; !errors.As(err, &temporary) {
		t.Fatalf("cancelled caller got %v, want a TemporaryError", err)
	}
	var group sync.WaitGroup
	for range 5 {
		group.Go(func() {
			if catalog, err := client.Dataset(context.Background()); err != nil || catalog.AniBridge == nil {
				t.Errorf("waiting caller: %v", err)
			}
		})
	}
	close(release)
	group.Wait()
	if host.requests.Load() != 2 {
		t.Fatalf("requests = %d, want one per file", host.requests.Load())
	}
}

// A request waiting for one file still starts the other's check, so a silent
// host costs one timeout, not two.
func TestFilesDownloadBesideEachOther(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	if err := os.Remove(filepath.Join(dir, "anibridge.json")); err != nil {
		t.Fatal(err)
	}
	bridgeAsked, listsAsked := make(chan struct{}), make(chan struct{})
	host.set(bridgeOld, func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/lists" {
			close(listsAsked)
			return false
		}
		close(bridgeAsked)
		select {
		case <-listsAsked:
		case <-r.Context().Done():
		}
		return false
	})
	client := host.client(dir, fileTestStart.Add(25*time.Hour))
	parse := client.animeList.parse
	client.animeList.parse = func(data []byte) (func() int, error) {
		<-bridgeAsked // the saved Anime-Lists is read only after the AniBridge download began
		return parse(data)
	}
	client.stallTimeout = time.Second
	movieTarget(t, client)
}

func TestCallerStopsWaitingBeforeItsDeadline(t *testing.T) {
	host := newFileHost(t)
	release := make(chan struct{})
	defer close(release)
	host.set(bridgeOld, func(http.ResponseWriter, *http.Request) bool { <-release; return false })
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := host.client("", fileTestStart).Dataset(ctx)
	var temporary *TemporaryError
	if !errors.As(err, &temporary) {
		t.Fatalf("error = %v, want a TemporaryError", err)
	}
}

func TestDroppedDownloadKeepsTheSavedCopy(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	host.set(bridgeNew, func(w http.ResponseWriter, _ *http.Request) bool {
		w.Header().Set("Content-Length", "100000")
		_, _ = w.Write([]byte(bridgeNew[:30]))
		return true // net/http cuts the connection short
	})
	now := fileTestStart.Add(25 * time.Hour)
	for range 2 {
		client := host.client(dir, now)
		movieTarget(t, client)
		waitForRefresh(client)
		if got := movieTarget(t, client); got != 2 {
			t.Fatalf("target = %d", got)
		}
		if status := client.Status()[0]; !strings.Contains(status.LastError, "EOF") || !status.RetryAt.Equal(now.Add(retryBackoffBase)) || !status.CheckedAt.Equal(fileTestStart) {
			t.Fatalf("status = %+v", status)
		}
	}
}

func TestDownloadFailsOnlyWhenItStalls(t *testing.T) {
	const stall = 80 * time.Millisecond
	host := newFileHost(t)
	host.set(bridgeOld, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/lists" {
			<-r.Context().Done() // the host takes the request and never answers
			return true
		}
		for i := range len(bridgeOld) {
			if i%10 == 0 {
				w.(http.Flusher).Flush()
				time.Sleep(stall / 8)
			}
			_, _ = w.Write([]byte{bridgeOld[i]})
		}
		return true
	})
	client := host.client("", fileTestStart)
	client.stallTimeout = stall
	catalog, err := client.Dataset(context.Background())
	if err != nil || catalog.AniBridge == nil {
		t.Fatalf("slow but steady download failed: %v", err)
	}
	if status := client.Status()[1]; !strings.Contains(status.LastError, "sent nothing for") {
		t.Fatalf("stalled download: %+v", status)
	}
}
