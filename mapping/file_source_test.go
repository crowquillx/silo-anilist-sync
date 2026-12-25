package mapping

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func checksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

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
	client := host.client(dir, fileTestStart.Add(restartCheckAge-time.Minute))
	client.LoadSaved()
	if got := movieTarget(t, client); got != 2 {
		t.Fatalf("target = %d", got)
	}
	waitForRefresh(client)
	if host.requests.Load() != 0 {
		t.Fatalf("requests = %d, want none so soon after a check", host.requests.Load())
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
	client.answerWait = 20 * time.Millisecond
	// The host does not answer yet, so each of these would hang if it waited
	// for more than answerWait.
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
	next := host.client(dir, now.Add(20*time.Minute))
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
	client.animeList.parse = func(r io.Reader) (func() int, error) {
		<-bridgeAsked // the saved Anime-Lists is read only after the AniBridge download began
		return parse(r)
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

func TestLoadSavedStartsTheDueCheck(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	client := host.client(dir, fileTestStart.Add(25*time.Hour))
	client.LoadSaved()
	waitForRefresh(client)
	if host.unchanged.Load() != 2 {
		t.Fatalf("checks = %d before any request, want both files checked", host.unchanged.Load())
	}
}

// resolvesNewTitle asks through Checked for a title only bridgeWithTitle has.
func resolvesNewTitle(t *testing.T, client *Client, ctx context.Context) (bool, error) {
	t.Helper()
	held, err := client.Dataset(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !held.Unchecked() {
		t.Fatal("a copy whose check is due counts as checked")
	}
	catalog, err := client.Checked(ctx)
	if err != nil {
		return false, err
	}
	targets, err := catalog.Resolve(ctx, "tmdb", "9", -1, 1)
	if err != nil {
		t.Fatal(err)
	}
	return len(targets) == 1, nil
}

const bridgeWithTitle = `{"$meta":{"schema_version":"3.0.4"},"tmdb_movie:1":{"anilist:2":{"1":"1"}},"tmdb_movie:9":{"anilist:9":{"1":"1"}}}`

func TestCheckedFindsWhatTheSavedCopyLacks(t *testing.T) {
	for _, age := range []time.Duration{2, 6, 8} {
		host := newFileHost(t)
		dir := savedDir(t, host)
		host.set(bridgeWithTitle, nil)
		client := host.client(dir, fileTestStart.Add(age*24*time.Hour))
		client.answerWait = 20 * time.Millisecond
		// The check may be done before the first request, so stop it there.
		release := make(chan struct{})
		host.set(bridgeWithTitle, func(http.ResponseWriter, *http.Request) bool { <-release; return false })
		if age < 7 {
			if catalog, err := client.Dataset(context.Background()); err != nil || !catalog.Unchecked() {
				t.Fatalf("%d days: unchecked = %v, %v", age, catalog.Unchecked(), err)
			}
		}
		close(release)
		catalog, err := client.Checked(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if targets, _ := catalog.Resolve(context.Background(), "tmdb", "9", -1, 1); len(targets) != 1 || catalog.Unchecked() {
			t.Fatalf("%d days: targets = %v, unchecked = %v", age, targets, catalog.Unchecked())
		}
	}
}

// While checks fail, a copy's "no mapping" stays open for the time Silo keeps
// sending a play, also over restarts. Then it is final, and one good check
// starts the count again.
func TestCopyIsFinalAfterRepeatedFailures(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	host.set(bridgeWithTitle, offline)
	start := fileTestStart.Add(25 * time.Hour)
	check := func(at time.Duration) (bool, error) {
		return resolvesNewTitle(t, host.client(dir, start.Add(at)), context.Background())
	}
	var temporary *TemporaryError
	for hour := range time.Duration(4) {
		if _, err := check(hour * time.Hour); !errors.As(err, &temporary) || !strings.Contains(err.Error(), "HTTP 503") {
			t.Fatalf("hour %d: error = %v, want a TemporaryError with the cause", hour, err)
		}
	}
	for hour := time.Duration(4); hour < 7; hour++ {
		if mapped, err := check(hour * time.Hour); mapped || err != nil {
			t.Fatalf("hour %d: mapped = %v, %v; want the held copy as the answer", hour, mapped, err)
		}
	}
	host.set(bridgeWithTitle, nil)
	if mapped, err := check(8 * time.Hour); !mapped || err != nil {
		t.Fatalf("host back: mapped = %v, %v", mapped, err)
	}
	if meta := readMeta(t, filepath.Join(dir, "anibridge.json")); meta.Checks != 0 || !meta.FailingSince.IsZero() {
		t.Fatalf("meta after a good check = %+v", meta)
	}
}

// Failures close together, as a busy process makes them, are not final, and
// neither is the first failure after the server was off for weeks.
func TestCopyIsNotFinalTooSoon(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	host.set(bridgeWithTitle, offline)
	now := fileTestStart.Add(25 * time.Hour)
	client := host.client(dir, now)
	client.now = func() time.Time { return now }
	var temporary *TemporaryError
	for range 6 {
		before := host.requests.Load()
		if _, err := client.Checked(context.Background()); !errors.As(err, &temporary) {
			t.Fatalf("error = %v, want a TemporaryError", err)
		}
		if _, err := client.Checked(context.Background()); !errors.As(err, &temporary) || host.requests.Load() != before+2 {
			t.Fatalf("within the backoff: %v after %d requests", err, host.requests.Load()-before)
		}
		now = client.Status()[0].RetryAt
	}
	if len := now.Sub(fileTestStart.Add(25 * time.Hour)); len > finalFailing {
		t.Fatalf("the test ran over %s", len)
	}
	other := savedDir(t, host)
	if _, err := host.client(other, fileTestStart.Add(30*24*time.Hour)).Checked(context.Background()); !errors.As(err, &temporary) {
		t.Fatalf("first failure after a month: %v", err)
	}
}

// Checks a stopped process never finished count too, so a download that
// always outlasts the process cannot hold back a play for ever.
func TestUnfinishedChecksCountAsFailed(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	hang := make(chan struct{})
	defer close(hang)
	host.set(bridgeWithTitle, func(http.ResponseWriter, *http.Request) bool { <-hang; return true })
	start := fileTestStart.Add(25 * time.Hour)
	for hour := range time.Duration(6) {
		client := host.client(dir, start.Add(hour*time.Hour))
		client.answerWait = time.Millisecond
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err := resolvesNewTitle(t, client, ctx)
		cancel()
		var temporary *TemporaryError
		if open := hour < 4; errors.As(err, &temporary) != open {
			t.Fatalf("hour %d: error = %v, want one = %v", hour, err, open)
		}
	}
}

// A request waits for the host to confirm a held copy, and for the file when
// the host sends another, so it does not use a row that file corrects.
func TestRequestWaitsForAChangedFile(t *testing.T) {
	host := newFileHost(t)
	for name, tc := range map[string]struct {
		body string
		want int
	}{"changed": {bridgeNew, 3}, "unchanged": {bridgeOld, 2}} {
		dir := savedDir(t, host)
		host.set(tc.body, func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/lists" || name == "unchanged" {
				return false
			}
			_, _ = w.Write([]byte(tc.body[:40]))
			w.(http.Flusher).Flush()
			time.Sleep(700 * time.Millisecond) // longer than answerWait below
			_, _ = w.Write([]byte(tc.body[40:]))
			return true
		})
		client := host.client(dir, fileTestStart.Add(time.Hour))
		client.answerWait = 400 * time.Millisecond
		if got := movieTarget(t, client); got != tc.want {
			t.Errorf("%s: target = %d, want %d", name, got, tc.want)
		}
	}
}

// All requests share one wait for a host that does not answer.
func TestSilentHostIsWaitedForOnce(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	hang := make(chan struct{})
	defer close(hang)
	host.set(bridgeOld, func(http.ResponseWriter, *http.Request) bool { <-hang; return true })
	client := host.client(dir, fileTestStart.Add(time.Hour))
	client.answerWait = 300 * time.Millisecond
	started := time.Now()
	movieTarget(t, client)
	if waited := time.Since(started); waited < client.answerWait {
		t.Fatalf("the first request waited only %s", waited)
	}
	client.mu.RLock()
	defer client.mu.RUnlock()
	for _, source := range []*fileSource{&client.aniBridge, &client.animeList} {
		if !source.running || source.awaited {
			t.Fatalf("%s: running = %v, awaited = %v", source.name, source.running, source.awaited)
		}
	}
}

func TestDownloadReplacesTheSavedFileInOneStep(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	half, release := make(chan struct{}), make(chan struct{})
	host.set(bridgeNew, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/lists" {
			return false
		}
		_, _ = w.Write([]byte(bridgeNew[:40]))
		w.(http.Flusher).Flush()
		close(half)
		<-release
		_, _ = w.Write([]byte(bridgeNew[40:]))
		return true
	})
	client := host.client(dir, fileTestStart.Add(25*time.Hour))
	client.LoadSaved()
	<-half
	saved := func() string {
		data, err := os.ReadFile(filepath.Join(dir, "anibridge.json"))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	if got := saved(); got != bridgeOld {
		t.Fatalf("saved file during the download = %s", got)
	}
	close(release)
	waitForRefresh(client)
	if got := saved(); got != bridgeNew {
		t.Fatalf("saved file after the download = %s", got)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(left) != 0 {
		t.Fatalf("temporary files left: %v", left)
	}
}

func TestFailedSaveIsTriedAgain(t *testing.T) {
	host := newFileHost(t)
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.WriteFile(dir, nil, 0o600); err != nil { // a file where the directory belongs
		t.Fatal(err)
	}
	now := fileTestStart
	client := host.client(dir, now)
	client.now = func() time.Time { return now }
	movieTarget(t, client)
	waitForRefresh(client)
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	now = now.Add(25 * time.Hour)
	movieTarget(t, client)
	waitForRefresh(client)
	if host.unchanged.Load() != 0 || host.plain.Load() != 4 {
		t.Fatalf("unchanged = %d, full downloads = %d; want the unsaved files downloaded again", host.unchanged.Load(), host.plain.Load())
	}
	host.set("", offline)
	if got := movieTarget(t, host.client(dir, now)); got != 2 {
		t.Fatalf("target after a restart = %d", got)
	}
}

func TestLeftoverTemporaryFilesAreRemoved(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	old := time.Now().Add(-staleTemporary - time.Minute)
	for name, stays := range map[string]bool{
		"anibridge.json-1.tmp": false, "anibridge.json.meta-2.tmp": false, "anime-list.xml-3.tmp": false,
		"animap-4.json.tmp": true, "other.tmp": true, "anibridge.json-5.txt": true,
		"anibridge.json-new.tmp": true, // still being written, by a process that is being replaced
	} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if name != "anibridge.json-new.tmp" {
			if err := os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
		}
		defer func() {
			if _, err := os.Stat(path); (err == nil) != stays {
				t.Errorf("%s: stat = %v, want kept = %v", name, err, stays)
			}
		}()
	}
	client := host.client(dir, fileTestStart)
	client.LoadSaved()
	waitForRefresh(client)
}

func TestReceiveStopsAtTheSizeLimit(t *testing.T) {
	source := &fileSource{parse: func(r io.Reader) (func() int, error) {
		_, _ = io.ReadFull(r, make([]byte, 10)) // a parser may stop early
		return func() int { return 1 }, nil
	}}
	zeros := readerFunc(func(p []byte) (int, error) { return len(p), nil })
	if _, _, err := source.receive(io.LimitReader(zeros, maxMappingsSize)); err != nil {
		t.Fatalf("a file of the largest size: %v", err)
	}
	if _, _, err := source.receive(zeros); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Fatalf("an endless file: %v", err)
	}
}

// savedAnimap is a client whose state directory holds every dataset. Its
// animap read waits for release.
func savedAnimap(t *testing.T, host *fileHost, dir string) (client *Client, release chan struct{}, reads *atomic.Int32) {
	t.Helper()
	file := animapFixture
	if err := os.WriteFile(filepath.Join(dir, animapFile), []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeAnimapMeta(dir, animapMeta{Tag: "v1", SHA256: checksum([]byte(file))}); err != nil {
		t.Fatal(err)
	}
	client = host.client(dir, fileTestStart)
	client.ConfigureAnimap("https://animap.invalid/animap.json", dir)
	release, reads = make(chan struct{}), new(atomic.Int32)
	client.readAnimap = func(dir string) (*animapIndex, animapMeta, error) {
		reads.Add(1)
		<-release
		return loadAnimap(dir)
	}
	return client, release, reads
}

func hasAnimap(t *testing.T, catalog Catalog, err error) bool {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	targets, ok := catalog.ResolveAnimap("tvdb", "500", 1, 1)
	return ok && len(targets) == 1 && targets[0].AniListID == 1000
}

// The first request of a process starts the read of animap's saved copy and
// waits for it, though WarmAnimap never ran and the other files are ready.
func TestFirstRequestWaitsForSavedAnimap(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	synctest.Test(t, func(t *testing.T) {
		client, release, reads := savedAnimap(t, host, dir)
		answered := make(chan bool, 2)
		for _, ask := range []func(context.Context) (Catalog, error){client.Dataset, client.Checked} {
			go func() {
				catalog, err := ask(context.Background())
				answered <- hasAnimap(t, catalog, err)
			}()
		}
		synctest.Wait()
		if len(answered) != 0 {
			t.Fatal("a request was answered before animap's saved copy was read")
		}
		if client.aniBridge.running || !client.aniBridge.held() || !client.animeList.held() {
			t.Fatal("the other files should be ready")
		}
		// A request about to run out of time does not wait for it.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if catalog, err := client.Dataset(ctx); hasAnimap(t, catalog, err) {
			t.Fatal("animap cannot be loaded yet")
		}
		close(release)
		if !<-answered || !<-answered {
			t.Fatal("answered without animap")
		}
		if reads.Load() != 1 {
			t.Fatalf("reads = %d", reads.Load())
		}
	})
}

func TestRequestsDoNotWaitForAnAnimapDownload(t *testing.T) {
	host := newFileHost(t)
	for name, prepare := range map[string]func(client *Client, dir string){
		"off":     func(client *Client, dir string) { client.ConfigureAnimap("", dir) },
		"no copy": func(_ *Client, dir string) { os.Remove(filepath.Join(dir, animapMetaFile)) },
		"damaged": func(_ *Client, dir string) {
			_ = os.WriteFile(filepath.Join(dir, animapFile), []byte(animapFixture[:500]), 0o600)
		},
	} {
		client, release, reads := savedAnimap(t, host, savedDir(t, host))
		prepare(client, client.stateDir)
		if name != "off" {
			close(release) // otherwise a read would hang
		}
		catalog, err := client.Dataset(context.Background())
		if hasAnimap(t, catalog, err) {
			t.Fatalf("%s: animap should not be loaded", name)
		}
		if name == "off" && reads.Load() != 0 {
			t.Fatal("animap was read though it is off")
		}
	}
}

// Changing the URL drops a read that is under way and starts another.
func TestReconfiguredAnimapIsReadAgain(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	synctest.Test(t, func(t *testing.T) {
		client, release, reads := savedAnimap(t, host, dir)
		answered := make(chan bool)
		go func() {
			catalog, err := client.Dataset(context.Background())
			answered <- hasAnimap(t, catalog, err)
		}()
		synctest.Wait()
		client.ConfigureAnimap("https://mirror.invalid/animap.json", dir)
		synctest.Wait()
		if reads.Load() != 2 {
			t.Fatalf("reads = %d, want one per URL", reads.Load())
		}
		close(release)
		if !<-answered {
			t.Fatal("answered without animap")
		}
		client.ConfigureAnimap("", dir)
		if catalog, err := client.Dataset(context.Background()); hasAnimap(t, catalog, err) {
			t.Fatal("animap answers though it was turned off")
		}
	})
}
