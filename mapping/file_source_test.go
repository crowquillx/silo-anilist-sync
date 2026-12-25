package mapping

import (
	"bytes"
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
	client.answerWait = time.Minute // so a busy machine changes nothing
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
	client := host.client(dir, fileTestStart.Add(confirmedFor-time.Second))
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
	next := host.client(dir, now.Add(confirmedFor/2))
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
	if err := saveMeta(filepath.Dir(file), filepath.Base(file)+".meta", meta); err != nil {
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

// slowHost serves AniBridge in simulated time: it answers after a delay and
// then sends the body in ten parts, each after a pause. A nil body never
// comes. Anime-Lists is answered at once.
type slowHost struct {
	body        []byte
	wait, pause time.Duration
	requests    int
}

func (h *slowHost) RoundTrip(req *http.Request) (*http.Response, error) {
	response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": {"lists"}}, Body: io.NopCloser(strings.NewReader(`<anime-list/>`)), Request: req}
	if req.URL.String() == DefaultURL {
		h.requests++
		if err := pauseFor(req.Context(), h.wait); err != nil {
			return nil, err
		}
		etag := checksum(h.body)
		response.Header.Set("Etag", etag)
		if req.Header.Get("If-None-Match") == etag {
			response.StatusCode, response.Body = http.StatusNotModified, http.NoBody
			return response, nil
		}
		left, part := h.body, len(h.body)/10+1
		response.Body = io.NopCloser(readerFunc(func(p []byte) (int, error) {
			if len(left) == 0 {
				return 0, io.EOF
			}
			if err := pauseFor(req.Context(), h.pause); err != nil {
				return 0, err
			}
			n := copy(p, left[:min(part, len(left))])
			left = left[n:]
			return n, nil
		}))
	}
	return response, nil
}

func pauseFor(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// slowClient holds bridgeOld, last checked age ago, in a synctest bubble.
func slowClient(t *testing.T, age time.Duration) (*Client, *slowHost) {
	t.Helper()
	host := &slowHost{body: []byte(bridgeOld)}
	client := NewClient(&http.Client{Transport: host})
	movieTarget(t, client)
	waitForRefresh(client)
	time.Sleep(age)
	host.requests = 0
	return client, host
}

func TestDownloadFailsOnlyWhenItStalls(t *testing.T) {
	for _, tc := range []struct {
		pause time.Duration
		fails bool
	}{{stallTimeout - time.Second, false}, {stallTimeout + time.Second, true}} {
		synctest.Test(t, func(t *testing.T) {
			host := &slowHost{body: []byte(bridgeOld), pause: tc.pause}
			client := NewClient(&http.Client{Transport: host})
			catalog, err := client.Dataset(context.Background())
			if err != nil || (catalog.AniBridge == nil) != tc.fails {
				t.Fatalf("a part every %s: AniBridge loaded = %v, %v", tc.pause, catalog.AniBridge != nil, err)
			}
			if got := client.Status()[0].LastError; strings.Contains(got, "sent nothing for 30s") != tc.fails {
				t.Fatalf("a part every %s: error = %q", tc.pause, got)
			}
		})
	}
}

func TestCallerStopsWaitingBeforeItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewClient(&http.Client{Transport: &slowHost{body: []byte(bridgeOld), wait: 20 * time.Second}})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		catalog, err := client.Dataset(ctx)
		var temporary *TemporaryError
		if err != nil || !errors.As(catalog.ReverseUnavailable(), &temporary) || ctx.Err() != nil {
			t.Fatalf("catalog without AniBridge: %v, %v, %v", catalog.ReverseUnavailable(), err, ctx.Err())
		}
		waitForRefresh(client)
	})
}

// A request waits up to answerWait for the host to confirm the held copy, and
// for the whole file when the host sends another, so that it does not use a
// row which that file corrects.
func TestRequestWaitsForTheAnswerThenForAChangedFile(t *testing.T) {
	for name, tc := range map[string]struct {
		body        string
		wait, pause time.Duration
		waited      time.Duration
		target      int
	}{
		"unchanged":             {bridgeOld, time.Second, 0, time.Second, 2},
		"changed":               {bridgeNew, time.Second, 2 * time.Second, 21 * time.Second, 3},
		"unchanged, too late":   {bridgeOld, 3 * time.Second, 0, answerWait, 2},
		"changed, but too late": {bridgeNew, 3 * time.Second, time.Second, answerWait, 2},
	} {
		synctest.Test(t, func(t *testing.T) {
			client, host := slowClient(t, 25*time.Hour)
			host.body, host.wait, host.pause = []byte(tc.body), tc.wait, tc.pause
			started := time.Now()
			got := movieTarget(t, client)
			// The parts are 9 or 10, by the file's length.
			if waited := time.Since(started); got != tc.target || waited > tc.waited || waited < tc.waited-4*tc.pause {
				t.Errorf("%s: target %d after %s, want %d after %s", name, got, waited, tc.target, tc.waited)
			}
			started = time.Now()
			movieTarget(t, client)
			if waited := time.Since(started); waited != 0 {
				t.Errorf("%s: the next request waited %s", name, waited)
			}
			waitForRefresh(client)
		})
	}
}

// Checked asks the host about a copy that is not due. Requests the copy
// already serves do not wait for that, and a burst of them asks once.
func TestCheckedConfirmsACopyThatIsNotDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, host := slowClient(t, 10*time.Minute)
		host.wait = 5 * time.Second
		catalog, err := client.Dataset(context.Background())
		if err != nil || catalog.Unconfirmed() == nil || host.requests != 0 {
			t.Fatalf("held copy: unconfirmed = %v, %v after %d requests", catalog.Unconfirmed(), err, host.requests)
		}
		done := make(chan error)
		for range 3 {
			go func() {
				catalog, err := client.Checked(context.Background())
				done <- errors.Join(err, catalog.Unconfirmed(), catalog.ReverseUnconfirmed())
			}()
		}
		synctest.Wait()
		started := time.Now()
		movieTarget(t, client)
		if waited := time.Since(started); waited != 0 {
			t.Fatalf("a request the copy serves waited %s", waited)
		}
		for range 3 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(confirmedFor - time.Second)
		if catalog, _ := client.Checked(context.Background()); catalog.Unconfirmed() != nil || host.requests != 1 {
			t.Fatalf("within %s: unconfirmed = %v, requests = %d", confirmedFor, catalog.Unconfirmed(), host.requests)
		}
	})
}

// A failed or unfinished check never confirms the copy, however often it is
// repeated, and the host is asked only when the source's backoff has passed.
func TestFailedCheckDoesNotConfirmTheCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, host := slowClient(t, 25*time.Hour)
		host.wait = time.Hour // stalls
		var temporary *TemporaryError
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		catalog, err := client.Checked(ctx)
		cancel()
		if err != nil || !errors.As(catalog.Unconfirmed(), &temporary) || !strings.Contains(temporary.Error(), "not checked for yet") {
			t.Fatalf("while the check runs: %v, %v", catalog.Unconfirmed(), err)
		}
		for try := range 540 { // three hours
			catalog, err := client.Checked(context.Background())
			if err != nil || !errors.As(catalog.Unconfirmed(), &temporary) || !strings.Contains(temporary.Error(), "sent nothing") {
				t.Fatalf("try %d: %v, %v", try, catalog.Unconfirmed(), err)
			}
			if targets, _ := catalog.Resolve(context.Background(), "tmdb", "1", -1, 1); len(targets) != 1 {
				t.Fatal("the held copy is no longer used")
			}
			time.Sleep(20 * time.Second)
		}
		// The waits are 2, 4, 8, 16 and 32 minutes, then an hour each.
		if host.requests != 7 {
			t.Fatalf("requests = %d in three hours", host.requests)
		}
		host.wait = 0
		time.Sleep(retryBackoffMax)
		if catalog, _ := client.Checked(context.Background()); catalog.Unconfirmed() != nil {
			t.Fatalf("host back: %v", catalog.Unconfirmed())
		}
	})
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

const bridgeWithTitle = `{"$meta":{"schema_version":"3.0.4"},"tmdb_movie:1":{"anilist:2":{"1":"1"}},"tmdb_movie:9":{"anilist:9":{"1":"1"}}}`

func TestCheckedFindsWhatTheSavedCopyLacks(t *testing.T) {
	for _, age := range []time.Duration{time.Hour, 2 * 24 * time.Hour, 8 * 24 * time.Hour} {
		host := newFileHost(t)
		dir := savedDir(t, host)
		host.set(bridgeWithTitle, nil)
		catalog, err := host.client(dir, fileTestStart.Add(age)).Checked(context.Background())
		if err != nil || catalog.Unconfirmed() != nil {
			t.Fatalf("%s: %v, %v", age, catalog.Unconfirmed(), err)
		}
		if targets, _ := catalog.Resolve(context.Background(), "tmdb", "9", -1, 1); len(targets) != 1 {
			t.Fatalf("%s: targets = %v", age, targets)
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
		"animap.json-4.tmp": false, "animap.meta.json-5.tmp": false, "animap-6.json.tmp": false, "animap-meta-7.tmp": false,
		"other.tmp": true, "anibridge.json-5.txt": true,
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
	client.ConfigureAnimap("https://animap.invalid/animap.json", dir)
	movieTarget(t, client) // waits for the read of animap's saved copy too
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
	if err := saveMeta(dir, animapMetaFile, animapMeta{Tag: "v1", SHA256: checksum([]byte(file))}); err != nil {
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

// Two files that take unlike long are each checked once, and the quick one's
// check still counts when the slow one ends.
func TestSlowDownloadDoesNotOutdateTheOtherCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, host := slowClient(t, 25*time.Hour)
		host.body, host.pause = []byte(bridgeNew), 12*time.Second // two minutes
		catalog, err := client.Checked(context.Background())
		if err != nil || catalog.Unconfirmed() != nil || host.requests != 1 {
			t.Fatalf("unconfirmed = %v, %v after %d requests", catalog.Unconfirmed(), err, host.requests)
		}
	})
}

// A file the parser refuses, such as one with too few rows, never replaces the
// good copy, neither in memory nor on disk.
func TestRefusedFileKeepsTheSavedCopy(t *testing.T) {
	host := newFileHost(t)
	dir := savedDir(t, host)
	files := func() string {
		var all []byte
		for _, name := range []string{"anibridge.json", "anibridge.json.meta"} {
			data, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			all = append(all, data...)
		}
		return string(all)
	}
	before := files()
	host.set(bridgeNew, nil)
	client := host.client(dir, fileTestStart.Add(25*time.Hour))
	read := client.aniBridge.parse
	client.aniBridge.parse = func(r io.Reader) (func() int, error) {
		data, err := io.ReadAll(r)
		if err != nil || string(data) == bridgeNew {
			return nil, errors.Join(err, errors.New("too few rows"))
		}
		return read(bytes.NewReader(data))
	}
	if got := movieTarget(t, client); got != 2 {
		t.Fatalf("target = %d, want the good copy's", got)
	}
	waitForRefresh(client)
	if status := client.Status()[0]; status.LastError != "too few rows" || status.RetryAt.IsZero() {
		t.Fatalf("status = %+v", status)
	}
	if files() != before {
		t.Fatal("the refused file replaced the saved copy")
	}
}

// A copy unchecked for over a week waits for the whole check, a younger one
// only for answerWait.
func TestOnlyAVeryOldCopyWaitsForASlowHost(t *testing.T) {
	for age, want := range map[time.Duration]time.Duration{6 * 24 * time.Hour: answerWait, 8 * 24 * time.Hour: 20 * time.Second} {
		synctest.Test(t, func(t *testing.T) {
			client, host := slowClient(t, age)
			host.wait = 20 * time.Second
			started := time.Now()
			movieTarget(t, client)
			if waited := time.Since(started); waited != want {
				t.Errorf("a copy checked %s ago waited %s, want %s", age, waited, want)
			}
			waitForRefresh(client)
		})
	}
}
