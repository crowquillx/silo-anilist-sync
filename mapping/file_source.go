package mapping

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	maxMappingsSize = 64 << 20
	// fileTimeout bounds one download. AniBridge is 9.4 MB, which takes 75
	// seconds at 1 Mbit/s, longer while animap downloads beside it.
	fileTimeout = 5 * time.Minute
	// stallTimeout ends a download that receives nothing, so a host that
	// does not answer fails long before fileTimeout.
	stallTimeout = 30 * time.Second
	// maxUnchecked is how long ago a copy may last have been current for a
	// request to use it without waiting for the check. An episode a copy does
	// not cover waits for the check anyway, see Checked; this bounds how old
	// a placement changed since can be. animap, which answers first, is
	// itself published weekly, so a week adds no new kind of staleness. When
	// the check fails, the old copy is used all the same.
	maxUnchecked = 7 * 24 * time.Hour
	// staleTemporary is the age at which a temporary file is left over from
	// a killed process. A download still writing its file is ended sooner.
	staleTemporary = 2 * fileTimeout
	// replyMargin is the time a request that gives up waiting keeps to
	// answer Silo before its deadline.
	replyMargin = 5 * time.Second
)

// fileSource is a dataset downloaded as one file: AniBridge or Anime-Lists.
// Its loadedAt is the last successful check. The client's lock guards it.
type fileSource struct {
	sourceState
	name, file string
	// parse reads a file and returns what installs it, which runs under the
	// client's lock and returns the number of entries.
	parse func(r io.Reader) (install func() int, err error)
	// meta describes the held copy; its SHA256 is empty while none is held.
	meta fileMeta
	// saved is set while the copy on disk is the held one.
	saved bool
	// diskTried is set once the saved copy was looked for.
	diskTried bool
	// running is set while this source is read or downloaded, one step at a
	// time.
	running bool
}

// fileMeta describes a copy. It is saved beside the file.
type fileMeta struct {
	URL       string    `json:"url"`
	ETag      string    `json:"etag,omitempty"`
	SHA256    string    `json:"sha256"`
	FetchedAt time.Time `json:"fetched_at"`
	CheckedAt time.Time `json:"checked_at"`
	// CheckFailed is set when a check failed since CheckedAt. It is kept over
	// restarts, so a file that never downloads in time cannot hold back the
	// same play or import at every sync.
	CheckFailed bool `json:"check_failed,omitempty"`
}

func (s *fileSource) held() bool { return s.meta.SHA256 != "" }

// mustWait reports whether a request should wait for the running step: it
// has no copy, or one too old to use before a check was tried.
func (s *fileSource) mustWait(now time.Time) bool {
	return !s.held() || s.failures == 0 && !s.loadedAt.IsZero() && now.Sub(s.loadedAt) > maxUnchecked
}

// LoadSaved starts reading the saved AniBridge and Anime-Lists copies, and
// then the checks that are due, so both are under way or done when the first
// request needs them.
func (c *Client) LoadSaved() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.startDue()
}

// Checked returns the mapping catalog once no check is due or running, for a
// request that would otherwise act on something an old copy lacks. A check
// that failed leaves the held copy as the answer. When ctx ends while a file
// is still downloading, the error is temporary: the download goes on and the
// next try finds it. If an earlier check failed too, the held copy is used
// instead, so nothing waits for ever.
func (c *Client) Checked(ctx context.Context) (Catalog, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.await(ctx, func() bool {
		wait := c.startDue()
		return wait || c.checking()
	})
	for _, source := range []*fileSource{&c.aniBridge, &c.animeList} {
		if source.running && source.held() && !source.meta.CheckFailed {
			return Catalog{}, &TemporaryError{Err: fmt.Errorf("a check for newer %s mappings is still running", source.name)}
		}
	}
	return c.catalog()
}

// await waits, up to replyMargin before ctx's deadline, until wait returns
// false. It is asked again whenever a step ends. The caller holds the
// client's lock, which is released while waiting.
func (c *Client) await(ctx context.Context, wait func() bool) {
	if deadline, ok := ctx.Deadline(); ok {
		margin := min(replyMargin, time.Until(deadline)/10)
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-margin))
		defer cancel()
	}
	for ctx.Err() == nil && wait() {
		ended := c.stepEnded
		c.mu.Unlock()
		select {
		case <-ended:
		case <-ctx.Done():
		}
		c.mu.Lock()
	}
}

// checking reports whether a check of either file is due or running.
func (c *Client) checking() bool {
	return c.aniBridge.running || c.animeList.running || c.due(c.aniBridge.sourceState) || c.due(c.animeList.sourceState)
}

// startDue starts what is due and reports whether a request should wait for
// a step to end and ask again, rather than use the held copies. The read of
// animap's saved copy is started and waited for with them.
func (c *Client) startDue() (wait bool) {
	wait = c.startAnimapLoad()
	for _, source := range []*fileSource{&c.aniBridge, &c.animeList} {
		url := c.url
		if source == &c.animeList {
			url = c.animeListsURL
		}
		switch {
		case source.running:
		case !source.diskTried && c.stateDir != "":
			source.running = true
			go c.load(source, url, c.stateDir)
		case c.due(source.sourceState):
			source.running = true
			go c.refresh(source, url, c.stateDir, source.meta, source.saved)
		}
		source.diskTried = true
		wait = wait || source.running && source.mustWait(c.clock())
	}
	return wait
}

// signal wakes every waiting request after a step ended.
func (c *Client) signal() {
	close(c.stepEnded)
	c.stepEnded = make(chan struct{})
}

// load installs the saved copy, then starts its check when that is due.
// Without a usable copy the source stays empty and is downloaded.
func (c *Client) load(s *fileSource, url, dir string) {
	removeTemporary(dir, s.file, time.Now().Add(-staleTemporary))
	install, meta, err := s.readSaved(dir, url)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		checked := meta.CheckedAt
		if checked.After(c.clock()) {
			checked = time.Time{} // a clock was wrong, so check now
		}
		s.meta, s.saved = meta, true
		s.loaded(install(), checked)
	}
	s.running = false
	c.startDue()
	c.signal()
}

// refresh checks for a new file and downloads it when there is one. It runs
// apart from the request that found the check due, which may end before it.
func (c *Client) refresh(s *fileSource, url, dir string, held fileMeta, saved bool) {
	conditional := held
	if dir != "" && !saved {
		// The held copy never reached the disk. Download it again rather
		// than ask whether it changed, so that saving it is tried again.
		conditional.ETag = ""
	}
	install, meta, stored, err := c.fetch(context.Background(), s, url, dir, conditional)
	if err != nil {
		if saved && !held.CheckFailed {
			held.CheckFailed = true
			_ = saveMeta(dir, s.file, held)
		}
	} else {
		if install != nil {
			saved = stored
		}
		// Saving is best effort: the copy in memory works without it, and a
		// file and meta that do not match are downloaded again.
		if saved {
			saved = saveMeta(dir, s.file, meta) == nil
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.signal()
	s.running = false
	if err != nil {
		s.meta.CheckFailed = true
		s.failed(err, c.clock())
		return
	}
	entries := s.entries
	if install != nil {
		entries = install()
	}
	s.meta, s.saved = meta, saved
	s.loaded(entries, meta.CheckedAt)
}

// fetch downloads a file into dir, or returns no install when held is still
// current. stored reports whether the file replaced the saved one.
func (c *Client) fetch(ctx context.Context, s *fileSource, url, dir string, held fileMeta) (install func() int, meta fileMeta, stored bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, fileTimeout)
	defer cancel()
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	stall := time.AfterFunc(c.stallTimeout, func() {
		stop(fmt.Errorf("the host sent nothing for %s", c.stallTimeout))
	})
	defer stall.Stop()
	fail := func(action string, err error) (func() int, fileMeta, bool, error) {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return nil, fileMeta{}, false, fmt.Errorf("%s %s mappings: %w", action, s.name, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fail("request", err)
	}
	if held.ETag != "" {
		req.Header.Set("If-None-Match", held.ETag)
	}
	client := *c.httpClient
	client.Timeout = 0 // the context bounds the download
	resp, err := client.Do(req)
	if err != nil {
		return fail("download", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified && held.ETag != "" {
		held.CheckedAt, held.CheckFailed = c.clock().UTC(), false
		return nil, held, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return fail("download", fmt.Errorf("HTTP %d", resp.StatusCode))
	}
	body := readerFunc(func(p []byte) (int, error) {
		n, err := resp.Body.Read(p)
		if n > 0 {
			stall.Reset(c.stallTimeout)
		}
		return n, err
	})
	tmp := newTemporary(dir, s.file)
	defer tmp.discard()
	install, sum, err := s.receive(io.TeeReader(body, tmp))
	if err != nil {
		var readErr *fileReadError
		if errors.As(err, &readErr) {
			return fail("read", readErr.err)
		}
		return nil, fileMeta{}, false, err
	}
	now := c.clock().UTC()
	meta = fileMeta{URL: url, ETag: resp.Header.Get("ETag"), SHA256: sum, FetchedAt: now, CheckedAt: now}
	return install, meta, tmp.replace() == nil, nil
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// fileReadError is a file that could not be read to its end or is too large,
// rather than one with bad content.
type fileReadError struct{ err error }

func (e *fileReadError) Error() string { return e.err.Error() }

// receive parses a file while hashing it, so the document is not held in
// memory, and returns the whole file's checksum. The caller installs the
// result only once it is satisfied with that.
func (s *fileSource) receive(r io.Reader) (install func() int, sum string, err error) {
	hash := sha256.New()
	limited := &io.LimitedReader{R: r, N: maxMappingsSize + 1}
	var readErr error
	tee := io.TeeReader(readerFunc(func(p []byte) (int, error) {
		if readErr != nil {
			return 0, readErr
		}
		n, err := limited.Read(p)
		if err != nil && err != io.EOF {
			readErr = err
		}
		return n, err
	}), hash)
	install, parseErr := s.parse(tee)
	// Read what the parser left, so the checksum covers the whole file and a
	// cut-off or oversized one is reported as such.
	_, _ = io.Copy(io.Discard, tee)
	switch {
	case readErr != nil:
		return nil, "", &fileReadError{readErr}
	case limited.N <= 0:
		return nil, "", &fileReadError{fmt.Errorf("larger than %d bytes", maxMappingsSize)}
	case parseErr != nil:
		return nil, "", parseErr
	}
	return install, hex.EncodeToString(hash.Sum(nil)), nil
}

// readSaved reads the saved copy of a file, refusing one from another URL or
// one that does not match its checksum.
func (s *fileSource) readSaved(dir, url string) (func() int, fileMeta, error) {
	encoded, err := os.ReadFile(filepath.Join(dir, s.file+".meta"))
	if err != nil {
		return nil, fileMeta{}, err
	}
	var meta fileMeta
	if err := json.Unmarshal(encoded, &meta); err != nil {
		return nil, fileMeta{}, err
	}
	if meta.URL != url {
		return nil, fileMeta{}, errors.New("saved mappings come from another URL")
	}
	file, err := os.Open(filepath.Join(dir, s.file))
	if err != nil {
		return nil, fileMeta{}, err
	}
	defer file.Close()
	install, sum, err := s.receive(file)
	if err != nil {
		return nil, fileMeta{}, err
	}
	if sum != meta.SHA256 {
		return nil, fileMeta{}, errors.New("saved mappings do not match their checksum")
	}
	return install, meta, nil
}

func saveMeta(dir, file string, meta fileMeta) error {
	encoded, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	tmp := newTemporary(dir, file+".meta")
	defer tmp.discard()
	_, _ = tmp.Write(encoded)
	return tmp.replace()
}

// temporaryFile is a file written beside the one it then replaces in one
// step, so a reader or a crash never sees part of it. Writing never fails,
// so a full disk does not end a download; replace reports what went wrong.
type temporaryFile struct {
	path string
	file *os.File
	err  error
}

func newTemporary(dir, file string) *temporaryFile {
	if dir == "" {
		return &temporaryFile{err: errors.New("no state directory")}
	}
	t := &temporaryFile{path: filepath.Join(dir, file)}
	if t.err = os.MkdirAll(dir, 0o700); t.err == nil {
		t.file, t.err = os.CreateTemp(dir, file+"-*.tmp")
	}
	return t
}

func (t *temporaryFile) Write(p []byte) (int, error) {
	if t.err == nil {
		_, t.err = t.file.Write(p)
	}
	return len(p), nil
}

func (t *temporaryFile) replace() error {
	if t.err == nil {
		t.err = t.file.Close()
	}
	if t.err == nil {
		t.err = os.Rename(t.file.Name(), t.path)
	}
	return t.err
}

// discard removes the temporary file unless it replaced its target.
func (t *temporaryFile) discard() {
	if t.file != nil {
		t.file.Close()
		os.Remove(t.file.Name())
	}
}

// removeTemporary deletes a source's temporary files last written before the
// given time, which a killed process left.
func removeTemporary(dir, file string, before time.Time) {
	entries, _ := os.ReadDir(dir)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".tmp") || !strings.HasPrefix(name, file+"-") && !strings.HasPrefix(name, file+".meta-") {
			continue
		}
		if info, err := entry.Info(); err == nil && info.Mode().IsRegular() && info.ModTime().Before(before) {
			os.Remove(filepath.Join(dir, name))
		}
	}
}
