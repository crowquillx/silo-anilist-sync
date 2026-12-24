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
	// not cover is rejected for good, so a very old one costs plays of new
	// shows. animap, which answers first, is itself published weekly, so a
	// week adds no new kind of staleness. When that check fails, the old copy
	// is used all the same.
	maxUnchecked = 7 * 24 * time.Hour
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
	parse func(data []byte) (install func() int, err error)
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
}

func (s *fileSource) held() bool { return s.meta.SHA256 != "" }

// mustWait reports whether a request should wait for the running step: it
// has no copy, or one too old to use before a check was tried.
func (s *fileSource) mustWait(now time.Time) bool {
	return !s.held() || s.failures == 0 && !s.loadedAt.IsZero() && now.Sub(s.loadedAt) > maxUnchecked
}

// LoadSaved starts reading the saved AniBridge and Anime-Lists copies, so
// they are ready when the first request needs them. It downloads nothing.
func (c *Client) LoadSaved() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, source := range []*fileSource{&c.aniBridge, &c.animeList} {
		c.startLoad(source)
	}
}

// startLoad starts reading a source's saved copy, once.
func (c *Client) startLoad(s *fileSource) {
	if s.diskTried {
		return
	}
	s.diskTried = true
	if c.stateDir == "" {
		return
	}
	s.running = true
	go c.load(s, c.sourceURL(s), c.stateDir)
}

// startDue starts what is due and reports whether a request should wait for
// a step to end and ask again, rather than use the held copies.
func (c *Client) startDue() (wait bool) {
	for _, source := range []*fileSource{&c.aniBridge, &c.animeList} {
		c.startLoad(source)
		if !source.running && c.due(source.sourceState) {
			source.running = true
			go c.refresh(source, c.sourceURL(source), c.stateDir, source.meta, source.saved)
		}
		wait = wait || source.running && source.mustWait(c.clock())
	}
	return wait
}

func (c *Client) sourceURL(s *fileSource) string {
	if s == &c.aniBridge {
		return c.url
	}
	return c.animeListsURL
}

// finish ends a step and wakes every waiting request, as the next step of
// this source may be due. The caller holds the client's lock.
func (c *Client) finish(s *fileSource) {
	s.running = false
	close(c.stepEnded)
	c.stepEnded = make(chan struct{})
}

// load installs the saved copy. Without a usable one the source stays empty
// and is downloaded.
func (c *Client) load(s *fileSource, url, dir string) {
	var install func() int
	data, meta, err := readSaved(dir, s.file, url)
	if err == nil {
		install, err = s.parse(data)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finish(s)
	if err != nil {
		return
	}
	checked := meta.CheckedAt
	if checked.After(c.clock()) {
		checked = time.Time{} // a clock was wrong, so check now
	}
	s.meta, s.saved = meta, true
	s.loaded(install(), checked)
}

// refresh checks for a new file and downloads it when there is one. It runs
// apart from the request that found the check due, which may end before it.
func (c *Client) refresh(s *fileSource, url, dir string, held fileMeta, saved bool) {
	var install func() int
	data, meta, err := c.fetch(context.Background(), s.name, url, held)
	if err == nil && data != nil {
		install, err = s.parse(data)
	}
	if err == nil {
		// Saving is best effort: the copy in memory works without it, and a
		// file and meta that do not match are downloaded again.
		if data != nil {
			saved = saveFile(dir, s.file, data) == nil
		}
		if saved {
			saved = saveMeta(dir, s.file, meta) == nil
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.finish(s)
	if err != nil {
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

// fetch downloads a file, or returns nil data when held is still current.
func (c *Client) fetch(ctx context.Context, name, url string, held fileMeta) ([]byte, fileMeta, error) {
	ctx, cancel := context.WithTimeout(ctx, fileTimeout)
	defer cancel()
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	stall := time.AfterFunc(c.stallTimeout, func() {
		stop(fmt.Errorf("the host sent nothing for %s", c.stallTimeout))
	})
	defer stall.Stop()
	fail := func(action string, err error) ([]byte, fileMeta, error) {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return nil, fileMeta{}, fmt.Errorf("%s %s mappings: %w", action, name, err)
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
		held.CheckedAt = c.clock().UTC()
		return nil, held, nil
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
	data, err := io.ReadAll(io.LimitReader(body, maxMappingsSize+1))
	if err != nil {
		return fail("read", err)
	}
	if len(data) > maxMappingsSize {
		return fail("read", fmt.Errorf("larger than %d bytes", maxMappingsSize))
	}
	now := c.clock().UTC()
	return data, fileMeta{URL: url, ETag: resp.Header.Get("ETag"), SHA256: checksum(data), FetchedAt: now, CheckedAt: now}, nil
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func checksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// readSaved reads the saved copy of a file, refusing one from another URL or
// one that does not match its checksum.
func readSaved(dir, file, url string) ([]byte, fileMeta, error) {
	encoded, err := os.ReadFile(filepath.Join(dir, file+".meta"))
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
	data, err := os.ReadFile(filepath.Join(dir, file))
	if err != nil {
		return nil, fileMeta{}, err
	}
	if checksum(data) != meta.SHA256 {
		return nil, fileMeta{}, errors.New("saved mappings do not match their checksum")
	}
	return data, meta, nil
}

func saveMeta(dir, file string, meta fileMeta) error {
	encoded, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return saveFile(dir, file+".meta", encoded)
}

// saveFile replaces a file in one step, so a reader or a crash never sees
// part of it.
func saveFile(dir, file string, data []byte) error {
	if dir == "" {
		return errors.New("no state directory")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, file+"-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(dir, file))
}
