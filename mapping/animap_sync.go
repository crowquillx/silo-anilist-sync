package mapping

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// DefaultAnimapURL is the latest animap release. GitHub answers it with a
// redirect to the release's tag, which the client compares with the copy it
// holds before downloading anything.
const DefaultAnimapURL = "https://github.com/cplieger/animap/releases/latest/download/animap.json"

const (
	animapFile     = "animap.json"
	animapMetaFile = "animap.meta.json"
	// maxAnimapSize bounds a download; the file is about 11 MB and animap's
	// own build refuses one over 32 MiB.
	maxAnimapSize = 32 << 20
	// animapTimeout bounds one download, which takes longer than the other
	// datasets' default timeout allows on a slow link.
	animapTimeout = 5 * time.Minute
	// animapMinRows is the fewest anime rows and entries a release must
	// have, so a truncated or emptied file is refused. Releases hold about
	// 16,000 and 21,000.
	animapMinRows = 5000
)

// animapTag reads a release tag from a GitHub release download URL.
var animapTag = regexp.MustCompile(`/releases/download/([^/]+)/[^/]+$`)

// animapMeta describes the held copy. It is saved beside the file.
type animapMeta struct {
	Tag         string    `json:"tag,omitempty"`
	ETag        string    `json:"etag,omitempty"`
	SHA256      string    `json:"sha256"`
	GeneratedAt time.Time `json:"generated_at"`
	FetchedAt   time.Time `json:"fetched_at"`
}

// ConfigureAnimap sets where animap is downloaded from and the directory the
// last good copy of every mapping dataset is kept in. An empty url turns
// animap off; an empty dir keeps the datasets in memory only.
func (c *Client) ConfigureAnimap(rawURL, dir string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rawURL != c.animapURL {
		c.animap, c.animapMeta, c.animapState = nil, animapMeta{}, sourceState{}
		// A read for the old URL is no longer waited for or used.
		c.animapDiskTried, c.animapLoading = false, false
		c.signal()
	}
	c.animapURL, c.stateDir = rawURL, dir
}

// WarmAnimap checks animap when it is due, without loading the other
// mapping datasets. The plugin calls it at start-up and then hourly, so the
// check runs about once a day. The download runs outside the client's lock,
// so lookups keep using the held copy meanwhile.
func (c *Client) WarmAnimap(ctx context.Context) {
	c.animapRefresh.Lock()
	defer c.animapRefresh.Unlock()
	c.mu.Lock()
	if !c.animapDue() {
		c.mu.Unlock()
		return
	}
	c.await(ctx, c.startAnimapLoad)
	job := animapJob{
		url: c.animapURL, dir: c.stateDir, client: c.httpClient, minRows: c.animapMinRows, now: c.clock,
		held: c.animap != nil, heldMeta: c.animapMeta,
	}
	unread := c.animapLoading || job.url == ""
	c.mu.Unlock()
	if unread {
		return
	}

	index, meta, err := job.fetch(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.animapURL != job.url {
		return // reconfigured meanwhile
	}
	if err != nil {
		c.animapState.failed(err, c.clock())
		return
	}
	if index != nil {
		c.animap, c.animapMeta, c.animapLoadedAt = index, meta, c.clock()
	}
	entries := 0
	if c.animap != nil {
		entries = len(c.animap.entries)
	}
	c.animapState.loaded(entries, c.clock())
}

// startAnimapLoad starts reading animap's saved copy, once, and reports
// whether that read is still running. Requests wait for it, as animap answers
// first and the other files, read from disk as well, are often ready sooner;
// without it an import would place episodes elsewhere. They do not wait for
// a download: without a saved copy the other sources answer until animap
// first loads.
func (c *Client) startAnimapLoad() bool {
	if c.animapURL != "" && !c.animapDiskTried {
		c.animapDiskTried = true
		if c.stateDir != "" {
			c.animapLoading = true
			go c.loadAnimap(c.animapURL, c.stateDir)
		}
	}
	return c.animapLoading
}

// loadAnimap installs animap's saved copy when there is a usable one, unless
// animap was reconfigured meanwhile.
func (c *Client) loadAnimap(url, dir string) {
	index, meta, err := c.readAnimap(dir)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.animapURL != url || !c.animapLoading {
		return
	}
	if err == nil {
		c.animap, c.animapMeta, c.animapLoadedAt = index, meta, c.clock()
	}
	c.animapLoading = false
	c.signal()
}

func (c *Client) animapDue() bool {
	return c.animapURL != "" && c.due(c.animapState, c.clock())
}

// animapJob is one check for a new animap release, with what it needs from
// the client copied so it runs without the client's lock.
type animapJob struct {
	url, dir string
	client   *http.Client
	minRows  int
	now      func() time.Time
	held     bool
	heldMeta animapMeta
}

// fetchAnimap downloads animap when the release differs from the held one.
// It returns a nil index when the held copy is current.
func (j animapJob) fetch(ctx context.Context) (*animapIndex, animapMeta, error) {
	download := *j.client
	if download.Timeout > 0 && download.Timeout < animapTimeout {
		download.Timeout = animapTimeout
	}
	noRedirect := download
	noRedirect.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, j.url, nil)
	if err != nil {
		return nil, animapMeta{}, fmt.Errorf("create animap request: %w", err)
	}
	if j.held && j.heldMeta.ETag != "" {
		req.Header.Set("If-None-Match", j.heldMeta.ETag)
	}
	resp, err := noRedirect.Do(req)
	if err != nil {
		return nil, animapMeta{}, fmt.Errorf("check animap: %w", err)
	}
	dataURL := j.url
	meta := animapMeta{}
	switch {
	case resp.StatusCode == http.StatusNotModified && j.held:
		resp.Body.Close()
		return nil, animapMeta{}, nil
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		location, err := resp.Location()
		resp.Body.Close()
		if err != nil {
			return nil, animapMeta{}, fmt.Errorf("check animap: HTTP %d without a location", resp.StatusCode)
		}
		dataURL = location.String()
		if match := animapTag.FindStringSubmatch(location.Path); match != nil {
			meta.Tag, _ = url.PathUnescape(match[1])
		}
		if meta.Tag != "" && j.held && meta.Tag == j.heldMeta.Tag {
			return nil, animapMeta{}, nil
		}
		if resp, err = get(ctx, &download, dataURL); err != nil {
			return nil, animapMeta{}, err
		}
	case resp.StatusCode != http.StatusOK:
		resp.Body.Close()
		return nil, animapMeta{}, fmt.Errorf("download animap: HTTP %d", resp.StatusCode)
	}
	defer resp.Body.Close()
	meta.ETag = resp.Header.Get("ETag")

	want, err := animapChecksum(ctx, &download, dataURL)
	if err != nil {
		return nil, animapMeta{}, err
	}
	index, meta, err := j.receive(resp.Body, want, meta)
	if err != nil {
		return nil, animapMeta{}, err
	}
	meta.FetchedAt = j.now().UTC()
	if j.dir != "" {
		// The file is already in place; a failed meta write only means the
		// next start downloads it again.
		_ = writeAnimapMeta(j.dir, meta)
	}
	return index, meta, nil
}

func get(ctx context.Context, client *http.Client, rawURL string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, fmt.Errorf("create animap request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download animap: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("download animap: HTTP %d", resp.StatusCode)
	}
	return resp, nil
}

// animapChecksum reads the release's .sha256 sidecar.
func animapChecksum(ctx context.Context, client *http.Client, dataURL string) (string, error) {
	sidecar, err := url.Parse(dataURL)
	if err != nil {
		return "", fmt.Errorf("animap checksum URL: %w", err)
	}
	sidecar.Path += ".sha256"
	sidecar.RawPath = ""
	resp, err := get(ctx, client, sidecar.String())
	if err != nil {
		return "", fmt.Errorf("animap checksum: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
	if err != nil {
		return "", fmt.Errorf("read animap checksum: %w", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) == 0 || len(fields[0]) != 64 {
		return "", errors.New("animap checksum file is malformed")
	}
	if _, err := hex.DecodeString(fields[0]); err != nil {
		return "", errors.New("animap checksum file is malformed")
	}
	return strings.ToLower(fields[0]), nil
}

// receiveAnimap streams a download into the state directory (or a temporary
// file without one) while hashing and parsing it, so the 11 MB document is
// never held in memory. The file replaces the saved copy only once its
// checksum and content check out.
func (j animapJob) receive(body io.Reader, want string, meta animapMeta) (*animapIndex, animapMeta, error) {
	dir := j.dir
	if dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			dir = ""
		}
	}
	tmp, err := os.CreateTemp(dir, "animap-*.json.tmp")
	if err != nil {
		return nil, meta, fmt.Errorf("store animap: %w", err)
	}
	keep := false
	defer func() {
		tmp.Close()
		if !keep {
			os.Remove(tmp.Name())
		}
	}()
	hash := sha256.New()
	limited := &io.LimitedReader{R: body, N: maxAnimapSize + 1}
	tee := io.TeeReader(limited, io.MultiWriter(hash, tmp))
	index, parseErr := parseAnimap(tee)
	// Read what the parser left so the checksum covers the whole file.
	if _, err := io.Copy(io.Discard, tee); err != nil {
		return nil, meta, fmt.Errorf("download animap: %w", err)
	}
	if limited.N <= 0 {
		return nil, meta, fmt.Errorf("animap exceeds %d bytes", maxAnimapSize)
	}
	if got := hex.EncodeToString(hash.Sum(nil)); got != want {
		return nil, meta, fmt.Errorf("animap checksum mismatch: got %s, release says %s", got, want)
	}
	if parseErr != nil {
		return nil, meta, parseErr
	}
	if err := checkAnimapCounts(index, j.minRows); err != nil {
		return nil, meta, err
	}
	meta.SHA256, meta.GeneratedAt = want, index.generatedAt
	if dir != "" {
		if err := tmp.Close(); err == nil {
			if os.Rename(tmp.Name(), filepath.Join(dir, animapFile)) == nil {
				keep = true
			}
		}
	}
	return index, meta, nil
}

func checkAnimapCounts(index *animapIndex, minimum int) error {
	if len(index.anime) < minimum || len(index.entries) < minimum {
		return fmt.Errorf("animap holds only %d anime and %d entries with parts, fewer than %d", len(index.anime), len(index.entries), minimum)
	}
	return nil
}

// loadAnimap reads the saved copy, checking it against its saved checksum.
func loadAnimap(dir string) (*animapIndex, animapMeta, error) {
	if dir == "" {
		return nil, animapMeta{}, errors.New("no animap directory")
	}
	data, err := os.ReadFile(filepath.Join(dir, animapMetaFile))
	if err != nil {
		return nil, animapMeta{}, err
	}
	var meta animapMeta
	if err := json.Unmarshal(data, &meta); err != nil || meta.SHA256 == "" {
		return nil, animapMeta{}, errors.New("saved animap metadata is unreadable")
	}
	file, err := os.Open(filepath.Join(dir, animapFile))
	if err != nil {
		return nil, animapMeta{}, err
	}
	defer file.Close()
	hash := sha256.New()
	tee := io.TeeReader(io.LimitReader(file, maxAnimapSize+1), hash)
	index, err := parseAnimap(tee)
	if err != nil {
		return nil, animapMeta{}, err
	}
	if _, err := io.Copy(io.Discard, tee); err != nil {
		return nil, animapMeta{}, err
	}
	if hex.EncodeToString(hash.Sum(nil)) != meta.SHA256 {
		return nil, animapMeta{}, errors.New("saved animap does not match its checksum")
	}
	return index, meta, nil
}

func writeAnimapMeta(dir string, meta animapMeta) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "animap-meta-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := io.Copy(tmp, bytes.NewReader(data)); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(dir, animapMetaFile))
}
