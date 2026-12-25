package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Silo stops a plugin process it has not used for 30 minutes and syncs once
// an hour, so an index held only in memory would be gone by the next sync.
// Each finished index is therefore also saved in the plugin's state directory.
const (
	// shokoIndexFormat is the version of the saved form. Raise it when the
	// form changes, or when the index would be read differently.
	shokoIndexFormat     = 1
	shokoIndexFilePrefix = "shoko-index-"

	// shokoIndexKeepAlive is how often a reading calls Silo's plugin host,
	// which counts that as use and leaves the process running.
	shokoIndexKeepAlive = 5 * time.Minute
	// keepAliveKey is never written, so reading it costs Silo little.
	keepAliveKey = "keep-alive.v1"
)

// errShokoIndexOutdated means a saved index is intact but no longer usable:
// too old, from the future, or written by another version of the plugin.
var errShokoIndexOutdated = errors.New("saved Shoko index is out of date")

// shokoFilesMu keeps a file from being replaced between pruneShokoIndexes
// finding it old and removing it.
var shokoFilesMu sync.Mutex

// savedShokoIndex is the JSON form of a shokoIndex. A checksum line follows
// it in the file.
type savedShokoIndex struct {
	Format   int                 `json:"format"`
	BuiltAt  time.Time           `json:"built_at"`
	Shows    map[string][]string `json:"shows"`
	Episodes []savedShokoEpisode `json:"episodes"`
}

type savedShokoEpisode struct {
	Anime  string `json:"anime"`
	Scope  string `json:"scope"`
	Number int    `json:"number"`
	// Item is nil for a number that two episodes claim.
	Item *savedShokoItem `json:"item,omitempty"`
}

type savedShokoItem struct {
	ContentID string            `json:"content_id"`
	IDs       map[string]string `json:"ids"`
}

// shokoIndexPath names a connection's file by its cache key, a SHA-256 over
// the server URL, profile and API key. The random API key keeps the others
// from being guessed from it.
func shokoIndexPath(dir, key string) string {
	return filepath.Join(dir, shokoIndexFilePrefix+hex.EncodeToString([]byte(key))+".json")
}

// shokoIndexChecksum covers the key too, so a file only fits its connection.
func shokoIndexChecksum(key string, data []byte) []byte {
	hash := sha256.New()
	hash.Write([]byte(key))
	hash.Write(data)
	return []byte(hex.EncodeToString(hash.Sum(nil)))
}

// saveShokoIndex replaces a connection's saved index and removes old ones.
func saveShokoIndex(dir, key string, index *shokoIndex, now time.Time) error {
	saved := savedShokoIndex{Format: shokoIndexFormat, BuiltAt: index.builtAt.UTC(), Shows: make(map[string][]string), Episodes: make([]savedShokoEpisode, 0, len(index.episodes))}
	for provider, ids := range index.shows {
		for id := range ids {
			saved.Shows[provider] = append(saved.Shows[provider], id)
		}
	}
	for at, episode := range index.episodes {
		entry := savedShokoEpisode{Anime: at.anime, Scope: at.scope, Number: at.number}
		if episode != nil {
			entry.Item = &savedShokoItem{ContentID: episode.contentID, IDs: episode.ids}
		}
		saved.Episodes = append(saved.Episodes, entry)
	}
	data, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	data = append(append(data, '\n'), shokoIndexChecksum(key, data)...)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, shokoIndexFilePrefix+"*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	shokoFilesMu.Lock()
	err = os.Rename(tmp.Name(), shokoIndexPath(dir, key))
	shokoFilesMu.Unlock()
	if err != nil {
		return err
	}
	pruneShokoIndexes(dir, now)
	return nil
}

// loadShokoIndex reads a connection's saved index. Anything but a complete
// index that is still usable at now is an error, and means a new reading.
func loadShokoIndex(dir, key string, now time.Time) (*shokoIndex, error) {
	file, err := os.ReadFile(shokoIndexPath(dir, key))
	if err != nil {
		// The caller logs the error, so leave out the path: it names the
		// connection.
		var pathErr *fs.PathError
		if errors.As(err, &pathErr) {
			err = pathErr.Err
		}
		return nil, fmt.Errorf("read saved Shoko index: %w", err)
	}
	end := bytes.LastIndexByte(file, '\n')
	if end < 0 || !bytes.Equal(file[end+1:], shokoIndexChecksum(key, file[:end])) {
		return nil, errors.New("saved Shoko index does not match its checksum")
	}
	var saved savedShokoIndex
	if err := json.Unmarshal(file[:end], &saved); err != nil {
		return nil, err
	}
	if saved.Format != shokoIndexFormat {
		return nil, errShokoIndexOutdated
	}
	if saved.BuiltAt.After(now) || now.Sub(saved.BuiltAt) >= shokoIndexUsable {
		return nil, errShokoIndexOutdated
	}
	index := newShokoIndex()
	index.builtAt = saved.BuiltAt
	for provider, ids := range saved.Shows {
		index.shows[provider] = make(map[string]struct{}, len(ids))
		for _, id := range ids {
			index.shows[provider][id] = struct{}{}
		}
	}
	for _, entry := range saved.Episodes {
		var episode *shokoIndexedEpisode
		if entry.Item != nil {
			episode = &shokoIndexedEpisode{contentID: entry.Item.ContentID, ids: entry.Item.IDs}
		}
		index.episodes[shokoAniDBKey{entry.Anime, entry.Scope, entry.Number}] = episode
		index.animes[entry.Anime] = struct{}{}
	}
	return index, nil
}

// pruneShokoIndexes removes files too old to hold a usable index, including
// unfinished ones, and the oldest beyond maxShokoIndexes. It runs at start,
// since a server without a verified connection never saves another index, and
// after each save.
func pruneShokoIndexes(dir string, now time.Time) {
	if dir == "" {
		return
	}
	shokoFilesMu.Lock()
	defer shokoFilesMu.Unlock()
	paths, _ := filepath.Glob(filepath.Join(dir, shokoIndexFilePrefix+"*"))
	savedAt := make(map[string]time.Time, len(paths))
	var kept []string
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			continue
		}
		if now.Sub(info.ModTime()) >= shokoIndexUsable {
			os.Remove(path)
			continue
		}
		// Other connections may be writing their temporary files.
		if filepath.Ext(path) == ".json" {
			savedAt[path] = info.ModTime()
			kept = append(kept, path)
		}
	}
	sort.Slice(kept, func(i, j int) bool { return savedAt[kept[i]].After(savedAt[kept[j]]) })
	for i := maxShokoIndexes; i < len(kept); i++ {
		os.Remove(kept[i])
	}
}

// keepPluginRunning calls Silo's plugin host every few minutes until ctx is
// done. Without a host it does nothing. A failed call is not an error: the
// next one, or Silo's next sync, does the same job.
func keepPluginRunning(ctx context.Context, store func() instanceStore) {
	ticker := time.NewTicker(shokoIndexKeepAlive)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if host := store(); host != nil {
			callCtx, cancel := context.WithTimeout(ctx, pendingStateTimeout)
			_, _, _ = host.ReadInstanceState(callCtx, keepAliveKey)
			cancel()
		}
	}
}
