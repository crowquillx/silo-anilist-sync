package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/crowquillx/silo-anilist-sync/silostate"
)

func sampleShokoIndex(builtAt time.Time) *shokoIndex {
	index := newShokoIndex()
	index.builtAt = builtAt
	index.addShow(silostate.Series{TvdbID: "100", TmdbID: "200", ImdbID: "tt3"})
	index.addShow(silostate.Series{TvdbID: "101"})
	index.addEpisode("23", "R", 1, silostate.Episode{ContentID: "a", TvdbID: "7001"})
	index.addEpisode("23", "S", 1, silostate.Episode{ContentID: "b"})
	// Two episodes claim this number, so it must stay without one.
	index.addEpisode("24", "R", 2, silostate.Episode{ContentID: "c"})
	index.addEpisode("24", "R", 2, silostate.Episode{ContentID: "d"})
	return index
}

func TestShokoIndexSurvivesARestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "plugin-state", pluginID)
	key := siloConnectionKey(silostate.Config{BaseURL: "http://silo.example", APIKey: "silo-secret", ProfileID: "profile-a"})
	now := time.Date(2026, 12, 24, 12, 0, 0, 5, time.UTC)
	reads := 0
	get := func() *shokoIndex {
		t.Helper()
		cache := newShokoIndexCache() // a new process
		cache.dir, cache.now = dir, func() time.Time { return now }
		index, err := cache.get(context.Background(), key, func(context.Context) (*shokoIndex, error) {
			reads++
			return sampleShokoIndex(now), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return index
	}
	want := get()
	now = now.Add(shokoIndexFresh - time.Second)
	if got := get(); reads != 1 || !reflect.DeepEqual(got, want) {
		t.Fatalf("reads=%d\n got %+v\nwant %+v", reads, got, want)
	}
	now = now.Add(shokoIndexUsable)
	if got := get(); reads != 2 || !got.builtAt.Equal(now) {
		t.Fatalf("expired index: reads=%d built=%v", reads, got.builtAt)
	}

	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 {
		t.Fatalf("files=%v err=%v", files, err)
	}
	info, _ := files[0].Info()
	parent, _ := os.Stat(dir)
	if info.Mode().Perm() != 0o600 || parent.Mode().Perm() != 0o700 {
		t.Errorf("modes: file %v, directory %v", info.Mode(), parent.Mode())
	}
	data, _ := os.ReadFile(filepath.Join(dir, files[0].Name()))
	for _, private := range []string{"silo.example", "silo-secret", "profile-a"} {
		if strings.Contains(files[0].Name()+string(data), private) {
			t.Errorf("%q was saved", private)
		}
	}
}

func TestOldSavedShokoIndexServesWhileItIsReadAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		saved := sampleShokoIndex(time.Now().Add(-shokoIndexFresh))
		if err := saveShokoIndex(dir, "key", saved, time.Now()); err != nil {
			t.Fatal(err)
		}
		cache := newShokoIndexCache()
		cache.dir = dir
		read := func(context.Context) (*shokoIndex, error) { return sampleShokoIndex(time.Now()), nil }
		if index, err := cache.get(context.Background(), "key", read); err != nil || !index.builtAt.Equal(saved.builtAt) {
			t.Fatalf("index=%v err=%v", index, err)
		}
		synctest.Wait()
		if index, err := loadShokoIndex(dir, "key", time.Now()); err != nil || !index.builtAt.Equal(time.Now()) {
			t.Fatalf("not saved again: index=%v err=%v", index, err)
		}
	})
}

func TestUnusableSavedShokoIndexIsRefused(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	sealed := func(json string) []byte {
		return append([]byte(json+"\n"), shokoIndexChecksum("key", []byte(json))...)
	}
	for name, change := range map[string]func(good []byte) []byte{
		"missing":       nil,
		"empty":         func([]byte) []byte { return nil },
		"cut off":       func(good []byte) []byte { return good[:len(good)/2] },
		"no checksum":   func(good []byte) []byte { return good[:bytes.LastIndexByte(good, '\n')+1] },
		"changed":       func(good []byte) []byte { return bytes.Replace(good, []byte("7001"), []byte("7002"), 1) },
		"not JSON":      func([]byte) []byte { return sealed("{") },
		"other version": func([]byte) []byte { return sealed(`{"format":2,"built_at":"2026-12-24T11:00:00Z"}`) },
		"future":        func([]byte) []byte { return sealed(`{"format":1,"built_at":"2026-12-24T12:00:01Z"}`) },
		"expired":       func([]byte) []byte { return sealed(`{"format":1,"built_at":"2026-12-23T12:00:00Z"}`) },
		"no build time": func([]byte) []byte { return sealed(`{"format":1}`) },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if change != nil {
				if err := saveShokoIndex(dir, "key", sampleShokoIndex(now), now); err != nil {
					t.Fatal(err)
				}
				path := shokoIndexPath(dir, "key")
				good, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, change(good), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if index, err := loadShokoIndex(dir, "key", now); err == nil || index != nil {
				t.Fatalf("index=%v err=%v", index, err)
			}
			cache := newShokoIndexCache()
			cache.dir, cache.now = dir, func() time.Time { return now }
			failure := errors.New("read again")
			if index, err := cache.get(context.Background(), "key", func(context.Context) (*shokoIndex, error) { return nil, failure }); index != nil || err != failure {
				t.Fatalf("index=%v err=%v", index, err)
			}
		})
	}
	t.Run("other connection", func(t *testing.T) {
		dir := t.TempDir()
		if err := saveShokoIndex(dir, "key", sampleShokoIndex(now), now); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(shokoIndexPath(dir, "key"), shokoIndexPath(dir, "other")); err != nil {
			t.Fatal(err)
		}
		if index, err := loadShokoIndex(dir, "other", now); err == nil || index != nil {
			t.Fatalf("index=%v err=%v", index, err)
		}
	})
}

func TestShokoIndexWorksWithoutAStateDirectory(t *testing.T) {
	blocked := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocked, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"", blocked} {
		cache := newShokoIndexCache()
		cache.dir = dir
		index, err := cache.get(context.Background(), "key", func(context.Context) (*shokoIndex, error) { return sampleShokoIndex(time.Now()), nil })
		if err != nil || index == nil {
			t.Fatalf("dir %q: index=%v err=%v", dir, index, err)
		}
	}
}

func TestSavedShokoIndexesAreBounded(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	write := func(name string, age time.Duration) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range maxShokoIndexes {
		write(shokoIndexFilePrefix+strconv.Itoa(i)+".json", time.Duration(i+1)*time.Hour)
	}
	write(shokoIndexFilePrefix+"old.json", shokoIndexUsable)
	write(shokoIndexFilePrefix+"old.tmp", shokoIndexUsable)
	write(shokoIndexFilePrefix+"new.tmp", time.Minute)
	write("animap.json", 30*24*time.Hour)
	if err := saveShokoIndex(dir, "key", sampleShokoIndex(now), now); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	left := make(map[string]bool)
	for _, file := range files {
		left[file.Name()] = true
	}
	// The new index and the seven newest others, a file being written, animap.
	if len(left) != maxShokoIndexes+2 || !left[filepath.Base(shokoIndexPath(dir, "key"))] || !left[shokoIndexFilePrefix+"new.tmp"] || !left["animap.json"] || left[shokoIndexFilePrefix+"7.json"] {
		t.Fatalf("left: %v", left)
	}
}

func TestReadingKeepsThePluginRunning(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{{"finished", nil}, {"failed", errors.New("silo down")}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				host := &memoryStore{readErr: errors.New("not available")}
				reads := func() int {
					host.mu.Lock()
					defer host.mu.Unlock()
					return host.reads
				}
				cache := newShokoIndexCache()
				cache.store = func() instanceStore { return host }
				_, err := cache.get(context.Background(), "key", func(context.Context) (*shokoIndex, error) {
					time.Sleep(time.Hour + time.Minute)
					return sampleShokoIndex(time.Now()), tc.err
				})
				if !errors.Is(err, errShokoIndexPending) || reads() != 0 {
					t.Fatalf("err=%v reads=%d", err, reads())
				}
				time.Sleep(time.Hour)
				if reads() != 12 {
					t.Fatalf("%d host calls in an hour of reading", reads())
				}
				time.Sleep(24 * time.Hour)
				if reads() != 12 {
					t.Fatalf("%d host calls, some after the reading", reads())
				}
			})
		})
	}
	t.Run("no host", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
			defer cancel()
			keepPluginRunning(ctx, func() instanceStore { return nil })
		})
	})
}
