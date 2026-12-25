package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	sdkruntime "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtime"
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
			logged := captureLog(t)
			failure := errors.New("read again")
			if index, err := cache.get(context.Background(), "key", func(context.Context) (*shokoIndex, error) { return nil, failure }); index != nil || err != failure {
				t.Fatalf("index=%v err=%v", index, err)
			}
			// Only a damaged file is worth a warning, without naming the
			// connection.
			normal := name == "missing" || name == "other version" || name == "future" || name == "expired" || name == "no build time"
			if (logged.Len() == 0) != normal || strings.Contains(logged.String(), hex.EncodeToString([]byte("key"))) {
				t.Fatalf("logged %q", logged)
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

// captureLog collects what the test logs.
func captureLog(t *testing.T) *bytes.Buffer {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &logged
}

func TestUnreadableSavedShokoIndexIsLoggedWithoutItsPath(t *testing.T) {
	dir := t.TempDir()
	// A directory in the file's place cannot be read as a file.
	if err := os.Mkdir(shokoIndexPath(dir, "key"), 0o700); err != nil {
		t.Fatal(err)
	}
	logged := captureLog(t)
	cache := newShokoIndexCache()
	cache.dir = dir
	if index, err := cache.get(context.Background(), "key", func(context.Context) (*shokoIndex, error) { return nil, errors.New("read again") }); index != nil || err == nil {
		t.Fatalf("index=%v err=%v", index, err)
	}
	if !strings.Contains(logged.String(), "could not be used") || strings.Contains(logged.String(), dir) || strings.Contains(logged.String(), hex.EncodeToString([]byte("key"))) {
		t.Fatalf("logged %q", logged)
	}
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

func TestPruningAtStartKeepsFreshIndexes(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	write := func(path string, age time.Duration) {
		t.Helper()
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
	old := filepath.Join(dir, shokoIndexFilePrefix+"old.json")
	unfinished := filepath.Join(dir, shokoIndexFilePrefix+"new.tmp")
	write(old, shokoIndexUsable)
	write(unfinished, time.Minute)
	if err := saveShokoIndex(dir, "other", sampleShokoIndex(now), now); err != nil {
		t.Fatal(err)
	}
	write(old, shokoIndexUsable)
	pruneShokoIndexes(dir, now)
	if _, err := os.Stat(old); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the old file is still there: %v", err)
	}
	if _, err := os.Stat(unfinished); err != nil {
		t.Error(err)
	}
	if _, err := loadShokoIndex(dir, "other", now); err != nil {
		t.Error(err)
	}
	// Without a state directory, the working directory is left alone.
	t.Chdir(dir)
	write(old, shokoIndexUsable)
	pruneShokoIndexes("", now)
	if _, err := os.Stat(old); err != nil {
		t.Error(err)
	}
}

// The test runs itself again as the plugin, to go through main.
func TestStartPrunesOldIndexes(t *testing.T) {
	if os.Getenv("TEST_RUN_PLUGIN") != "" {
		// Well before the plugin first downloads mappings.
		time.AfterFunc(10*time.Second, func() { os.Exit(1) })
		main()
		return
	}
	cache := t.TempDir()
	dir := filepath.Join(cache, "plugin-state", pluginID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(dir, shokoIndexFilePrefix+"old.json")
	if err := os.WriteFile(old, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	expired := time.Now().Add(-shokoIndexUsable)
	if err := os.Chtimes(old, expired, expired); err != nil {
		t.Fatal(err)
	}
	plugin := exec.Command(os.Args[0], "-test.run=^TestStartPrunesOldIndexes$")
	plugin.Env = append(os.Environ(), "TEST_RUN_PLUGIN=1", "SILO_PLUGIN_CACHE_DIR="+cache,
		"PLUGIN_UNIX_SOCKET_DIR="+cache, sdkruntime.MagicCookieKey+"="+sdkruntime.MagicCookieValue)
	if err := plugin.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- plugin.Wait() }()
	for {
		if _, err := os.Stat(old); errors.Is(err, os.ErrNotExist) {
			break
		}
		select {
		case err := <-exited:
			t.Fatalf("the plugin ended (%v) and left the old index", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	_ = plugin.Process.Kill()
	<-exited
}

// Pruning must not find a file old, and remove it after a save replaced it.
func TestSavingAndPruningTakeTurns(t *testing.T) {
	now := time.Now()
	for name, run := range map[string]func(dir string) error{
		"save":  func(dir string) error { return saveShokoIndex(dir, "key", sampleShokoIndex(now), now) },
		"prune": func(dir string) error { pruneShokoIndexes(dir, now); return nil },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := shokoIndexPath(dir, "key")
			if err := os.WriteFile(path, []byte("expired"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, now.Add(-shokoIndexUsable), now.Add(-shokoIndexUsable)); err != nil {
				t.Fatal(err)
			}
			shokoFilesMu.Lock()
			done := make(chan error, 1)
			go func() { done <- run(dir) }()
			time.Sleep(20 * time.Millisecond)
			data, err := os.ReadFile(path)
			shokoFilesMu.Unlock()
			if err != nil || string(data) != "expired" {
				t.Errorf("changed out of turn: %q, err=%v", data, err)
			}
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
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
