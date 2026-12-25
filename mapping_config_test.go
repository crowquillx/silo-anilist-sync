package main

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/mapping"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestMappingConfigDefaultsToAnimap(t *testing.T) {
	entry := func(values map[string]any) []*pluginv1.ConfigEntry {
		value, err := structpb.NewStruct(values)
		if err != nil {
			t.Fatal(err)
		}
		return []*pluginv1.ConfigEntry{{Key: "provider", Value: value}}
	}
	for _, tc := range []struct {
		name    string
		entries []*pluginv1.ConfigEntry
		want    mappingConfig
	}{
		{"fresh install", nil, mappingConfig{true, mapping.DefaultAnimapURL}},
		{"other settings only", entry(map[string]any{"import_full_scan": true}), mappingConfig{true, mapping.DefaultAnimapURL}},
		{"turned off", entry(map[string]any{"animap": false}), mappingConfig{false, mapping.DefaultAnimapURL}},
		{"mirror", entry(map[string]any{"animap_url": " https://mirror.example/animap.json "}), mappingConfig{true, "https://mirror.example/animap.json"}},
		{"bad URL keeps the default", entry(map[string]any{"animap_url": "ftp://x/animap.json"}), mappingConfig{true, mapping.DefaultAnimapURL}},
	} {
		if got := readMappingConfig(tc.entries); got != tc.want {
			t.Errorf("%s: %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func TestInstalledCacheDir(t *testing.T) {
	if got := installedCacheDir("/data/plugins/dev.crowquillx.anilist-sync/0.11.0/install-abc/plugin", pluginID); got != "/data/plugins" {
		t.Fatalf("cache dir = %q", got)
	}
	if got := installedCacheDir("/usr/local/bin/plugin", pluginID); got != "" {
		t.Fatalf("cache dir outside Silo's layout = %q", got)
	}
}

func TestMappingPageRowShowsAnimapRelease(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	var notices []notice
	row := mappingPageRow(mapping.SourceStatus{
		Name: "animap", LoadedAt: now.Add(-2 * time.Hour), Entries: 16837,
		Release: "v2026.12.07", BuiltAt: now.Add(-51 * time.Hour), CheckedAt: now.Add(-2 * time.Hour),
	}, now, &notices)
	if row.Release != "v2026.12.07, built 2 days ago (2026-12-07 09:00 UTC)" || row.Entries != "16837" ||
		!strings.HasPrefix(row.Problem, "Checked for a new release 2 hours ago") || row.Warn || len(notices) != 0 {
		t.Fatalf("row = %+v, notices = %v", row, notices)
	}
	row = mappingPageRow(mapping.SourceStatus{
		Name: "animap", LastError: "download animap: HTTP 503", ErrorAt: now, RetryAt: now.Add(2 * time.Minute),
	}, now, &notices)
	if !row.Warn || !strings.Contains(row.Problem, "HTTP 503") || len(notices) != 1 || !strings.Contains(notices[0].Text, "AniBridge, Anime-Lists and ARM") {
		t.Fatalf("failed row = %+v, notices = %v", row, notices)
	}
}

// transportFunc answers a mapping client's requests.
type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// Without settings from Silo the animap check starts after 30 seconds and
// then runs hourly. Settings that arrive later do not start it a second time.
func TestAnimapCheckStartsWithoutConfigure(t *testing.T) {
	t.Setenv("SILO_PLUGIN_CACHE_DIR", t.TempDir())
	for _, configureLate := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			var asked []time.Duration
			start := time.Now()
			srv := &server{mappings: mapping.NewClient(&http.Client{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == mapping.DefaultAnimapURL {
					asked = append(asked, time.Since(start))
				}
				return nil, errors.New("connection refused")
			})})}
			srv.mappings.ConfigureAnimap(mapping.DefaultAnimapURL, "")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go srv.startAnimapWithoutConfigure(ctx)
			time.Sleep(time.Minute)
			if configureLate {
				if err := srv.configureMappings(context.Background(), nil); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(2 * time.Hour)
			synctest.Wait() // lets the race detector see that the checks are over
			want := []time.Duration{animapConfigureWait, animapConfigureWait + time.Hour, animapConfigureWait + 2*time.Hour}
			if !slices.Equal(asked, want) {
				t.Errorf("configured late = %v: animap checked after %v, want %v", configureLate, asked, want)
			}
		})
	}
}

// The animap check outlives the call that brings the settings.
func TestAnimapCheckDoesNotEndWithConfigure(t *testing.T) {
	t.Setenv("SILO_PLUGIN_CACHE_DIR", t.TempDir())
	asked := make(chan error, 1)
	srv := &server{mappings: mapping.NewClient(&http.Client{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() == mapping.DefaultAnimapURL {
			asked <- req.Context().Err()
		}
		return nil, errors.New("connection refused")
	})})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := srv.configureMappings(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := <-asked; err != nil {
		t.Fatalf("the check ran under the call's context: %v", err)
	}
}
