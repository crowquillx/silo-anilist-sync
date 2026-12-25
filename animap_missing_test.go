package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/mapping"
)

// Show 100 is AniList 10 by TVDB, and show 9 is AniList 99 by TMDB.
const missingAnimapMappings = mappingTransport(`{"$meta":{"schema_version":"3.0.0"},` +
	`"tvdb_show:100:s1":{"anilist:10":{"1-12":"1-12"}},"tmdb_show:9:s1":{"anilist:99":{"1-12":"1-12"}}}`)

// missingAnimap serves missingAnimapMappings and an ARM that knows nothing.
// animap's host is down.
type missingAnimap struct{}

func (missingAnimap) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasPrefix(req.URL.String(), mapping.DefaultARMURL) {
		return jsonResponse(req, http.StatusOK, nil), nil
	}
	return missingAnimapMappings.RoundTrip(req)
}

// saveAnimap saves a copy of animap that places TVDB show 700 only, for a
// client to read at its start.
func saveAnimap(t *testing.T, dir string) {
	t.Helper()
	body := `{"version":2,"generated_at":"2026-12-07T09:10:22Z","sources":{},"attribution":{"license":"ODbL-1.0"},"anime":[` +
		`{"anidb_id":70,"tvdb_id":700,"last":{"regular":12},"episodes":[{"kind":"regular","start":1,"end":1,"tvdb":[{"season":1,"episode":1,"episode_ids":[7001]}]}]}],` +
		`"entries":[{"anilist_id":77,"ids":{"anidb":[70]},"parts":[{"anidb_id":70,"kind":"regular"}]}]}`
	for name, data := range map[string]string{
		"animap.json":      body,
		"animap.meta.json": fmt.Sprintf(`{"tag":"v2026.12.07","sha256":"%x"}`, sha256.Sum256([]byte(body))),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// What no source places is given up on only once animap could have placed it.
func TestUnplacedPlayWaitsForAnimapsFirstLoad(t *testing.T) {
	unplaced := showEvent("unplaced", 700, 1)
	disagreeing := showEvent("disagreeing", 100, 3)
	disagreeing.Media.SeriesExternalIds["tmdb"] = "9"
	rating := movieRatingEvent("rating", "701", pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING, 8)
	placed := showEvent("placed", 100, 3)
	tmdbShow := showEvent("animap has no TMDB shows", 0, 1)
	tmdbShow.Media.SeriesExternalIds = map[string]string{"tmdb": "8"}
	events := []*pluginv1.WatchSyncEvent{unplaced, disagreeing, rating, placed, tmdbShow}

	for _, tc := range []struct {
		name   string
		client func(t *testing.T) *mapping.Client
		want   []pluginv1.WatchSyncApplyStatus
	}{
		{"off", func(*testing.T) *mapping.Client {
			return mapping.NewClient(&http.Client{Transport: missingAnimap{}})
		}, []pluginv1.WatchSyncApplyStatus{statusRejected, statusRejected, statusRejected, statusApplied, statusRejected}},
		{"not loaded yet", func(*testing.T) *mapping.Client {
			client := mapping.NewClient(&http.Client{Transport: missingAnimap{}})
			client.ConfigureAnimap(mapping.DefaultAnimapURL, "")
			return client
		}, []pluginv1.WatchSyncApplyStatus{statusRetry, statusRetry, statusRetry, statusApplied, statusRejected}},
		{"host down since the first start", func(*testing.T) *mapping.Client {
			client := mapping.NewClient(&http.Client{Transport: missingAnimap{}})
			client.ConfigureAnimap(mapping.DefaultAnimapURL, "")
			client.WarmAnimap(context.Background())
			return client
		}, []pluginv1.WatchSyncApplyStatus{statusRetry, statusRetry, statusRetry, statusApplied, statusRejected}},
		{"loaded, host down since", func(t *testing.T) *mapping.Client {
			dir := t.TempDir()
			saveAnimap(t, dir)
			client := mapping.NewClient(&http.Client{Transport: missingAnimap{}})
			client.ConfigureAnimap(mapping.DefaultAnimapURL, dir)
			client.WarmAnimap(context.Background())
			return client
		}, []pluginv1.WatchSyncApplyStatus{statusApplied, statusRejected, statusRejected, statusApplied, statusRejected}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			onSimulatedTime(t, func(t *testing.T) {
				srv := newBatchServer(&batchAniList{episodes: map[int]int{10: 12, 77: 12}, list: map[int]*listedAnime{}})
				srv.mappings = tc.client(t)
				response := applyBatch(t, srv, context.Background(), events...)
				wantStatuses(t, response, tc.want...)
				for i, result := range response.GetResults() {
					// Silo counts a temporary fault of one event as one of
					// its five attempts, and a rate limit as none.
					if tc.want[i] == statusRetry && result.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY {
						t.Errorf("%s: %v", events[i].GetEventId(), result)
					}
				}

				dataset, err := srv.mappings.Dataset(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				for number, final := range map[int32]bool{5: tc.want[0] != statusRetry, 1401: true} { // S00E1401 is no AniDB episode
					season := int32(1)
					if number == 1401 {
						season = 0
					}
					_, result := planEvent(context.Background(), dataset, finishedEpisode("vfs", "item", season, number), watchBehavior{}, false,
						func(context.Context, string) (shokoEpisode, error) { return shokoEpisode{anime: "99"}, nil })
					if (result.GetStatus() == statusRejected) != final {
						t.Errorf("VFS episode %d: %v", number, result)
					}
				}
			})
		})
	}
}
