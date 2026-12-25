package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
)

// This file keeps the export the batches replaced, one event after the other
// with a read and a write per anime, as the model batches are compared with.
// Only the mapping of events to anime and the wording of faults are shared
// with the plugin; both are the same for either kind of export.

// referenceClient is that export's AniList client.
type referenceClient struct{ transport http.RoundTripper }

type referenceMedia struct {
	Episodes       *int `json:"episodes"`
	MediaListEntry *struct {
		ID       int     `json:"id"`
		Progress int     `json:"progress"`
		Status   string  `json:"status"`
		Repeat   int     `json:"repeat"`
		Score    float64 `json:"score"`
	} `json:"mediaListEntry"`
}

func (c referenceClient) do(query string, variables map[string]any, out any) error {
	body, _ := json.Marshal(map[string]any{"query": query, "variables": variables})
	req, _ := http.NewRequest(http.MethodPost, "https://anilist.test", bytes.NewReader(body))
	resp, err := c.transport.RoundTrip(req)
	if err != nil {
		return err
	}
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		var envelope struct {
			Errors []struct {
				Message string `json:"message"`
			} `json:"errors"`
		}
		_ = json.Unmarshal(raw, &envelope)
		return &anilist.Error{Status: resp.StatusCode, Message: "AniList GraphQL: " + envelope.Errors[0].Message}
	}
	return json.Unmarshal(raw, out)
}

func (c referenceClient) media(mediaID int) (referenceMedia, error) {
	var response struct {
		Data struct {
			Media referenceMedia `json:"Media"`
		} `json:"data"`
	}
	err := c.do("query ($id: Int!) { Media(id: $id) }", map[string]any{"id": mediaID}, &response)
	return response.Data.Media, err
}

func (c referenceClient) save(variables map[string]any) error {
	return c.do("mutation { SaveMediaListEntry }", variables, &struct{}{})
}

func (c referenceClient) advanceProgress(mediaID, progress int, onlyExisting bool) (bool, error) {
	if progress < 1 {
		return false, nil
	}
	media, err := c.media(mediaID)
	if err != nil {
		return false, err
	}
	entry, episodes := media.MediaListEntry, media.Episodes
	if entry == nil && onlyExisting {
		return false, nil
	}
	if episodes != nil && *episodes > 0 && progress > *episodes {
		return false, &anilist.MismatchError{Message: fmt.Sprintf("mapped progress %d exceeds AniList episode count %d", progress, *episodes)}
	}
	final := episodes != nil && progress == *episodes
	if entry == nil {
		status := "CURRENT"
		if final {
			status = "COMPLETED"
		}
		return true, c.save(map[string]any{"mediaId": mediaID, "progress": progress, "status": status})
	}
	if entry.Status == "COMPLETED" || entry.Progress >= progress {
		return false, nil
	}
	variables := map[string]any{"id": entry.ID, "progress": progress}
	status := entry.Status
	switch status {
	case "PLANNING", "PAUSED", "DROPPED", "CURRENT":
		status = "CURRENT"
		if final {
			status = "COMPLETED"
		}
	case "REPEATING":
		if final {
			status = "COMPLETED"
		}
	}
	if status != entry.Status {
		variables["status"] = status
	}
	if entry.Status == "REPEATING" && final {
		variables["repeat"] = entry.Repeat + 1
	}
	return true, c.save(variables)
}

func (c referenceClient) setScore(mediaID, rating int, onlyExisting bool) (bool, error) {
	media, err := c.media(mediaID)
	if err != nil {
		return false, err
	}
	entry := media.MediaListEntry
	if entry == nil {
		if onlyExisting {
			return false, nil
		}
		variables := map[string]any{"mediaId": mediaID, "status": "COMPLETED", "scoreRaw": rating * 10}
		if media.Episodes != nil && *media.Episodes > 0 {
			variables["progress"] = *media.Episodes
		}
		return true, c.save(variables)
	}
	current := 0
	if entry.Score > 0 {
		current = min(10, max(1, int(math.Floor(entry.Score/10+0.5))))
	}
	if current == rating {
		return false, nil
	}
	return true, c.save(map[string]any{"id": entry.ID, "scoreRaw": rating * 10})
}

func (c referenceClient) removeScore(mediaID int) (bool, error) {
	media, err := c.media(mediaID)
	if err != nil || media.MediaListEntry == nil || media.MediaListEntry.Score <= 0 {
		return false, err
	}
	return true, c.save(map[string]any{"id": media.MediaListEntry.ID, "scoreRaw": 0})
}

// sequential exports the events one after the other, without a failing
// AniList, and returns each event's result as send does.
func (c batchCase) sequential(t *testing.T, srv *server, fake *batchAniList) map[string]string {
	t.Helper()
	dataset, err := srv.mappings.Dataset(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	client := referenceClient{fake}
	results := make(map[string]string)
	for _, event := range c.events {
		result := &pluginv1.WatchSyncApplyResult{EventId: event.GetEventId()}
		targets, failed := mappedEventTargets(t.Context(), dataset, event, result, nil)
		if failed != nil {
			t.Fatalf("every random event maps, got %v", failed)
		}
		rating := isRating(event)
		applied := !rating && !c.onlyExisting
		for _, id := range slices.Sorted(maps.Keys(targets)) {
			var changed bool
			switch event.GetOperation() {
			case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING:
				changed, err = client.setScore(id, int(event.GetRating()), c.onlyExisting)
			case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING:
				changed, err = client.removeScore(id)
			default:
				changed, err = client.advanceProgress(id, targets[id], c.onlyExisting)
			}
			if err != nil {
				break
			}
			applied = applied || changed
		}
		switch {
		case err != nil:
			result = applyErrorResult(event.GetEventId(), err)
		case applied:
			result.Status = statusApplied
		default:
			result.Status = statusNoChange
		}
		results[event.GetEventId()] = describeResult(result)
	}
	return results
}

func describeResult(result *pluginv1.WatchSyncApplyResult) string {
	return strings.Join([]string{result.GetStatus().String(), result.GetFault().GetCode().String(), result.GetFault().GetSafeMessage()}, " ")
}
