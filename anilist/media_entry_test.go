package anilist

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The methods below apply one change with a read and a write, the shape the
// tests in client_test.go check.

func (c *Client) changeEntry(ctx context.Context, mediaID int, change func(*MediaEntry) (bool, error)) (bool, error) {
	entry, err := c.ReadMediaEntry(ctx, mediaID)
	if err != nil {
		return false, err
	}
	changed, err := change(entry)
	if err != nil || !changed {
		return false, err
	}
	return true, c.SaveMediaEntry(ctx, entry)
}

func (c *Client) AdvanceProgress(ctx context.Context, mediaID, progress int) error {
	_, err := c.changeEntry(ctx, mediaID, func(m *MediaEntry) (bool, error) { return m.AdvanceProgress(progress, false) })
	return err
}

func (c *Client) AdvanceProgressIfExisting(ctx context.Context, mediaID, progress int) (bool, error) {
	return c.changeEntry(ctx, mediaID, func(m *MediaEntry) (bool, error) { return m.AdvanceProgress(progress, true) })
}

func (c *Client) SetScore(ctx context.Context, mediaID, rating int, onlyExisting bool) (bool, error) {
	return c.changeEntry(ctx, mediaID, func(m *MediaEntry) (bool, error) { return m.SetScore(rating, onlyExisting) })
}

func (c *Client) RemoveScore(ctx context.Context, mediaID int) (bool, error) {
	return c.changeEntry(ctx, mediaID, func(m *MediaEntry) (bool, error) { return m.RemoveScore(), nil })
}

func TestReadMediaEntriesUsesOnePageAndLeavesOutMissingAnime(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		var body struct {
			Query     string
			Variables map[string]any
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		ids, _ := body.Variables["ids"].([]any)
		if len(ids) != 3 || strings.Count(body.Query, "media(") != 1 || !strings.Contains(body.Query, "id_in: $ids, type: ANIME") {
			t.Errorf("request = %+v", body)
		}
		_, _ = w.Write([]byte(`{"data":{"Page":{"media":[` +
			`{"id":2,"episodes":12,"mediaListEntry":{"id":20,"progress":4,"status":"CURRENT","repeat":0,"score":70}},` +
			`{"id":1,"episodes":null,"mediaListEntry":null}]}}}`))
	}))
	defer server.Close()
	client := NewClient("token", server.Client())
	client.Endpoint = server.URL
	entries, err := client.ReadMediaEntries(context.Background(), []int{1, 2, 3})
	if err != nil || len(entries) != 2 || entries[3] != nil || requests != 1 {
		t.Fatalf("entries = %v, err = %v, requests = %d", entries, err, requests)
	}
	if entries[1].entry != nil || entries[1].episodes != nil || entries[2].entry.ID != 20 || entries[2].entry.Progress != 4 || *entries[2].episodes != 12 {
		t.Fatalf("entries = %+v, %+v", entries[1], entries[2])
	}
}

func TestChangesToOneEntryAreSavedTogether(t *testing.T) {
	for _, test := range []struct {
		name  string
		entry map[string]any
		want  map[string]any
	}{
		{"new entry", nil, map[string]any{"mediaId": 1.0, "progress": 12.0, "status": "COMPLETED", "scoreRaw": 80.0}},
		{"rewatch counts once", map[string]any{"id": 77, "progress": 9, "status": "REPEATING", "repeat": 1},
			map[string]any{"id": 77.0, "progress": 12.0, "status": "COMPLETED", "repeat": 2.0, "scoreRaw": 80.0}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var mutation map[string]any
			client := entryServer(t, 12, test.entry, &mutation)
			entry, err := client.ReadMediaEntry(context.Background(), 1)
			if err != nil {
				t.Fatal(err)
			}
			for _, progress := range []int{10, 12, 11, 12} {
				if _, err := entry.AdvanceProgress(progress, false); err != nil {
					t.Fatal(err)
				}
			}
			if changed, err := entry.SetScore(8, false); err != nil || !changed {
				t.Fatalf("changed = %v, err = %v", changed, err)
			}
			if err := client.SaveMediaEntry(context.Background(), entry); err != nil {
				t.Fatal(err)
			}
			if len(mutation) != len(test.want) {
				t.Fatalf("mutation variables = %#v", mutation)
			}
			for name, want := range test.want {
				if mutation[name] != want {
					t.Fatalf("mutation variables = %#v, want %#v", mutation, test.want)
				}
			}
		})
	}
}
