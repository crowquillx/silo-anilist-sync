package anilist

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

type mediaListEntry struct {
	ID       int     `json:"id"`
	Progress int     `json:"progress"`
	Status   string  `json:"status"`
	Repeat   int     `json:"repeat"`
	Score    float64 `json:"score"`
}

const mediaFields = `episodes mediaListEntry { id progress status repeat score(format: POINT_100) }`

const mediaQuery = `query ($id: Int!) { Media(id: $id, type: ANIME) { ` + mediaFields + ` } }`

const mediaPageQuery = `query ($ids: [Int]) { Page(perPage: 50) { media(id_in: $ids, type: ANIME) { id ` + mediaFields + ` } } }`

// MaxPageMedia is the most anime AniList returns on one page.
const MaxPageMedia = 50

// MediaEntry is an anime with the user's list entry, read once. Changes are
// made to this copy and saved together with Client.SaveMediaEntry.
type MediaEntry struct {
	mediaID  int
	episodes *int
	// entry is nil while the anime is not on the list. An entry that a change
	// added has no ID.
	entry *mediaListEntry
	// changes holds the mutation variables of the fields changed.
	changes map[string]any
}

type mediaNode struct {
	ID             int             `json:"id"`
	Episodes       *int            `json:"episodes"`
	MediaListEntry *mediaListEntry `json:"mediaListEntry"`
}

func newMediaEntry(mediaID int, node mediaNode) *MediaEntry {
	return &MediaEntry{mediaID: mediaID, episodes: node.Episodes, entry: node.MediaListEntry, changes: make(map[string]any)}
}

// ReadMediaEntry reads one anime with the user's list entry.
func (c *Client) ReadMediaEntry(ctx context.Context, mediaID int) (*MediaEntry, error) {
	if c.AccessToken == "" {
		return nil, errNoToken()
	}
	var response struct {
		Data struct {
			Media mediaNode `json:"Media"`
		} `json:"data"`
	}
	if err := c.do(ctx, mediaQuery, map[string]any{"id": mediaID}, &response); err != nil {
		return nil, err
	}
	return newMediaEntry(mediaID, response.Data.Media), nil
}

// ReadMediaEntries reads up to MaxPageMedia anime with one request, which
// AniList's rate limit counts once. AniList leaves out an anime it does not
// have without an error, so that anime is missing from the result.
func (c *Client) ReadMediaEntries(ctx context.Context, mediaIDs []int) (map[int]*MediaEntry, error) {
	if c.AccessToken == "" {
		return nil, errNoToken()
	}
	if len(mediaIDs) > MaxPageMedia {
		return nil, fmt.Errorf("cannot read %d anime at once", len(mediaIDs))
	}
	var response struct {
		Data struct {
			Page struct {
				Media []mediaNode `json:"media"`
			} `json:"Page"`
		} `json:"data"`
	}
	if err := c.do(ctx, mediaPageQuery, map[string]any{"ids": mediaIDs}, &response); err != nil {
		return nil, err
	}
	entries := make(map[int]*MediaEntry, len(mediaIDs))
	for _, node := range response.Data.Page.Media {
		entries[node.ID] = newMediaEntry(node.ID, node)
	}
	return entries, nil
}

// Changed reports whether there is anything to save.
func (m *MediaEntry) Changed() bool { return len(m.changes) > 0 }

// AdvanceProgress raises the progress, never lowers it. With onlyExisting an
// anime that is not on the list stays off it. It reports whether the entry
// changed.
func (m *MediaEntry) AdvanceProgress(progress int, onlyExisting bool) (bool, error) {
	if progress < 1 || (m.entry == nil && onlyExisting) {
		return false, nil
	}
	if m.episodes != nil && *m.episodes > 0 && progress > *m.episodes {
		return false, &MismatchError{Message: fmt.Sprintf("mapped progress %d exceeds AniList episode count %d", progress, *m.episodes)}
	}
	final := m.episodes != nil && progress == *m.episodes
	if m.entry == nil {
		status := "CURRENT"
		if final {
			status = "COMPLETED"
		}
		m.entry = &mediaListEntry{Progress: progress, Status: status}
		m.changes["progress"], m.changes["status"] = progress, status
		return true, nil
	}
	if m.entry.Status == "COMPLETED" || m.entry.Progress >= progress {
		return false, nil
	}
	// Finishing a rewatch completes the entry and counts the rewatch, the
	// way AniList's own list editor does.
	if m.entry.Status == "REPEATING" && final {
		m.entry.Repeat++
		m.changes["repeat"] = m.entry.Repeat
	}
	if status := nextStatus(m.entry.Status, final); status != m.entry.Status {
		m.entry.Status = status
		m.changes["status"] = status
	}
	m.entry.Progress = progress
	m.changes["progress"] = progress
	return true, nil
}

// nextStatus is the list status after watching more of an entry. Watching a
// planned, paused or dropped anime resumes it, and the final episode
// completes it.
func nextStatus(status string, final bool) string {
	switch status {
	case "PLANNING", "PAUSED", "DROPPED", "CURRENT":
		if final {
			return "COMPLETED"
		}
		return "CURRENT"
	case "REPEATING":
		if final {
			return "COMPLETED"
		}
	}
	return status
}

// SetScore sets the score from a 1 to 10 rating. Without a list entry it adds
// the anime as completed, because Silo sends a new rating only after the
// title was watched. It reports whether the entry changed.
func (m *MediaEntry) SetScore(rating int, onlyExisting bool) (bool, error) {
	if rating < 1 || rating > 10 {
		return false, &MismatchError{Message: fmt.Sprintf("rating %d is outside 1 to 10", rating)}
	}
	if m.entry == nil {
		if onlyExisting {
			return false, nil
		}
		m.entry = &mediaListEntry{Status: "COMPLETED"}
		m.changes["status"] = "COMPLETED"
		if m.episodes != nil && *m.episodes > 0 {
			m.entry.Progress = *m.episodes
			m.changes["progress"] = *m.episodes
		}
	} else if RatingFromScore(m.entry.Score) == rating {
		return false, nil
	}
	m.entry.Score = float64(rating * 10)
	m.changes["scoreRaw"] = rating * 10
	return true, nil
}

// RemoveScore clears the score. It reports whether the entry changed.
func (m *MediaEntry) RemoveScore() bool {
	if m.entry == nil || m.entry.Score <= 0 {
		return false
	}
	m.entry.Score = 0
	m.changes["scoreRaw"] = 0
	return true
}

// SaveMediaEntry writes every change with one mutation. Only changed fields
// are sent.
func (c *Client) SaveMediaEntry(ctx context.Context, m *MediaEntry) error {
	if c.AccessToken == "" {
		return errNoToken()
	}
	key, id := "id", m.entry.ID
	if id == 0 {
		key, id = "mediaId", m.mediaID
	}
	variables := map[string]any{key: id}
	params := []string{"$" + key + ": Int!"}
	args := []string{key + ": $" + key}
	for _, field := range []struct{ name, kind string }{
		{"progress", "Int"}, {"status", "MediaListStatus"}, {"repeat", "Int"}, {"scoreRaw", "Int"},
	} {
		if value, ok := m.changes[field.name]; ok {
			variables[field.name] = value
			params = append(params, "$"+field.name+": "+field.kind+"!")
			args = append(args, field.name+": $"+field.name)
		}
	}
	mutation := "mutation (" + strings.Join(params, ", ") + ") { SaveMediaListEntry(" + strings.Join(args, ", ") + ") { id } }"
	return c.do(ctx, mutation, variables, &struct{}{})
}

func errNoToken() error {
	return &Error{Status: http.StatusUnauthorized, Message: "AniList access token is not configured", InvalidToken: true}
}
