package silostate

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// catalogResponseBytes caps a catalog listing page. Listings carry overviews
// and artwork links for every item, so they are larger than the item reads
// the watched check makes.
const catalogResponseBytes = 16 << 20

// maxCatalogPages bounds a paged listing, so a cursor that never ends cannot
// keep a request running.
const maxCatalogPages = 1000

const lookupPurpose = "catalog lookup"

// Series is a series in the profile's catalog with its own external IDs.
type Series struct {
	ContentID string `json:"content_id"`
	Type      string `json:"type"`
	Title     string `json:"title"`
	TmdbID    string `json:"tmdb_id"`
	TvdbID    string `json:"tvdb_id"`
	ImdbID    string `json:"imdb_id"`
}

// Episode is an episode of a series with its own external IDs, which name the
// episode rather than its series.
type Episode struct {
	ContentID     string `json:"content_id"`
	SeasonNumber  int    `json:"season_number"`
	EpisodeNumber int    `json:"episode_number"`
	TmdbID        string `json:"tmdb_id"`
	TvdbID        string `json:"tvdb_id"`
	ImdbID        string `json:"imdb_id"`
}

type page struct {
	NextCursor string `json:"next_cursor"`
	HasMore    bool   `json:"has_more"`
}

func (c *Client) validID(id string) bool {
	id = strings.TrimSpace(id)
	return id != "" && id != "." && id != ".."
}

// FileNames returns the file names of an item's versions. found is false when
// the profile has no such item.
//
// Silo shows file names only to an administrator acting as their primary
// profile, or to an account that curates metadata. For any other profile it
// leaves the names out, and FileNames reads them again as the API key
// account's primary profile. When that is not allowed either, it fails
// rather than return names that cannot tell a Shoko VFS link from an
// ordinary file.
func (c *Client) FileNames(ctx context.Context, itemID string) ([]string, bool, error) {
	if err := c.config.Validate(); err != nil {
		return nil, false, err
	}
	if !c.validID(itemID) {
		return nil, false, &Error{InvalidConfig, "Silo catalog lookup requires an exact media item ID"}
	}
	ctx, cancel := c.withRequestTimeout(ctx)
	defer cancel()
	names, found, err := c.fileNamesAs(ctx, c.config.ProfileID, itemID)
	if err != nil || !found || !anyEmpty(names) {
		return names, found, err
	}
	primary, err := c.primaryProfile(ctx)
	if err != nil {
		return nil, false, err
	}
	if primary == "" || primary == c.config.ProfileID {
		return nil, false, errFileNamesHidden
	}
	names, found, err = c.fileNamesAs(ctx, primary, itemID)
	var siloErr *Error
	if errors.As(err, &siloErr) && siloErr.Kind == PermissionDenied {
		return nil, false, errFileNamesHidden
	}
	if err != nil {
		return nil, false, err
	}
	if !found || anyEmpty(names) {
		// The primary profile cannot see the item, or Silo hides the names
		// from it too: the account is not an administrator.
		return nil, false, errFileNamesHidden
	}
	return names, true, nil
}

var errFileNamesHidden = &Error{PermissionDenied, "Silo hides file names from this API key, so Shoko VFS episodes cannot be recognised; reconnect with an API key of a Silo administrator"}

func (c *Client) fileNamesAs(ctx context.Context, profile, itemID string) ([]string, bool, error) {
	var response struct {
		Items []struct {
			FileName string `json:"file_name"`
		} `json:"items"`
	}
	status, err := c.getJSONAs(ctx, profile, "/api/v2/catalog/items/"+url.PathEscape(itemID)+"/versions", nil, &response, lookupPurpose, catalogResponseBytes)
	if err != nil {
		return nil, false, err
	}
	if status == http.StatusNotFound {
		return nil, false, nil
	}
	names := make([]string, 0, len(response.Items))
	for _, item := range response.Items {
		names = append(names, item.FileName)
	}
	return names, true, nil
}

func anyEmpty(names []string) bool {
	for _, name := range names {
		if strings.TrimSpace(name) == "" {
			return true
		}
	}
	return false
}

// Series lists every series the profile can see, each once. Silo pages by
// title, so a series renamed meanwhile can come on two pages.
func (c *Client) Series(ctx context.Context) ([]Series, error) {
	if err := c.config.Validate(); err != nil {
		return nil, err
	}
	var out []Series
	seen := make(map[string]struct{})
	cursor := ""
	for range maxCatalogPages {
		query := url.Values{"source": {"query"}, "type": {"series"}, "sort": {"title"}, "limit": {"200"}, "skip_total": {"true"}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		var response struct {
			Items []Series `json:"items"`
			Page  *page    `json:"page"`
		}
		if err := c.getPage(ctx, "/api/v2/catalog", query, &response); err != nil {
			return nil, err
		}
		for _, item := range response.Items {
			if !strings.EqualFold(strings.TrimSpace(item.Type), "series") || !c.validID(item.ContentID) {
				continue
			}
			if _, dup := seen[item.ContentID]; dup {
				continue
			}
			seen[item.ContentID] = struct{}{}
			out = append(out, item)
		}
		next, done, err := nextCursor(response.Page, cursor)
		if err != nil || done {
			return out, err
		}
		cursor = next
	}
	return nil, &Error{Permanent, "Silo catalog listing did not end"}
}

// Seasons lists a series' season numbers. found is false when the profile
// has no such series.
func (c *Client) Seasons(ctx context.Context, seriesID string) ([]int, bool, error) {
	if err := c.config.Validate(); err != nil {
		return nil, false, err
	}
	if !c.validID(seriesID) {
		return nil, false, &Error{InvalidConfig, "Silo catalog lookup requires an exact series ID"}
	}
	var response struct {
		Items []struct {
			SeasonNumber int `json:"season_number"`
		} `json:"items"`
		Page *page `json:"page"`
	}
	ctx, cancel := c.withRequestTimeout(ctx)
	defer cancel()
	status, err := c.getJSON(ctx, "/api/v2/catalog/series/"+url.PathEscape(seriesID)+"/seasons", nil, &response, lookupPurpose, catalogResponseBytes)
	if err != nil {
		return nil, false, err
	}
	if status == http.StatusNotFound {
		return nil, false, nil
	}
	if response.Page != nil && response.Page.HasMore {
		return nil, false, &Error{Permanent, "Silo season listing is unexpectedly paged"}
	}
	seasons := make([]int, 0, len(response.Items))
	for _, item := range response.Items {
		seasons = append(seasons, item.SeasonNumber)
	}
	return seasons, true, nil
}

// Episodes lists the episodes of one season of a series. found is false when
// the profile has no such season.
func (c *Client) Episodes(ctx context.Context, seriesID string, season int) ([]Episode, bool, error) {
	if err := c.config.Validate(); err != nil {
		return nil, false, err
	}
	if !c.validID(seriesID) || season < 0 {
		return nil, false, &Error{InvalidConfig, "Silo catalog lookup requires an exact series ID and season"}
	}
	path := "/api/v2/catalog/series/" + url.PathEscape(seriesID) + "/seasons/" + strconv.Itoa(season) + "/episodes"
	var out []Episode
	cursor := ""
	for range maxCatalogPages {
		var query url.Values
		if cursor != "" {
			query = url.Values{"cursor": {cursor}}
		}
		var response struct {
			Items []Episode `json:"items"`
			Page  *page     `json:"page"`
		}
		reqCtx, cancel := c.withRequestTimeout(ctx)
		status, err := c.getJSON(reqCtx, path, query, &response, lookupPurpose, catalogResponseBytes)
		cancel()
		if err != nil {
			return nil, false, err
		}
		if status == http.StatusNotFound {
			return nil, false, nil
		}
		out = append(out, response.Items...)
		next, done, err := nextCursor(response.Page, cursor)
		if err != nil {
			return nil, false, err
		}
		if done {
			return out, true, nil
		}
		cursor = next
	}
	return nil, false, &Error{Permanent, "Silo episode listing did not end"}
}

func (c *Client) getPage(ctx context.Context, path string, query url.Values, target any) error {
	ctx, cancel := c.withRequestTimeout(ctx)
	defer cancel()
	status, err := c.getJSON(ctx, path, query, target, lookupPurpose, catalogResponseBytes)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		return &Error{Permanent, "Silo catalog listing was not found; check the server URL"}
	}
	return nil
}

// nextCursor returns the cursor of the next page, or done when the listing
// has ended. A cursor that does not advance is an error, so a listing cannot
// loop.
func nextCursor(p *page, current string) (string, bool, error) {
	if p == nil || !p.HasMore {
		return "", true, nil
	}
	next := strings.TrimSpace(p.NextCursor)
	if next == "" || next == current {
		return "", false, &Error{Permanent, "Silo catalog cursor did not advance"}
	}
	return next, false, nil
}

// withRequestTimeout bounds one catalog read. A paced read also waits for its
// turn and for retries, so there only the HTTP client's timeout applies, to
// each request on its own.
func (c *Client) withRequestTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.pacer != nil {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, catalogRequestTimeout)
}
