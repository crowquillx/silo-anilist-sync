package silostate

import (
	"context"
	"net/http"
	"net/url"
	"strings"
)

// errListingUnavailable means this server or API key has no episode listing
// that can stand in for the profile's own reads.
var errListingUnavailable = &Error{Permanent, "Silo does not offer its episode listing to this API key"}

// errLibraryOff keeps a profile from losing the series Silo still shows it.
var errLibraryOff = &Error{Permanent, "Silo's episode listing leaves out a library that is turned off"}

var errListingUnreadable = &Error{Permanent, "Silo returned an unexpected episode listing"}

// EpisodeListing reads Silo's administrator catalog listing: every episode of
// the server with its file paths, 200 to a request. It ignores the profile's
// limits, so its rows need Playable, and a series the profile cannot see must
// be left out by the caller.
type EpisodeListing struct {
	client  *Client
	primary string
	// libraries are the libraries the profile browses.
	libraries map[string]struct{}
}

// ListedEpisode is an episode of the listing with the files linked to it. A
// later episode of a multi-episode file has none.
type ListedEpisode struct {
	Episode
	SeriesID string
	Files    []ListedFile
}

// ListedFile is a file of an episode in the listing.
type ListedFile struct {
	LibraryID  string `json:"library_id"`
	Resolution string `json:"resolution"`
	Path       string `json:"file_path"`
}

// Name returns the file's name. A path that starts with a slash is not a
// Windows path, and a backslash in it is part of a name.
func (f ListedFile) Name() string {
	separators := "/"
	if !strings.HasPrefix(f.Path, "/") {
		separators = `/\`
	}
	return f.Path[strings.LastIndexAny(f.Path, separators)+1:]
}

// Playable reports whether the profile surely has the file. Silo drops files
// outside the profile's libraries, and those above its playback quality limit.
// That limit is not read: the lowest is 1080p, so only a larger file is in
// doubt.
func (l *EpisodeListing) Playable(f ListedFile) bool {
	if _, ok := l.libraries[f.LibraryID]; !ok {
		return false
	}
	switch strings.ToUpper(strings.TrimSpace(f.Resolution)) {
	case "2160P", "4320P":
		return false
	}
	return true
}

// EpisodeListing prepares the listing for the client's profile. It fails when
// Silo is too old for it, when the API key is not an administrator's, and when
// a library is turned off: the listing leaves such a library out, but Silo
// still shows its series to profiles. Silo takes these requests only from the
// account's primary profile.
func (c *Client) EpisodeListing(ctx context.Context) (*EpisodeListing, error) {
	if err := c.config.Validate(); err != nil {
		return nil, err
	}
	primary, err := c.primaryProfile(ctx)
	if err != nil {
		return nil, err
	}
	if primary == "" {
		return nil, errListingUnavailable
	}
	l := &EpisodeListing{client: c, primary: primary, libraries: make(map[string]struct{})}
	var capabilities struct {
		ItemFilePaths bool `json:"item_file_paths"`
	}
	if err := l.get(ctx, "/api/v2/admin/catalog/capabilities", nil, &capabilities); err != nil {
		return nil, err
	}
	if !capabilities.ItemFilePaths {
		return nil, errListingUnavailable
	}
	var account struct {
		ID string `json:"id"`
	}
	if err := l.get(ctx, "/api/v2/account/me", nil, &account); err != nil {
		return nil, err
	}
	if !c.validID(account.ID) {
		return nil, errListingUnreadable
	}
	var all struct {
		Items []struct {
			Enabled *bool `json:"enabled"`
		} `json:"items"`
		Page *page `json:"page"`
	}
	if err := l.get(ctx, "/api/v2/libraries", nil, &all); err != nil {
		return nil, err
	}
	if len(all.Items) == 0 || (all.Page != nil && all.Page.HasMore) {
		return nil, errListingUnreadable
	}
	for _, library := range all.Items {
		if library.Enabled == nil {
			return nil, errListingUnreadable
		}
		if !*library.Enabled {
			return nil, errLibraryOff
		}
	}
	// This answer has the account's, the profile's and any policy's library
	// limits applied, without the libraries the profile hid itself.
	var browsed struct {
		Items []struct {
			ID string `json:"id"`
		} `json:"items"`
		Page *page `json:"page"`
	}
	path := "/api/v2/admin/users/" + url.PathEscape(account.ID) + "/profiles/" + url.PathEscape(c.config.ProfileID) + "/libraries"
	if err := l.get(ctx, path, nil, &browsed); err != nil {
		return nil, err
	}
	if browsed.Page != nil && browsed.Page.HasMore {
		return nil, errListingUnreadable
	}
	for _, library := range browsed.Items {
		l.libraries[library.ID] = struct{}{}
	}
	return l, nil
}

// Each calls add with every episode of the server, holding one page at a time.
// It fails when the listing takes more than maxPages requests, or is not what
// Silo documents.
//
// Pages follow each other by content ID in byte order, so an episode that
// stays as it is appears exactly once whatever else changes meanwhile. An
// episode that is added, removed or given another ID between two pages can be
// missing; one that is out of order fails the listing.
func (l *EpisodeListing) Each(ctx context.Context, maxPages int, add func(ListedEpisode)) error {
	cursor, last := "", ""
	for range maxPages {
		query := url.Values{"type": {"episode"}, "limit": {"200"}, "include_file_paths": {"true"}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		var response struct {
			Items []struct {
				ContentID     string        `json:"content_id"`
				Type          string        `json:"type"`
				TmdbID        string        `json:"tmdb_id"`
				TvdbID        string        `json:"tvdb_id"`
				ImdbID        string        `json:"imdb_id"`
				SeriesID      string        `json:"series_id"`
				SeasonNumber  *int          `json:"season_number"`
				EpisodeNumber *int          `json:"episode_number"`
				Versions      *[]ListedFile `json:"versions"`
			} `json:"items"`
			Page *page `json:"page"`
		}
		if err := l.get(ctx, "/api/v2/admin/catalog/items", query, &response); err != nil {
			return err
		}
		if response.Page == nil {
			return errListingUnreadable
		}
		for _, item := range response.Items {
			if item.Type != "episode" || item.ContentID <= last || item.SeriesID == "" ||
				item.SeasonNumber == nil || item.EpisodeNumber == nil || item.Versions == nil {
				return errListingUnreadable
			}
			last = item.ContentID
			for _, file := range *item.Versions {
				if file.LibraryID == "" || file.Name() == "" {
					return errListingUnreadable
				}
			}
			add(ListedEpisode{
				Episode: Episode{
					ContentID: item.ContentID, SeasonNumber: *item.SeasonNumber, EpisodeNumber: *item.EpisodeNumber,
					TmdbID: item.TmdbID, TvdbID: item.TvdbID, ImdbID: item.ImdbID,
				},
				SeriesID: item.SeriesID,
				Files:    *item.Versions,
			})
		}
		next, done, err := nextCursor(response.Page, cursor)
		if err != nil || done {
			return err
		}
		cursor = next
	}
	return &Error{Permanent, "Silo episode listing is too long to be worth reading"}
}

// get reads as the account's primary profile.
func (l *EpisodeListing) get(ctx context.Context, path string, query url.Values, target any) error {
	ctx, cancel := l.client.withRequestTimeout(ctx)
	defer cancel()
	status, err := l.client.getJSONAs(ctx, l.primary, path, query, target, lookupPurpose, catalogResponseBytes)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		return errListingUnavailable
	}
	return nil
}
