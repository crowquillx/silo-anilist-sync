package main

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"strings"

	"github.com/crowquillx/silo-anilist-sync/silostate"
)

const (
	// shokoListingMinSeries is the smallest catalog worth the listing, which
	// takes at least six requests. Reading a series takes at least three.
	shokoListingMinSeries = 10
	// shokoListingPagesPerSeries bounds the listing's length. It covers the
	// whole server, so for a profile that sees little of a large one its own
	// reads are cheaper. A listing given up has cost less than those.
	shokoListingPagesPerSeries = 2
)

// listedCatalog is a shokoCatalog that answers from Silo's administrator
// listing where that listing proves what the profile's own reads would say,
// and reads as the profile otherwise. The listing knows no profile, so it is
// trusted only for a series the profile's own listing shows and in two cases:
//
//   - Ordinary: no file of the series is a VFS link, and the episode the
//     index samples has a file. Whatever part of those files the profile has,
//     none can make it a VFS show.
//   - VFS: every file of every episode is a VFS link with a place, an
//     episode's files agree on it, and the profile surely has one of them.
//     Then Silo neither hides an episode for its quality nor folds it into
//     another's file, and the part of its files the profile has gives the
//     same link as all of them.
//
// A row that is missing because the catalog changed during the listing cannot
// turn a VFS show into an ordinary one: each row left of it is a link, and a
// series without rows is read as the profile.
type listedCatalog struct {
	*silostate.Client
	// series holds the VFS shows the listing answers for.
	series map[string]*listedSeries
	// rows are their episodes in content ID order.
	rows []listedRow
}

type listedRow struct {
	silostate.Episode
	// link is the part of the file name that the index reads, or "" when the
	// listing does not answer for the episode's series.
	link string
}

type listedSeries struct {
	// first is the lowest episode without a link, the one the index would
	// sample in a series without any, and firstHasFile whether it has a file.
	first        silostate.Episode
	firstHasFile bool
	ordinary     bool
	// rows are the linked episodes' positions in listedCatalog.rows.
	rows []int32
	// unsure is set when only the profile's own reads can tell.
	unsure bool
}

// Series lists the profile's series that may be VFS shows. It leaves out those
// the listing shows to be ordinary, which the index would skip after reading
// their first episode.
func (c *listedCatalog) Series(ctx context.Context) ([]silostate.Series, error) {
	series, err := c.Client.Series(ctx)
	if err != nil || len(series) < shokoListingMinSeries {
		return series, err
	}
	if err := c.load(ctx, series); err != nil {
		slog.Info("reading the Shoko episode index series by series", "reason", err)
		c.series, c.rows = nil, nil
		return series, nil
	}
	return slices.DeleteFunc(series, func(item silostate.Series) bool {
		listed := c.series[item.ContentID]
		ordinary := listed.ordinary && !listed.unsure && len(listed.rows) == 0 && listed.firstHasFile
		if ordinary || !c.isVFS(listed) {
			c.drop(item.ContentID)
		}
		return ordinary
	}), nil
}

// drop leaves a series to the profile's own reads. That includes the episodes
// whose own files are in order: another episode's file may hold them too.
func (c *listedCatalog) drop(seriesID string) {
	for _, row := range c.series[seriesID].rows {
		c.rows[row].link = ""
	}
	delete(c.series, seriesID)
}

func (c *listedCatalog) load(ctx context.Context, series []silostate.Series) error {
	listing, err := c.Client.EpisodeListing(ctx)
	if err != nil {
		return err
	}
	c.series = make(map[string]*listedSeries, len(series))
	for _, item := range series {
		c.series[item.ContentID] = &listedSeries{}
	}
	return listing.Each(ctx, shokoListingPagesPerSeries*len(series), func(episode silostate.ListedEpisode) {
		if listed := c.series[episode.SeriesID]; listed != nil && episode.SeasonNumber >= 0 {
			c.add(listed, listing, episode)
		}
	})
}

func (c *listedCatalog) add(listed *listedSeries, listing *silostate.EpisodeListing, episode silostate.ListedEpisode) {
	names := make([]string, len(episode.Files))
	marked, playable := false, false
	for i, file := range episode.Files {
		names[i] = file.Name()
		marked = marked || shokoAniDBAnimeMarker.MatchString(names[i])
		playable = playable || listing.Playable(file)
	}
	switch {
	case !marked:
		if !listed.ordinary || compareSampled(episode.Episode, listed.first) < 0 {
			listed.first, listed.firstHasFile = episode.Episode, len(names) > 0
		}
		listed.ordinary = true
	case playable && shokoLink(names).placed:
		listed.rows = append(listed.rows, int32(len(c.rows)))
		// The match reads like the whole name. Cloned, it does not keep the
		// path in memory.
		c.rows = append(c.rows, listedRow{episode.Episode, strings.Clone(shokoLinkPosition.FindString(names[0]))})
	default:
		listed.unsure = true
	}
}

// compareSampled orders episodes as the index samples them: regular seasons
// first, then specials.
func compareSampled(a, b silostate.Episode) int {
	if (a.SeasonNumber == 0) != (b.SeasonNumber == 0) {
		return cmp.Compare(b.SeasonNumber, a.SeasonNumber)
	}
	return cmp.Or(cmp.Compare(a.SeasonNumber, b.SeasonNumber), cmp.Compare(a.EpisodeNumber, b.EpisodeNumber))
}

// isVFS reports whether the listing answers for a VFS show, and puts its
// episodes in order. Two episodes at one place mean the show was renumbered
// during the listing.
func (c *listedCatalog) isVFS(listed *listedSeries) bool {
	if listed.unsure || listed.ordinary || len(listed.rows) == 0 {
		return false
	}
	place := func(a, b int32) int {
		x, y := c.rows[a], c.rows[b]
		return cmp.Or(cmp.Compare(x.SeasonNumber, y.SeasonNumber), cmp.Compare(x.EpisodeNumber, y.EpisodeNumber))
	}
	slices.SortFunc(listed.rows, place)
	for i := 1; i < len(listed.rows); i++ {
		if place(listed.rows[i-1], listed.rows[i]) == 0 {
			return false
		}
	}
	return true
}

func (c *listedCatalog) Seasons(ctx context.Context, seriesID string) ([]int, bool, error) {
	listed := c.series[seriesID]
	if listed == nil {
		return c.Client.Seasons(ctx, seriesID)
	}
	var seasons []int
	for _, row := range listed.rows {
		if season := c.rows[row].SeasonNumber; len(seasons) == 0 || seasons[len(seasons)-1] != season {
			seasons = append(seasons, season)
		}
	}
	return seasons, true, nil
}

func (c *listedCatalog) Episodes(ctx context.Context, seriesID string, season int) ([]silostate.Episode, bool, error) {
	listed := c.series[seriesID]
	if listed == nil {
		return c.Client.Episodes(ctx, seriesID, season)
	}
	var episodes []silostate.Episode
	for _, row := range listed.rows {
		if c.rows[row].SeasonNumber == season {
			episodes = append(episodes, c.rows[row].Episode)
		}
	}
	return episodes, true, nil
}

func (c *listedCatalog) FileNames(ctx context.Context, itemID string) ([]string, bool, error) {
	row, found := slices.BinarySearchFunc(c.rows, itemID, func(row listedRow, id string) int { return strings.Compare(row.ContentID, id) })
	if !found || c.rows[row].link == "" {
		return c.Client.FileNames(ctx, itemID)
	}
	return []string{c.rows[row].link}, true, nil
}
