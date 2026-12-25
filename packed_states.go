package main

import (
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
	"github.com/crowquillx/silo-anilist-sync/mapping"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// packedStates holds the remote states of a list in a small form: a long
// list expands to tens of thousands of states, and one protobuf message with
// its own ID map for each takes about 700 bytes. The messages are built for
// one page at a time instead. It is not changed once built.
type packedStates struct {
	entries []anilist.ListEntry
	states  []packedState
	// ids holds the states' external IDs. Neighbouring states with the same
	// IDs, such as one show's episodes, share them.
	ids []packedID
	// animes holds the AniDB anime the Shoko VFS states name.
	animes []packedAnime
}

type packedState struct {
	entry int32 // index into entries
	// season is the season number, or for a Shoko VFS episode the index
	// into animes.
	season  int32
	episode int32
	firstID int32 // index into ids
	idCount uint8
	kind    packedKind
}

type packedKind uint8

const (
	packedEpisode packedKind = iota
	packedMovie
	packedMovieRating
	packedShokoEpisode
)

type packedID struct {
	provider, id string
}

type packedAnime struct {
	anime, scope string
}

func (p *packedStates) len() int {
	return len(p.states)
}

// add appends a state with its external IDs.
func (p *packedStates) add(state packedState, externalIDs map[string]string) {
	if last := len(p.states) - 1; last >= 0 && p.sameIDs(p.states[last], externalIDs) {
		state.firstID, state.idCount = p.states[last].firstID, p.states[last].idCount
	} else {
		state.firstID, state.idCount = int32(len(p.ids)), uint8(len(externalIDs))
		for provider, id := range externalIDs {
			p.ids = append(p.ids, packedID{provider, id})
		}
	}
	p.states = append(p.states, state)
}

// addSource appends the watched state, or the movie rating, of a mapped
// source of a list entry.
func (p *packedStates) addSource(entry int, source mapping.MediaSource, rating bool) {
	state := packedState{entry: int32(entry)}
	switch {
	case rating:
		state.kind = packedMovieRating
	case source.Movie:
		state.kind = packedMovie
	default:
		state.season, state.episode = int32(source.Season), int32(source.Episode)
	}
	p.add(state, source.ExternalIDs)
}

// addShoko appends the state of the VFS episode with an AniDB source.
func (p *packedStates) addShoko(entry int, source shokoAniDBKey, externalIDs map[string]string) {
	anime := packedAnime{source.anime, source.scope}
	if last := len(p.animes) - 1; last < 0 || p.animes[last] != anime {
		p.animes = append(p.animes, anime)
	}
	p.add(packedState{
		entry: int32(entry), season: int32(len(p.animes) - 1), episode: int32(source.number), kind: packedShokoEpisode,
	}, externalIDs)
}

func (p *packedStates) stateIDs(state packedState) []packedID {
	return p.ids[state.firstID:][:state.idCount]
}

func (p *packedStates) sameIDs(state packedState, externalIDs map[string]string) bool {
	if int(state.idCount) != len(externalIDs) {
		return false
	}
	for _, id := range p.stateIDs(state) {
		if other, ok := externalIDs[id.provider]; !ok || other != id.id {
			return false
		}
	}
	return true
}

// page builds the messages of the states from start up to end. They share
// nothing with the cache, so a caller may change them.
func (p *packedStates) page(start, end int) []*pluginv1.WatchSyncRemoteState {
	if start >= end {
		return nil
	}
	items := make([]*pluginv1.WatchSyncRemoteState, 0, end-start)
	for _, state := range p.states[start:end] {
		items = append(items, p.message(state))
	}
	return items
}

func (p *packedStates) message(state packedState) *pluginv1.WatchSyncRemoteState {
	entry := &p.entries[state.entry]
	var updatedAt *timestamppb.Timestamp
	if entry.UpdatedAt > 0 {
		updatedAt = timestamppb.New(time.Unix(int64(entry.UpdatedAt), 0).UTC())
	}
	message := &pluginv1.WatchSyncRemoteState{}
	if state.kind == packedMovieRating {
		message.Rating = &pluginv1.WatchSyncRemoteRatingState{Rating: int32(anilist.RatingFromScore(entry.Score)), RatedAt: updatedAt}
	} else {
		// Silo's host silently drops watched states without a timestamp, so
		// surface AniList's entry-level update time as the last play. AniList
		// has no per-episode dates; this is when the user last marked progress.
		message.Watched = &pluginv1.WatchSyncRemoteWatchedState{PlayCount: 1, LastWatchedAt: updatedAt}
	}
	ids := p.stateIDs(state)
	externalIDs := make(map[string]string, len(ids)+1)
	for _, id := range ids {
		externalIDs[id.provider] = id.id
	}
	key := "anilist:" + strconv.Itoa(entry.ID)
	title := entry.PreferredTitle()
	if state.kind == packedShokoEpisode {
		// A VFS episode is named only by its own external IDs and has no
		// episode number, so Silo matches that episode or nothing: it cannot
		// fall back to the show's IDs and the group's season numbering.
		source := p.animes[state.season]
		message.ProviderItemKey = key + ":anidb:" + source.anime + ":" + strings.ToLower(source.scope) + strconv.Itoa(int(state.episode))
		message.Media = &pluginv1.WatchSyncMedia{
			MediaType:   pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE,
			Title:       title,
			SeriesTitle: title,
			ExternalIds: externalIDs,
		}
		return message
	}
	externalIDs["anilist"] = strconv.Itoa(entry.Media.ID)
	media := &pluginv1.WatchSyncMedia{Title: title, Year: int32(entry.Media.StartDate.Year)}
	message.Media = media
	if state.kind != packedEpisode {
		media.MediaType = pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE
		media.ExternalIds = externalIDs
		message.ProviderItemKey = key + ":movie"
		return message
	}
	media.MediaType = pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE
	media.SeriesTitle = title
	media.SeriesYear = media.Year
	media.SeriesExternalIds = externalIDs
	media.SeasonNumber = state.season
	media.EpisodeNumber = state.episode
	message.ProviderItemKey = key + ":s" + strconv.Itoa(int(state.season)) + ":e" + strconv.Itoa(int(state.episode))
	return message
}
