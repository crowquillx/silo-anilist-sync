package mapping

import (
	"context"
	"sort"
	"strconv"
	"strings"
)

// AniDBSource is one AniDB episode that completed AniList progress covers.
// Scope is "R" for a regular episode and "S" for a special, as in the
// dataset's anidb:<id>:<scope> descriptors.
type AniDBSource struct {
	AnimeID string
	Scope   string
	Episode int
}

// ResolveAniDB maps one AniDB episode to AniList progress. animap is read
// first: an AniList entry whose parts name the episode gets the episode's
// place in the entry as progress. An episode no entry's parts name, such as
// one of an ambiguous entry, falls back to AniBridge, and a regular episode
// AniBridge does not cover to ARM's AniDB to AniList link, as the
// Anime-Lists fallback does.
func (c Catalog) ResolveAniDB(ctx context.Context, animeID, scope string, episode int) ([]Target, error) {
	return c.resolveAniDB(ctx, aniDBTarget{ID: strings.TrimSpace(animeID), Scope: strings.ToUpper(strings.TrimSpace(scope)), Episode: episode})
}

// animapAniDB is ResolveAniDB's animap answer, or nil.
func (c Catalog) animapAniDB(aniDB aniDBTarget) []Target {
	id, err := strconv.Atoi(aniDB.ID)
	if err != nil || id < 1 {
		return nil
	}
	switch aniDB.Scope {
	case "R":
		return c.animap.resolveAniDB(id, kindRegular, aniDB.Episode)
	case "S":
		return c.animap.resolveAniDB(id, kindSpecial, aniDB.Episode)
	}
	return nil
}

// ReverseAniDB resolves completed AniList progress to the AniDB episodes it
// covers. animap's parts answer for an entry it holds them for; any other
// entry is read from AniBridge.
func (c Catalog) ReverseAniDB(anilistID, progress int) []AniDBSource {
	if anilistID < 1 || progress < 1 {
		return nil
	}
	if sources, ok := c.animap.reverseAniDB(anilistID, progress); ok {
		sortAniDBSources(sources)
		return sources
	}
	target := "anilist:" + strconv.Itoa(anilistID)
	var descriptors []string
	if c.reverse != nil {
		descriptors = c.reverse[target]
	} else {
		for descriptor, targets := range c.AniBridge {
			if _, ok := targets[target]; ok {
				descriptors = append(descriptors, descriptor)
			}
		}
	}
	seen := make(map[AniDBSource]struct{})
	var out []AniDBSource
	for _, descriptor := range descriptors {
		animeID, scope, ok := parseAniDBDescriptor(descriptor)
		if !ok {
			continue
		}
		ranges, ok := c.AniBridge[descriptor][target]
		if !ok {
			continue
		}
		for _, episode := range completedSourceEpisodes(ranges, progress) {
			source := AniDBSource{AnimeID: animeID, Scope: scope, Episode: episode}
			if _, dup := seen[source]; dup {
				continue
			}
			seen[source] = struct{}{}
			out = append(out, source)
		}
	}
	sortAniDBSources(out)
	return out
}

func sortAniDBSources(out []AniDBSource) {
	sort.Slice(out, func(i, j int) bool {
		if out[i].AnimeID != out[j].AnimeID {
			return out[i].AnimeID < out[j].AnimeID
		}
		if out[i].Scope != out[j].Scope {
			return out[i].Scope < out[j].Scope
		}
		return out[i].Episode < out[j].Episode
	})
}

// TVDBEpisode is where animap places an AniDB episode on TheTVDB, with the
// TVDB episode's own id.
type TVDBEpisode struct {
	Series, Season, Episode int
	EpisodeID               string
}

// AniDBTVDBEpisode returns animap's stated TVDB episode for an AniDB regular
// episode or special, when animap names its TVDB episode id. A placement
// resting only on Anime-Lists' default is not used.
func (c Catalog) AniDBTVDBEpisode(source AniDBSource) (TVDBEpisode, bool) {
	id, err := strconv.Atoi(strings.TrimSpace(source.AnimeID))
	if err != nil || id < 1 {
		return TVDBEpisode{}, false
	}
	kind := kindRegular
	switch strings.ToUpper(source.Scope) {
	case "R":
	case "S":
		kind = kindSpecial
	default:
		return TVDBEpisode{}, false
	}
	p, ok := c.animap.tvdbPlacement(id, kind, source.Episode)
	if !ok {
		return TVDBEpisode{}, false
	}
	return TVDBEpisode{Series: int(p.series), Season: int(p.season), Episode: int(p.episode), EpisodeID: itoa32(p.id)}, true
}

// parseAniDBDescriptor reads anidb:<id>:R or anidb:<id>:S. Other scopes, such
// as O for other episodes, are not episodes a library numbers.
func parseAniDBDescriptor(descriptor string) (string, string, bool) {
	parts := strings.Split(descriptor, ":")
	if len(parts) != 3 || parts[0] != "anidb" {
		return "", "", false
	}
	id, err := strconv.Atoi(parts[1])
	if err != nil || id < 1 {
		return "", "", false
	}
	switch parts[2] {
	case "R", "S":
		return parts[1], parts[2], true
	}
	return "", "", false
}
