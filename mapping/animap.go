package mapping

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"time"
)

// animap (https://github.com/cplieger/animap) publishes animap.json, a
// weekly, validated mapping of AniDB episodes to AniList entries, TheTVDB
// episodes with their TVDB episode ids, and TMDB movies. This file reads
// version 2 of that format into a compact index: the raw document is
// streamed row by row and never held in memory, and only what the lookups
// below need is kept.

// Episode kinds, in the order the file sorts runs by.
const (
	kindRegular uint8 = iota
	kindSpecial
	kindCredit
	kindPromotion
	kindParody
	kindOther
	animapKinds
)

var animapKindNames = [animapKinds]string{"regular", "special", "credit", "promotion", "parody", "other"}

func animapKind(name string) (uint8, bool) {
	for i, known := range animapKindNames {
		if name == known {
			return uint8(i), true
		}
	}
	return 0, false
}

// TVDB statements of a run.
const (
	tvdbUnstated uint8 = iota // the run has no tvdb member
	tvdbNowhere               // "tvdb": []
	tvdbLands                 // one or more targets
)

// animapMaxNumber bounds episode numbers, seasons and counts, as the format
// does; animapMaxRows bounds each table.
const (
	animapMaxNumber = 1 << 20
	animapMaxRows   = 1 << 17
)

type animapIndex struct {
	anime   map[int32]*animapAnime
	entries map[int32]*animapEntry
	// byAniDB lists the AniList entries whose parts name an AniDB anime.
	byAniDB map[int32][]int32
	// bySeries lists the AniDB anime with a stated placement on a TVDB
	// series, and byMovie those with episodes that are a TMDB movie.
	bySeries map[int32][]int32
	byMovie  map[int32][]int32

	generatedAt time.Time
	episodes    int // AniDB episodes the runs cover
}

type animapAnime struct {
	tvdb   int32
	listed bool
	last   [animapKinds]int32
	runs   []animapRun
}

type animapRun struct {
	kind       uint8
	tvdb       uint8
	start, end int32
	targets    []animapTarget
	movies     []int32
}

type animapTarget struct {
	series, season, episode int32
	isDefault               bool
	// ids holds one TVDB episode id per episode of the run, or is nil.
	ids []int32
}

type animapEntry struct {
	// movie marks an entry of type MOVIE. AniList counts a film as one
	// episode, while animap lists a film AniDB splits into parts as one
	// entry episode per part, so the whole entry is read as one episode,
	// as a combined part is.
	movie bool
	parts []animapPart
}

type animapPart struct {
	anidb      int32
	kind       uint8
	ranged     bool
	combined   bool
	start, end int32
}

// The raw shapes decoded one row at a time.

type animapRawAnime struct {
	AniDBID        int64            `json:"anidb_id"`
	TVDBID         int64            `json:"tvdb_id"`
	Last           map[string]int64 `json:"last"`
	EpisodesListed bool             `json:"episodes_listed"`
	Episodes       []animapRawRun   `json:"episodes"`
}

type animapRawRun struct {
	Kind            string             `json:"kind"`
	Start           int64              `json:"start"`
	End             int64              `json:"end"`
	AniDBEpisodeIDs []int64            `json:"anidb_episode_ids"`
	TVDB            *[]animapRawTarget `json:"tvdb"`
	TMDBMovies      []int64            `json:"tmdb_movies"`
}

type animapRawTarget struct {
	Series     int64   `json:"series"`
	Season     *int64  `json:"season"`
	Episode    int64   `json:"episode"`
	EpisodeIDs []int64 `json:"episode_ids"`
	Default    bool    `json:"default"`
}

type animapRawEntry struct {
	AniListID int64  `json:"anilist_id"`
	Type      string `json:"type"`
	IDs       struct {
		AniDB []int64 `json:"anidb"`
	} `json:"ids"`
	Parts []animapRawPart `json:"parts"`
}

type animapRawPart struct {
	AniDBID  int64  `json:"anidb_id"`
	Kind     string `json:"kind"`
	Start    *int64 `json:"start"`
	End      *int64 `json:"end"`
	Combined bool   `json:"combined"`
}

var errAnimapInvalid = errors.New("invalid animap document")

func animapInvalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errAnimapInvalid, fmt.Sprintf(format, args...))
}

// parseAnimap streams an animap.json document into an index, checking the
// rules the lookups rely on. Any broken rule refuses the whole document, so
// the caller keeps its last good copy.
func parseAnimap(r io.Reader) (*animapIndex, error) {
	dec := json.NewDecoder(r)
	if err := expectDelim(dec, '{'); err != nil {
		return nil, err
	}
	key, err := objectKey(dec)
	if err != nil {
		return nil, err
	}
	if key != "version" {
		return nil, animapInvalid("the first member is %q, not version", key)
	}
	var version int
	if err := dec.Decode(&version); err != nil {
		return nil, animapInvalid("version: %v", err)
	}
	if version != 2 {
		return nil, fmt.Errorf("unsupported animap version %d", version)
	}
	x := &animapIndex{
		anime: make(map[int32]*animapAnime), entries: make(map[int32]*animapEntry),
		byAniDB: make(map[int32][]int32), bySeries: make(map[int32][]int32), byMovie: make(map[int32][]int32),
	}
	seen := make(map[string]bool)
	for dec.More() {
		key, err := objectKey(dec)
		if err != nil {
			return nil, err
		}
		if seen[key] || key == "version" {
			return nil, animapInvalid("member %q repeated", key)
		}
		seen[key] = true
		switch key {
		case "generated_at":
			var value string
			if err := dec.Decode(&value); err != nil {
				return nil, animapInvalid("generated_at: %v", err)
			}
			if x.generatedAt, err = time.Parse(time.RFC3339, value); err != nil {
				return nil, animapInvalid("generated_at %q", value)
			}
		case "sources":
			var sources map[string]json.RawMessage
			if err := dec.Decode(&sources); err != nil {
				return nil, animapInvalid("sources: %v", err)
			}
			for _, retired := range []string{"anime_offline_database", "anime_lists", "anidb_mirror", "overlay"} {
				if _, ok := sources[retired]; ok {
					return nil, fmt.Errorf("unsupported animap version: an earlier version 2 shape")
				}
			}
		case "attribution":
			var attribution struct {
				License string `json:"license"`
			}
			if err := dec.Decode(&attribution); err != nil {
				return nil, animapInvalid("attribution: %v", err)
			}
			if attribution.License != "ODbL-1.0" {
				return nil, animapInvalid("licence %q", attribution.License)
			}
		case "anime":
			if seen["entries"] {
				return nil, animapInvalid("anime after entries")
			}
			if err := x.readAnime(dec); err != nil {
				return nil, err
			}
		case "entries":
			if !seen["anime"] {
				return nil, animapInvalid("entries before anime")
			}
			if err := x.readEntries(dec); err != nil {
				return nil, err
			}
		default:
			var skip json.RawMessage
			if err := dec.Decode(&skip); err != nil {
				return nil, animapInvalid("%s: %v", key, err)
			}
		}
	}
	if err := expectDelim(dec, '}'); err != nil {
		return nil, err
	}
	if !seen["anime"] || !seen["entries"] || !seen["generated_at"] {
		return nil, animapInvalid("anime, entries or generated_at missing")
	}
	return x, nil
}

func expectDelim(dec *json.Decoder, want json.Delim) error {
	token, err := dec.Token()
	if err != nil {
		return animapInvalid("%v", err)
	}
	if delim, ok := token.(json.Delim); !ok || delim != want {
		return animapInvalid("expected %q", want)
	}
	return nil
}

func objectKey(dec *json.Decoder) (string, error) {
	token, err := dec.Token()
	if err != nil {
		return "", animapInvalid("%v", err)
	}
	key, ok := token.(string)
	if !ok {
		return "", animapInvalid("expected an object key")
	}
	return key, nil
}

func validNumber(n int64) bool { return n >= 1 && n <= animapMaxNumber }

func (x *animapIndex) readAnime(dec *json.Decoder) error {
	if err := expectDelim(dec, '['); err != nil {
		return err
	}
	var previous int64
	for dec.More() {
		var raw animapRawAnime
		if err := dec.Decode(&raw); err != nil {
			return animapInvalid("anime row after AniDB %d: %v", previous, err)
		}
		if raw.AniDBID <= previous || raw.AniDBID > 1<<31-1 {
			return animapInvalid("anime row %d out of order", raw.AniDBID)
		}
		previous = raw.AniDBID
		if len(x.anime) >= animapMaxRows {
			return animapInvalid("more than %d anime rows", animapMaxRows)
		}
		anime, err := x.compactAnime(raw)
		if err != nil {
			return animapInvalid("AniDB %d: %v", raw.AniDBID, err)
		}
		x.anime[int32(raw.AniDBID)] = anime
	}
	return expectDelim(dec, ']')
}

func (x *animapIndex) compactAnime(raw animapRawAnime) (*animapAnime, error) {
	if raw.TVDBID < 0 || raw.TVDBID > 1<<31-1 {
		return nil, fmt.Errorf("tvdb_id %d", raw.TVDBID)
	}
	anime := &animapAnime{tvdb: int32(raw.TVDBID), listed: raw.EpisodesListed}
	for name, last := range raw.Last {
		kind, ok := animapKind(name)
		if !ok {
			continue // a kind this reader does not know
		}
		if !validNumber(last) {
			return nil, fmt.Errorf("last %s %d", name, last)
		}
		anime.last[kind] = int32(last)
	}
	anime.runs = make([]animapRun, 0, len(raw.Episodes))
	seriesSeen := make(map[int32]bool)
	moviesSeen := make(map[int32]bool)
	for i, rawRun := range raw.Episodes {
		kind, ok := animapKind(rawRun.Kind)
		if !ok {
			return nil, fmt.Errorf("run %d kind %q", i, rawRun.Kind)
		}
		if !validNumber(rawRun.Start) || !validNumber(rawRun.End) || rawRun.Start > rawRun.End {
			return nil, fmt.Errorf("run %d range %d-%d", i, rawRun.Start, rawRun.End)
		}
		count := int(rawRun.End - rawRun.Start + 1)
		if rawRun.AniDBEpisodeIDs != nil && len(rawRun.AniDBEpisodeIDs) != count {
			return nil, fmt.Errorf("run %d lists %d AniDB episode ids for %d episodes", i, len(rawRun.AniDBEpisodeIDs), count)
		}
		if i > 0 {
			prev := anime.runs[i-1]
			if prev.kind > kind || prev.kind == kind && int64(prev.end) >= rawRun.Start {
				return nil, fmt.Errorf("run %d out of order", i)
			}
		}
		run := animapRun{kind: kind, start: int32(rawRun.Start), end: int32(rawRun.End)}
		if rawRun.TVDB != nil {
			run.tvdb = tvdbNowhere
			if len(*rawRun.TVDB) > 0 {
				run.tvdb = tvdbLands
			} else if anime.tvdb == 0 {
				return nil, fmt.Errorf("run %d lands nowhere on a row with no tvdb_id", i)
			}
			for _, rawTarget := range *rawRun.TVDB {
				target, err := compactTarget(rawTarget, anime.tvdb, count)
				if err != nil {
					return nil, fmt.Errorf("run %d: %w", i, err)
				}
				run.targets = append(run.targets, target)
				if !target.isDefault && !seriesSeen[target.series] {
					seriesSeen[target.series] = true
					x.bySeries[target.series] = append(x.bySeries[target.series], int32(raw.AniDBID))
				}
			}
		}
		for _, movie := range rawRun.TMDBMovies {
			if movie < 1 || movie > 1<<31-1 {
				return nil, fmt.Errorf("run %d TMDB movie %d", i, movie)
			}
			run.movies = append(run.movies, int32(movie))
			if !moviesSeen[int32(movie)] {
				moviesSeen[int32(movie)] = true
				x.byMovie[int32(movie)] = append(x.byMovie[int32(movie)], int32(raw.AniDBID))
			}
		}
		if rawRun.TMDBMovies != nil && len(rawRun.TMDBMovies) == 0 {
			return nil, fmt.Errorf("run %d has an empty tmdb_movies", i)
		}
		x.episodes += count
		anime.runs = append(anime.runs, run)
	}
	return anime, nil
}

func compactTarget(raw animapRawTarget, rowSeries int32, count int) (animapTarget, error) {
	if raw.Season == nil || *raw.Season < 0 || *raw.Season > animapMaxNumber || !validNumber(raw.Episode) || raw.Episode+int64(count)-1 > animapMaxNumber {
		return animapTarget{}, fmt.Errorf("target season or episode out of range")
	}
	if raw.Series < 0 || raw.Series > 1<<31-1 || raw.Series == int64(rowSeries) && raw.Series != 0 {
		return animapTarget{}, fmt.Errorf("target series %d", raw.Series)
	}
	series := int32(raw.Series)
	if series == 0 {
		series = rowSeries
	}
	if series == 0 {
		return animapTarget{}, fmt.Errorf("target without series on a row with no tvdb_id")
	}
	target := animapTarget{series: series, season: int32(*raw.Season), episode: int32(raw.Episode), isDefault: raw.Default}
	if raw.EpisodeIDs != nil {
		if len(raw.EpisodeIDs) != count {
			return animapTarget{}, fmt.Errorf("%d TVDB episode ids for %d episodes", len(raw.EpisodeIDs), count)
		}
		target.ids = make([]int32, count)
		for i, id := range raw.EpisodeIDs {
			if id < 1 || id > 1<<31-1 {
				return animapTarget{}, fmt.Errorf("TVDB episode id %d", id)
			}
			target.ids[i] = int32(id)
		}
	}
	return target, nil
}

func (x *animapIndex) readEntries(dec *json.Decoder) error {
	if err := expectDelim(dec, '['); err != nil {
		return err
	}
	var previous int64
	for dec.More() {
		var raw animapRawEntry
		if err := dec.Decode(&raw); err != nil {
			return animapInvalid("entry after AniList %d: %v", previous, err)
		}
		if raw.AniListID <= previous || raw.AniListID > 1<<31-1 {
			return animapInvalid("entry %d out of order", raw.AniListID)
		}
		previous = raw.AniListID
		if len(x.entries) >= animapMaxRows {
			return animapInvalid("more than %d entries", animapMaxRows)
		}
		if len(raw.Parts) == 0 {
			// Ambiguous or unknown: the entry says nothing to map by.
			continue
		}
		entry := &animapEntry{movie: raw.Type == "MOVIE", parts: make([]animapPart, 0, len(raw.Parts))}
		named := make(map[int32]bool)
		for i, rawPart := range raw.Parts {
			part, err := x.compactPart(rawPart)
			if err != nil {
				return animapInvalid("AniList %d part %d: %v", raw.AniListID, i, err)
			}
			entry.parts = append(entry.parts, part)
			if !named[part.anidb] {
				named[part.anidb] = true
				x.byAniDB[part.anidb] = append(x.byAniDB[part.anidb], int32(raw.AniListID))
			}
		}
		x.entries[int32(raw.AniListID)] = entry
	}
	return expectDelim(dec, ']')
}

func (x *animapIndex) compactPart(raw animapRawPart) (animapPart, error) {
	anime := x.anime[int32(raw.AniDBID)]
	if raw.AniDBID < 1 || raw.AniDBID > 1<<31-1 || anime == nil {
		return animapPart{}, fmt.Errorf("names AniDB %d, which has no row", raw.AniDBID)
	}
	kind, ok := animapKind(raw.Kind)
	if !ok {
		return animapPart{}, fmt.Errorf("kind %q", raw.Kind)
	}
	part := animapPart{anidb: int32(raw.AniDBID), kind: kind, combined: raw.Combined}
	if (raw.Start == nil) != (raw.End == nil) {
		return animapPart{}, fmt.Errorf("start without end")
	}
	if raw.Start != nil {
		if !validNumber(*raw.Start) || *raw.Start > *raw.End || *raw.End > int64(anime.last[kind]) {
			return animapPart{}, fmt.Errorf("range %d-%d", *raw.Start, *raw.End)
		}
		part.ranged, part.start, part.end = true, int32(*raw.Start), int32(*raw.End)
	}
	if part.combined && (part.ranged || kind != kindRegular) {
		return animapPart{}, fmt.Errorf("a combined part must be regular with no range")
	}
	return part, nil
}

// partRange is the kind and the numbers a part names: a combined part every
// regular episode, and a part with no range 1 to the kind's last.
func (x *animapIndex) partRange(part animapPart) (kind uint8, from, to int) {
	anime := x.anime[part.anidb]
	switch {
	case anime == nil:
		return part.kind, 1, 0
	case part.combined:
		return kindRegular, 1, int(anime.last[kindRegular])
	case part.ranged:
		return part.kind, int(part.start), int(part.end)
	}
	return part.kind, 1, int(anime.last[part.kind])
}

// resolveAniDB maps one AniDB episode to the AniList entries whose parts
// name it, with its place in each entry as progress. A combined part is one
// entry episode, reached with its last regular episode.
func (x *animapIndex) resolveAniDB(anidb int, kind uint8, n int) []Target {
	if x == nil || n < 1 {
		return nil
	}
	var out []Target
	for _, anilist := range x.byAniDB[int32(anidb)] {
		entry := x.entries[anilist]
		if entry.movie {
			// The film is watched with its last part.
			if last, ok := x.lastEpisode(entry); ok && last == (animapRef{int32(anidb), kind, int32(n)}) {
				out = append(out, Target{AniListID: int(anilist), Episode: 1})
			}
			continue
		}
		position := 0
		for _, part := range entry.parts {
			k, from, to := x.partRange(part)
			if to < from {
				continue
			}
			if part.combined {
				position++
				if int(part.anidb) == anidb && kind == kindRegular && n == to {
					out = append(out, Target{AniListID: int(anilist), Episode: position})
				}
				continue
			}
			if int(part.anidb) == anidb && k == kind && n >= from && n <= to {
				out = append(out, Target{AniListID: int(anilist), Episode: position + n - from + 1})
			}
			position += to - from + 1
		}
	}
	return out
}

// lastEpisode is the last AniDB episode an entry's parts name.
func (x *animapIndex) lastEpisode(entry *animapEntry) (animapRef, bool) {
	for i := len(entry.parts) - 1; i >= 0; i-- {
		k, from, to := x.partRange(entry.parts[i])
		if to >= from {
			return animapRef{entry.parts[i].anidb, k, int32(to)}, true
		}
	}
	return animapRef{}, false
}

// animapRef is one AniDB episode.
type animapRef struct {
	anidb int32
	kind  uint8
	n     int32
}

// entryEpisodes calls fn with each AniDB episode of the entry's first
// progress episodes. ok is false for an entry animap holds no parts for.
func (x *animapIndex) entryEpisodes(anilist, progress int, fn func(animapRef)) bool {
	if x == nil {
		return false
	}
	entry := x.entries[int32(anilist)]
	if entry == nil {
		return false
	}
	if entry.movie && progress >= 1 {
		progress = animapMaxNumber * animapMaxRows // the film is one episode
	}
	position := 0
	for _, part := range entry.parts {
		if position >= progress {
			break
		}
		k, from, to := x.partRange(part)
		if to < from {
			continue
		}
		if part.combined {
			position++
			for n := from; n <= to; n++ {
				fn(animapRef{part.anidb, k, int32(n)})
			}
			continue
		}
		for n := from; n <= to && position < progress; n++ {
			position++
			fn(animapRef{part.anidb, k, int32(n)})
		}
	}
	return true
}

// allEntryEpisodes is entryEpisodes over the whole entry.
func (x *animapIndex) allEntryEpisodes(anilist int, fn func(animapRef)) bool {
	return x.entryEpisodes(anilist, animapMaxNumber*animapMaxRows, fn)
}

// covering is the run of a kind covering n, or nil.
func (a *animapAnime) covering(kind uint8, n int32) *animapRun {
	i := sort.Search(len(a.runs), func(i int) bool {
		r := a.runs[i]
		return r.kind > kind || r.kind == kind && r.start > n
	})
	if i == 0 {
		return nil
	}
	r := &a.runs[i-1]
	if r.kind != kind || n > r.end {
		return nil
	}
	return r
}

// placement is where an AniDB episode lands on TheTVDB.
type placement struct {
	series, season, episode int32
	id                      int32
	isDefault               bool
}

// statement applies animap's reading rule to one AniDB episode. It returns
// tvdbLands with the placements, tvdbNowhere when the episode lands nowhere
// on TheTVDB (or is not on it), and tvdbUnstated when the file states
// nothing, including for an anime it has no row for.
func (x *animapIndex) statement(ref animapRef) (uint8, []placement) {
	anime := x.anime[ref.anidb]
	if anime == nil {
		return tvdbUnstated, nil
	}
	run := anime.covering(ref.kind, ref.n)
	switch {
	case run == nil && !anime.listed && ref.n > anime.last[ref.kind]:
		return tvdbUnstated, nil
	case anime.tvdb == 0 && (run == nil || run.tvdb == tvdbUnstated):
		return tvdbNowhere, nil // not on TheTVDB
	case run == nil:
		return tvdbNowhere, nil
	case run.tvdb != tvdbLands:
		return run.tvdb, nil
	}
	offset := ref.n - run.start
	out := make([]placement, 0, len(run.targets))
	for _, target := range run.targets {
		p := placement{series: target.series, season: target.season, episode: target.episode + offset, isDefault: target.isDefault}
		if target.ids != nil {
			p.id = target.ids[offset]
		}
		out = append(out, p)
	}
	return tvdbLands, out
}

// movies are the TMDB movies an AniDB episode is.
func (x *animapIndex) movies(ref animapRef) []int32 {
	anime := x.anime[ref.anidb]
	if anime == nil {
		return nil
	}
	if run := anime.covering(ref.kind, ref.n); run != nil {
		return run.movies
	}
	return nil
}

// resolveTVDB maps a TVDB episode to AniList progress through every AniDB
// episode with a stated (not default) placement on it.
func (x *animapIndex) resolveTVDB(series, season, episode int) []Target {
	if x == nil || series < 1 || season < 0 || episode < 1 {
		return nil
	}
	var refs []animapRef
	for _, anidb := range x.bySeries[int32(series)] {
		anime := x.anime[anidb]
		for _, run := range anime.runs {
			if run.tvdb != tvdbLands {
				continue
			}
			for _, target := range run.targets {
				if target.isDefault || int(target.series) != series || int(target.season) != season {
					continue
				}
				offset := episode - int(target.episode)
				if offset >= 0 && offset <= int(run.end-run.start) {
					refs = append(refs, animapRef{anidb, run.kind, run.start + int32(offset)})
				}
			}
		}
	}
	return x.resolveRefs(refs)
}

// resolveMovie maps a TMDB movie to AniList progress through every AniDB
// episode that is it.
func (x *animapIndex) resolveMovie(tmdb int) []Target {
	if x == nil || tmdb < 1 {
		return nil
	}
	var refs []animapRef
	for _, anidb := range x.byMovie[int32(tmdb)] {
		for _, run := range x.anime[anidb].runs {
			for _, movie := range run.movies {
				if int(movie) != tmdb {
					continue
				}
				for n := run.start; n <= run.end; n++ {
					refs = append(refs, animapRef{anidb, run.kind, n})
				}
			}
		}
	}
	return x.resolveRefs(refs)
}

// resolveRefs maps AniDB episodes watched together to the furthest
// progress they reach in each AniList entry.
func (x *animapIndex) resolveRefs(refs []animapRef) []Target {
	progress := make(map[int]int)
	for _, ref := range refs {
		for _, target := range x.resolveAniDB(int(ref.anidb), ref.kind, int(ref.n)) {
			progress[target.AniListID] = max(progress[target.AniListID], target.Episode)
		}
	}
	if len(progress) == 0 {
		return nil
	}
	out := make([]Target, 0, len(progress))
	for id, episode := range progress {
		out = append(out, Target{AniListID: id, Episode: episode})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AniListID < out[j].AniListID })
	return out
}

// animapReverse is what animap says of completed AniList progress.
type animapReverse struct {
	// stated are TVDB episodes with a stated placement, and the entry's
	// TMDB movie.
	stated []MediaSource
	// defaults are TVDB episodes placed only by Anime-Lists' default.
	defaults []MediaSource
	// unstated is set when an episode has no stated placement or
	// non-placement, so another source may know more.
	unstated bool
}

// reverse expands completed progress into TVDB episodes and the entry's
// TMDB movie. ok is false for an entry animap holds no parts for.
func (x *animapIndex) reverse(anilist, progress int) (animapReverse, bool) {
	var out animapReverse
	if x == nil || progress < 1 {
		return out, false
	}
	seen := make(map[[3]int32]bool)
	ok := x.entryEpisodes(anilist, progress, func(ref animapRef) {
		state, placements := x.statement(ref)
		if state == tvdbUnstated {
			out.unstated = true
			return
		}
		stated := false
		for _, p := range placements {
			if !p.isDefault {
				stated = true
			}
		}
		if state == tvdbLands && !stated {
			out.unstated = true
		}
		for _, p := range placements {
			key := [3]int32{p.series, p.season, p.episode}
			if stated && p.isDefault || seen[key] {
				continue // a default beside a stated placement adds nothing
			}
			seen[key] = true
			source := MediaSource{Season: int(p.season), Episode: int(p.episode), ExternalIDs: map[string]string{"tvdb": itoa32(p.series)}}
			if p.isDefault {
				out.defaults = append(out.defaults, source)
			} else {
				out.stated = append(out.stated, source)
			}
		}
	})
	if !ok {
		return out, false
	}
	if movie := x.entryMovie(anilist); movie > 0 {
		out.stated = append(out.stated, MediaSource{Movie: true, ExternalIDs: map[string]string{"tmdb": itoa32(movie)}})
	}
	sortMediaSources(out.stated)
	sortMediaSources(out.defaults)
	return out, true
}

// entryMovie is the TMDB movie every episode of an entry is, or 0. Several
// ids on one run are records of one work, so the first stands for it.
func (x *animapIndex) entryMovie(anilist int) int32 {
	var first []int32
	agree, found := true, false
	x.allEntryEpisodes(anilist, func(ref animapRef) {
		movies := x.movies(ref)
		if !found {
			first, found = movies, true
		}
		if len(movies) == 0 || !equalInt32(movies, first) {
			agree = false
		}
	})
	if !found || !agree || len(first) == 0 {
		return 0
	}
	return first[0]
}

func equalInt32(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sortMediaSources(sources []MediaSource) {
	sort.Slice(sources, func(i, j int) bool {
		a, b := sources[i], sources[j]
		if a.Movie != b.Movie {
			return !a.Movie
		}
		if a.ExternalIDs["tvdb"] != b.ExternalIDs["tvdb"] {
			return a.ExternalIDs["tvdb"] < b.ExternalIDs["tvdb"]
		}
		if a.Season != b.Season {
			return a.Season < b.Season
		}
		return a.Episode < b.Episode
	})
}

// reverseAniDB lists the AniDB regular episodes and specials completed
// progress covers. ok is false for an entry animap holds no parts for.
func (x *animapIndex) reverseAniDB(anilist, progress int) ([]AniDBSource, bool) {
	if x == nil || progress < 1 {
		return nil, false
	}
	var out []AniDBSource
	seen := make(map[animapRef]bool)
	ok := x.entryEpisodes(anilist, progress, func(ref animapRef) {
		scope := ""
		switch ref.kind {
		case kindRegular:
			scope = "R"
		case kindSpecial:
			scope = "S"
		default:
			return // credits and other extras are not episodes a library numbers
		}
		if seen[ref] {
			return
		}
		seen[ref] = true
		out = append(out, AniDBSource{AnimeID: itoa32(ref.anidb), Scope: scope, Episode: int(ref.n)})
	})
	return out, ok
}

// tvdbPlacement is the first stated placement of an AniDB episode that
// names its TVDB episode id.
func (x *animapIndex) tvdbPlacement(anidb int, kind uint8, n int) (placement, bool) {
	if x == nil || n < 1 {
		return placement{}, false
	}
	state, placements := x.statement(animapRef{int32(anidb), kind, int32(n)})
	if state != tvdbLands {
		return placement{}, false
	}
	for _, p := range placements {
		if !p.isDefault && p.id > 0 {
			return p, true
		}
	}
	return placement{}, false
}

func itoa32(v int32) string {
	return strconv.Itoa(int(v))
}

// WithAnimap returns the catalog with an animap.json document read into it,
// as a verified download is. Tests and tools use it with a file at hand.
func (c Catalog) WithAnimap(r io.Reader) (Catalog, error) {
	index, err := parseAnimap(r)
	if err != nil {
		return c, err
	}
	c.animap = index
	return c, nil
}
