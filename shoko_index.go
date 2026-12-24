package main

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/silostate"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// shokoIndexFresh is how long an index is used without reading Silo
	// again, and shokoIndexUsable how long an older one still serves imports
	// while a new one is read in the background.
	shokoIndexFresh  = 6 * time.Hour
	shokoIndexUsable = 24 * time.Hour
	// shokoIndexBuildTimeout bounds one reading of a profile's catalog. At
	// the 10 requests a second that readings with a standard API key keep to,
	// it is enough for 180,000 requests. 2,000 series take about 7,800 (13
	// minutes) when most are ordinary, 21,000 (35 minutes) when most are VFS
	// shows, and 158,000 (4.4 hours) when Silo also numbers those another way
	// and hides file names from the profile. It stays under shokoIndexFresh,
	// so a reading ends before the next is due.
	shokoIndexBuildTimeout = 5 * time.Hour
	// shokoIndexRetry is how long a failed reading waits before the next.
	shokoIndexRetry = 5 * time.Minute
	// shokoIndexWait is the longest an import waits for a reading to finish
	// before it asks Silo to come back.
	shokoIndexWait = 30 * time.Second
	// shokoIndexWorkers is how many series are read at once.
	shokoIndexWorkers = 4
	// maxShokoIndexes bounds the connections whose index is kept.
	maxShokoIndexes = 8
)

// siloReadBackoff is the wait before a failed request of a reading is sent
// again. It doubles each time, 15 seconds in all, so an import that waits for
// the first reading still gets the reason when Silo cannot be reached. Tests
// shorten it.
var siloReadBackoff = time.Second

// errShokoIndexPending means the profile's Shoko VFS shows are still being
// read. The import is retried shortly instead of emitting states that could
// land on the wrong VFS episode.
var errShokoIndexPending = errors.New("reading the profile's Shoko episodes in Silo; the import continues on the next sync")

// shokoIndex describes a profile's Shoko VFS shows: the external IDs of the
// shows, so TVDB, TMDB and IMDb states never land on their group numbering,
// and each AniDB episode's Silo episode with its own external IDs.
type shokoIndex struct {
	builtAt time.Time
	shows   map[string]map[string]struct{}
	// episodes maps AniDB anime, scope and number to a Silo episode. A
	// number two episodes claim maps to nil.
	episodes map[shokoAniDBKey]*shokoIndexedEpisode
	// animes are the AniDB anime with an episode in a VFS show.
	animes map[string]struct{}
}

type shokoAniDBKey struct {
	anime  string
	scope  string
	number int
}

type shokoIndexedEpisode struct {
	contentID string
	ids       map[string]string
}

func newShokoIndex() *shokoIndex {
	return &shokoIndex{shows: make(map[string]map[string]struct{}), episodes: make(map[shokoAniDBKey]*shokoIndexedEpisode), animes: make(map[string]struct{})}
}

// hasAnime reports whether an AniDB anime has an episode in a VFS show.
func (x *shokoIndex) hasAnime(anime string) bool {
	if x == nil {
		return false
	}
	_, ok := x.animes[anime]
	return ok
}

// isShow reports whether any of a show's external IDs belongs to a VFS show.
func (x *shokoIndex) isShow(ids map[string]string) bool {
	if x == nil {
		return false
	}
	for provider, id := range ids {
		if _, ok := x.shows[provider][strings.TrimSpace(id)]; ok && strings.TrimSpace(id) != "" {
			return true
		}
	}
	return false
}

// episode returns the Silo episode of an AniDB episode, if exactly one has it.
func (x *shokoIndex) episode(anime, scope string, number int) (*shokoIndexedEpisode, bool) {
	if x == nil {
		return nil, false
	}
	episode := x.episodes[shokoAniDBKey{anime, scope, number}]
	return episode, episode != nil
}

func (x *shokoIndex) addShow(series silostate.Series) {
	for provider, id := range map[string]string{"tvdb": series.TvdbID, "tmdb": series.TmdbID, "imdb": series.ImdbID} {
		if id = strings.TrimSpace(id); id == "" {
			continue
		}
		if x.shows[provider] == nil {
			x.shows[provider] = make(map[string]struct{})
		}
		x.shows[provider][id] = struct{}{}
	}
}

func (x *shokoIndex) addEpisode(anime, scope string, number int, episode silostate.Episode) {
	x.animes[anime] = struct{}{}
	key := shokoAniDBKey{anime, scope, number}
	if existing, claimed := x.episodes[key]; claimed {
		if existing != nil && existing.contentID != episode.ContentID {
			x.episodes[key] = nil
		}
		return
	}
	ids := make(map[string]string, 3)
	for provider, id := range map[string]string{"tvdb": episode.TvdbID, "tmdb": episode.TmdbID, "imdb": episode.ImdbID} {
		if id = strings.TrimSpace(id); id != "" {
			ids[provider] = id
		}
	}
	x.episodes[key] = &shokoIndexedEpisode{contentID: episode.ContentID, ids: ids}
}

// shokoCatalog is the part of the Silo client the index reads.
type shokoCatalog interface {
	Series(ctx context.Context) ([]silostate.Series, error)
	Seasons(ctx context.Context, seriesID string) ([]int, bool, error)
	Episodes(ctx context.Context, seriesID string, season int) ([]silostate.Episode, bool, error)
	FileNames(ctx context.Context, itemID string) ([]string, bool, error)
}

// buildShokoIndex reads the profile's series and finds its VFS shows. Each
// regular season of a VFS show is one AniDB anime, which one episode's files
// name. A series whose first sampled season is not a VFS link is left after
// that sample. A VFS show Silo numbers in another episode order than its
// links is read episode by episode. Any failed read fails the whole index, so
// a partial one never lets a VFS show through.
func buildShokoIndex(ctx context.Context, catalog shokoCatalog, now time.Time) (*shokoIndex, error) {
	series, err := catalog.Series(ctx)
	if err != nil {
		return nil, err
	}
	index := newShokoIndex()
	index.builtAt = now
	var mu sync.Mutex
	work := make(chan silostate.Series)
	errs := make(chan error, shokoIndexWorkers)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	for range shokoIndexWorkers {
		wg.Go(func() {
			for item := range work {
				if err := indexShokoSeries(ctx, catalog, item, index, &mu); err != nil {
					errs <- err
					cancel()
					return
				}
			}
		})
	}
feed:
	for _, item := range series {
		select {
		case work <- item:
		case <-ctx.Done():
			break feed
		}
	}
	close(work)
	wg.Wait()
	select {
	case err := <-errs:
		return nil, err
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return index, nil
}

// shokoSeason is a regular season of a VFS show with the anime its links name.
type shokoSeason struct {
	anime    string
	episodes []silostate.Episode
}

// shokoPlaced is a Silo episode placed at its AniDB anime, scope and number.
type shokoPlaced struct {
	anime   string
	scope   string
	number  int
	episode silostate.Episode
}

// shokoLinkMatches reports whether an episode's links place it where Silo
// does. Silo numbers a VFS show like its links unless an admin, or the
// library, chose another episode order for it.
func shokoLinkMatches(link shokoEpisode, episode silostate.Episode) bool {
	return link.placed && link.season == episode.SeasonNumber && link.number == episode.EpisodeNumber
}

func indexShokoSeries(ctx context.Context, catalog shokoCatalog, series silostate.Series, index *shokoIndex, mu *sync.Mutex) error {
	seasons, found, err := catalog.Seasons(ctx, series.ContentID)
	if err != nil || !found {
		return err
	}
	sort.Ints(seasons)
	regular := make(map[int]shokoSeason)
	vfs, sampled, renumbered := false, false, false
	var specials, all []silostate.Episode
	for _, season := range seasons {
		if season < 0 {
			continue
		}
		episodes, found, err := catalog.Episodes(ctx, series.ContentID, season)
		if err != nil {
			return err
		}
		if !found || len(episodes) == 0 {
			continue
		}
		all = append(all, episodes...)
		if season == 0 {
			specials = episodes
			continue
		}
		link, err := readShokoLink(ctx, catalog, episodes[0])
		if err != nil {
			return err
		}
		anime := link.anime
		if anime == "" && !vfs && !sampled {
			// The first regular season is not a VFS link: an ordinary show.
			return nil
		}
		sampled = true
		if anime == "" {
			continue
		}
		vfs = true
		regular[season] = shokoSeason{anime: anime, episodes: episodes}
		if renumbered {
			continue
		}
		if !shokoLinkMatches(link, episodes[0]) {
			renumbered = true
			continue
		}
		if len(episodes) > 1 {
			// The season's last episode shows a season Silo merged from
			// several, or numbers it shifted.
			last, err := readShokoLink(ctx, catalog, episodes[len(episodes)-1])
			if err != nil {
				return err
			}
			if last.anime != "" && (last.anime != anime || !shokoLinkMatches(last, episodes[len(episodes)-1])) {
				renumbered = true
			}
		}
	}
	if !vfs && len(specials) > 0 && !sampled {
		// A show of extras only is a VFS show when its first extra is a link.
		link, err := readShokoLink(ctx, catalog, specials[0])
		if err != nil {
			return err
		}
		vfs = link.anime != ""
		renumbered = vfs && !shokoLinkMatches(link, specials[0])
	}
	if !vfs {
		return nil
	}
	var placed []shokoPlaced
	if renumbered {
		placed, err = placeShokoLinks(ctx, catalog, all)
	} else {
		placed, err = placeShokoNumbers(ctx, catalog, regular, specials)
	}
	if err != nil {
		return err
	}
	mu.Lock()
	defer mu.Unlock()
	index.addShow(series)
	for _, p := range placed {
		index.addEpisode(p.anime, p.scope, p.number, p.episode)
	}
	return nil
}

// readShokoLink reads one episode's VFS links. An episode Silo no longer has
// reads as no link.
func readShokoLink(ctx context.Context, catalog shokoCatalog, episode silostate.Episode) (shokoEpisode, error) {
	names, found, err := catalog.FileNames(ctx, episode.ContentID)
	if err != nil || !found {
		return shokoEpisode{}, err
	}
	return shokoLink(names), nil
}

// placeShokoNumbers places the episodes of a VFS show that Silo numbers like
// its links: a regular season's numbers are its anime's AniDB numbers.
// Specials carry their series' member index in their number; the series is
// the season at member+1. When that season is not in Silo, or the index is
// capped, the special's own files name its anime.
func placeShokoNumbers(ctx context.Context, catalog shokoCatalog, regular map[int]shokoSeason, specials []silostate.Episode) ([]shokoPlaced, error) {
	var placed []shokoPlaced
	for _, season := range regular {
		for _, episode := range season.episodes {
			if episode.EpisodeNumber > 0 {
				placed = append(placed, shokoPlaced{season.anime, "R", episode.EpisodeNumber, episode})
			}
		}
	}
	for _, episode := range specials {
		_, number, ok := shokoAniDBEpisode(0, episode.EpisodeNumber)
		if !ok {
			continue
		}
		member := episode.EpisodeNumber / shokoSpecialsBlock
		anime := ""
		if member < shokoMaxMember {
			anime = regular[member+1].anime
		}
		if anime == "" {
			link, err := readShokoLink(ctx, catalog, episode)
			if err != nil {
				return nil, err
			}
			anime = link.anime
		}
		if anime != "" {
			placed = append(placed, shokoPlaced{anime, "S", number, episode})
		}
	}
	return placed, nil
}

// placeShokoLinks places every episode of a VFS show that Silo numbers in
// another episode order by its own links, since neither Silo's seasons nor
// its numbers say which AniDB episode an item is. An episode whose links do
// not agree on one place is left out.
func placeShokoLinks(ctx context.Context, catalog shokoCatalog, episodes []silostate.Episode) ([]shokoPlaced, error) {
	var placed []shokoPlaced
	for _, episode := range episodes {
		link, err := readShokoLink(ctx, catalog, episode)
		if err != nil {
			return nil, err
		}
		if !link.placed {
			continue
		}
		if scope, number, ok := shokoAniDBEpisode(link.season, link.number); ok {
			placed = append(placed, shokoPlaced{link.anime, scope, number, episode})
		}
	}
	return placed, nil
}

// shokoIndexCache keeps one index per verified connection. Reading a large
// catalog takes longer than one import call, so it runs in the background:
// an import waits briefly, then asks Silo to retry. An index older than
// shokoIndexFresh is replaced in the background while it keeps serving.
// Finished indexes are also saved in dir, since Silo stops an unused plugin
// process between syncs.
type shokoIndexCache struct {
	mu      sync.Mutex
	now     func() time.Time
	wait    time.Duration
	entries map[string]*shokoIndexEntry
	// pacers holds one pacer per Silo API key, since profiles of one account
	// share its key and its request limit. They are small and never dropped:
	// a reading that lost its pacer could not share the limit with the next.
	pacers map[string]*silostate.Pacer
	// dir is the plugin's state directory, or "" to keep indexes in memory
	// only. store reaches Silo's plugin host during a reading.
	dir   string
	store func() instanceStore
}

type shokoIndexEntry struct {
	index   *shokoIndex
	build   *shokoIndexBuild
	err     error
	retryAt time.Time
	usedAt  time.Time
}

type shokoIndexBuild struct {
	done  chan struct{}
	index *shokoIndex
	err   error
}

func newShokoIndexCache() *shokoIndexCache {
	return &shokoIndexCache{
		now: time.Now, wait: shokoIndexWait, entries: make(map[string]*shokoIndexEntry), pacers: make(map[string]*silostate.Pacer),
		dir: pluginStateDir(pluginID), store: hostInstanceStore,
	}
}

func (s *server) shokoIndexCache() *shokoIndexCache {
	s.shokoIndexesOnce.Do(func() {
		if s.shokoIndexes == nil {
			s.shokoIndexes = newShokoIndexCache()
		}
	})
	return s.shokoIndexes
}

// get returns the connection's index, starting a reading when there is none
// or it is old.
func (c *shokoIndexCache) get(ctx context.Context, key string, read func(context.Context) (*shokoIndex, error)) (*shokoIndex, error) {
	c.mu.Lock()
	now := c.now()
	entry := c.entries[key]
	if entry == nil {
		c.evictLocked()
		entry = &shokoIndexEntry{}
		if c.dir != "" {
			// No usable file is the same as no index: a reading starts.
			entry.index, _ = loadShokoIndex(c.dir, key, now)
		}
		c.entries[key] = entry
	}
	entry.usedAt = now
	if entry.index != nil && now.Sub(entry.index.builtAt) < shokoIndexFresh {
		index := entry.index
		c.mu.Unlock()
		return index, nil
	}
	if entry.build == nil && (entry.err == nil || !now.Before(entry.retryAt)) {
		entry.build = c.startLocked(key, entry, read)
	}
	if entry.index != nil && now.Sub(entry.index.builtAt) < shokoIndexUsable {
		index := entry.index
		c.mu.Unlock()
		return index, nil
	}
	build, failure := entry.build, entry.err
	c.mu.Unlock()
	if build == nil {
		return nil, failure
	}
	wait := c.wait
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline)-deadlineMargin)
	}
	if wait <= 0 {
		return nil, errShokoIndexPending
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-build.done:
		return build.index, build.err
	case <-timer.C:
		return nil, errShokoIndexPending
	case <-ctx.Done():
		return nil, errShokoIndexPending
	}
}

func (c *shokoIndexCache) startLocked(key string, entry *shokoIndexEntry, read func(context.Context) (*shokoIndex, error)) *shokoIndexBuild {
	build := &shokoIndexBuild{done: make(chan struct{})}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), shokoIndexBuildTimeout)
		defer cancel()
		go keepPluginRunning(ctx, c.store)
		index, err := read(ctx)
		if err == nil && c.dir != "" {
			if saveErr := saveShokoIndex(c.dir, key, index, c.now()); saveErr != nil {
				slog.Warn("the Shoko episode index could not be saved and is lost when Silo stops the plugin", "error", saveErr)
			}
		}
		c.mu.Lock()
		build.index, build.err = index, err
		if c.entries[key] == entry {
			entry.build = nil
			if err != nil {
				entry.err, entry.retryAt = err, c.now().Add(shokoIndexRetry)
			} else {
				entry.index, entry.err = index, nil
			}
		}
		c.mu.Unlock()
		close(build.done)
	}()
	return build
}

// evictLocked drops the least recently used connection beyond the bound.
func (c *shokoIndexCache) evictLocked() {
	for len(c.entries) >= maxShokoIndexes {
		oldest := ""
		for key, entry := range c.entries {
			if oldest == "" || entry.usedAt.Before(c.entries[oldest].usedAt) {
				oldest = key
			}
		}
		delete(c.entries, oldest)
	}
}

// pacer returns the pacer every reading with config's API key shares.
func (c *shokoIndexCache) pacer(config silostate.Config) *silostate.Pacer {
	key := siloConnectionKey(silostate.Config{BaseURL: strings.TrimRight(config.BaseURL, "/"), APIKey: config.APIKey})
	c.mu.Lock()
	defer c.mu.Unlock()
	pacer := c.pacers[key]
	if pacer == nil {
		pacer = silostate.NewPacer(siloReadBackoff)
		c.pacers[key] = pacer
	}
	return pacer
}

// importShokoIndex returns a verified connection's index, or nil for a
// connection without Silo access.
func (s *server) importShokoIndex(ctx context.Context, auth *pluginv1.WatchSyncAuthenticatedContext) (*shokoIndex, error) {
	if auth.GetCapabilityId() != siloVerifiedCapability {
		return nil, nil
	}
	config := siloConfig(auth)
	if err := config.Validate(); err != nil {
		return nil, err
	}
	cache := s.shokoIndexCache()
	client := silostate.NewClient(config).Paced(cache.pacer(config))
	return cache.get(ctx, siloConnectionKey(config), func(ctx context.Context) (*shokoIndex, error) {
		return buildShokoIndex(ctx, client, cache.now())
	})
}

// shokoIndexFault describes why an import could not read the VFS shows.
func shokoIndexFault(err error) *pluginv1.WatchSyncFault {
	if errors.Is(err, errShokoIndexPending) {
		return &pluginv1.WatchSyncFault{
			Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY,
			SafeMessage: err.Error(),
			RetryAfter:  durationpb.New(time.Minute),
		}
	}
	return siloVerificationFault(err)
}

// shokoEpisodeState is the remote state of one VFS episode an AniList entry
// covers. It names the episode only by the episode's own external IDs and has
// no episode number, so Silo matches that episode or nothing: it cannot fall
// back to the show's IDs and the group's season numbering.
func shokoEpisodeState(entryID int, title string, source shokoAniDBKey, episode *shokoIndexedEpisode, watched *pluginv1.WatchSyncRemoteWatchedState) *pluginv1.WatchSyncRemoteState {
	ids := make(map[string]string, len(episode.ids))
	for provider, id := range episode.ids {
		ids[provider] = id
	}
	return &pluginv1.WatchSyncRemoteState{
		ProviderItemKey: "anilist:" + strconv.Itoa(entryID) + ":anidb:" + source.anime + ":" + strings.ToLower(source.scope) + strconv.Itoa(source.number),
		Watched:         watched,
		Media: &pluginv1.WatchSyncMedia{
			MediaType:   pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE,
			Title:       title,
			SeriesTitle: title,
			ExternalIds: ids,
		},
	}
}
