package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
	"github.com/crowquillx/silo-anilist-sync/mapping"
)

const (
	importCursorPrefix = "inc:"
	// ratingsCursor marks a completed rating traversal. Rating imports are
	// always complete snapshots, so the cursor carries no position.
	ratingsCursor = "ratings-v1"
	// importCacheTTL covers a whole remote-state traversal so every page
	// observes one stable list snapshot; a full traversal pages through
	// Silo's host one batch at a time and can outlive short TTLs.
	importCacheTTL = 30 * time.Minute
	// preparedGrace is how long a finished traversal's expansion is kept, so
	// a retried last page is answered from the same one. It is as long as
	// Silo waits for one call.
	preparedGrace = 2 * time.Minute
	// maxCachedLists bounds the accounts whose lists are kept at once.
	maxCachedLists = 8
	// pageTokenPrefix starts a page token that names what it pages through.
	pageTokenPrefix = "v2:"
	// maxWarningTitles is how many unmapped titles one warning names at most.
	maxWarningTitles = 10
	// maxWarningBytes is where Silo cuts a page warning.
	maxWarningBytes = 300
)

var errSnapshotChanged = errors.New("AniList list changed during the import; the next sync starts it again")

func (s *server) ListRemoteState(ctx context.Context, req *pluginv1.WatchSyncListRemoteStateRequest) (answer *pluginv1.WatchSyncListRemoteStateResponse, _ error) {
	defer func() { deferBriefly(answer.GetFault()) }()
	watched, ratings := requestedKinds(req.GetStateKinds())
	if watched && ratings {
		return &pluginv1.WatchSyncListRemoteStateResponse{
			Fault: invalidRequestFault(errors.New("watched and rating state are imported in separate traversals")),
		}, nil
	}
	if !watched && !ratings {
		return &pluginv1.WatchSyncListRemoteStateResponse{CompleteSnapshot: true, NextCursor: req.GetCursor()}, nil
	}
	token, err := remotePageToken(req.GetPageToken())
	if err != nil {
		return &pluginv1.WatchSyncListRemoteStateResponse{Fault: invalidRequestFault(err)}, nil
	}
	pageSize := int(req.GetPageSize())
	if pageSize < 1 {
		pageSize = 25
	}
	if pageSize > 1000 {
		return &pluginv1.WatchSyncListRemoteStateResponse{
			Fault: invalidRequestFault(errors.New("remote state page size exceeds 1000 items")),
		}, nil
	}
	auth := req.GetContext()
	s.retries.useCredentials(auth.GetCapabilityId(), auth.GetCredentials())
	// A verified connection first learns the profile's Shoko VFS shows, so
	// no state lands on a VFS show by its TVDB, TMDB or IMDb numbering.
	var shokoShows *shokoIndex
	if watched {
		var indexErr error
		if shokoShows, indexErr = s.importShokoIndex(ctx, auth); indexErr != nil {
			return &pluginv1.WatchSyncListRemoteStateResponse{Fault: shokoIndexFault(indexErr)}, nil
		}
	}
	credentials := auth.GetCredentials()
	client := anilist.NewClient(credentials.GetAccessToken(), nil)
	userID := credentialUserID(credentials)
	if userID < 1 {
		account, accountErr := client.Viewer(ctx)
		if accountErr != nil {
			return &pluginv1.WatchSyncListRemoteStateResponse{Fault: s.callFault(ctx, auth, 0, accountErr)}, nil
		}
		userID = account.ID
	}
	snapshot, err := s.importCache().list(ctx, client, userID)
	if err != nil {
		return &pluginv1.WatchSyncListRemoteStateResponse{Fault: s.callFault(ctx, auth, userID, err)}, nil
	}
	changedFault := &pluginv1.WatchSyncFault{
		Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY,
		SafeMessage: errSnapshotChanged.Error(),
	}
	if token.snapshotUnix != 0 && token.snapshotUnix != snapshot.fetchedAt.Unix() {
		return &pluginv1.WatchSyncListRemoteStateResponse{Fault: changedFault}, nil
	}

	key := preparedKey{
		userID:     userID,
		credential: sha256.Sum256([]byte(credentials.GetAccessToken())),
		snapshotAt: snapshot.fetchedAt,
		ratings:    ratings,
	}
	var shokoIndexAt int64
	if shokoShows != nil {
		shokoIndexAt = shokoShows.builtAt.UnixNano()
	}
	switch {
	case token.pinned:
		// The offset counts states of one expansion only, so a rescan asked
		// for or an index read since the first page waits for the next import.
		key.sinceUnix, key.shokoIndexAt = token.sinceUnix, token.shokoIndexAt
	case watched:
		fullSetting, _ := strconv.ParseBool(auth.GetProviderConfig().GetValues()["provider.import_full_scan"])
		since := parseImportCursor(req.GetCursor())
		if !since.IsZero() && !s.status.fullScanDue(ctx, userID, fullSetting) {
			key.sinceUnix = since.Unix()
		}
		key.shokoIndexAt = shokoIndexAt
	}
	incremental := key.sinceUnix != 0
	entries := snapshot.entries
	if incremental {
		entries = entriesChangedSince(entries, time.Unix(key.sinceUnix, 0))
	}
	// Once Silo's cursor is past these entries, an incremental import does not
	// read them again until they change. So they are placed with mappings just
	// checked, or else the cursor stays; see preparedImport.unconfirmed.
	// With nothing to place, no mappings are needed.
	mappings := func(context.Context) (mapping.Catalog, error) { return mapping.Catalog{}, nil }
	if slices.ContainsFunc(entries, func(entry anilist.ListEntry) bool {
		return ratings && anilist.RatingFromScore(entry.Score) > 0 || !ratings && entry.CompletedProgress() > 0
	}) {
		mappings = s.mappings.Checked
	}
	build := func(dataset mapping.Catalog) *preparedImport {
		unconfirmed := dataset.ReverseUnconfirmed()
		if ratings {
			states := ratingStates(snapshot.entries, dataset)
			// Every import of ratings reads the whole list again.
			return &preparedImport{states: states, unconfirmed: unconfirmed, summary: importSummary{full: true, entries: len(snapshot.entries), ratings: states.len()}}
		}
		states, unmapped, shokoSkipped := watchedStates(entries, dataset, shokoShows)
		return &preparedImport{states: states, unconfirmed: unconfirmed, summary: importSummary{
			full: !incremental, entries: len(entries), states: states.len(), unmapped: unmapped, shokoSkipped: shokoSkipped,
			again: unconfirmed != nil,
		}}
	}
	var prepared *preparedImport
	if key.shokoIndexAt == shokoIndexAt {
		prepared, err = s.importCache().prepare(ctx, key, build, mappings)
	} else if prepared = s.importCache().expansion(key); prepared == nil {
		// The index it was made with is gone, so it cannot be made again.
		return &pluginv1.WatchSyncListRemoteStateResponse{Fault: changedFault}, nil
	}
	if err != nil {
		return &pluginv1.WatchSyncListRemoteStateResponse{Fault: s.callFault(ctx, auth, userID, err)}, nil
	}
	total := prepared.states.len()
	if token.offset > total {
		return &pluginv1.WatchSyncListRemoteStateResponse{
			Fault: invalidRequestFault(errors.New("remote state page token is out of range")),
		}, nil
	}
	end := min(total, token.offset+pageSize)
	response := &pluginv1.WatchSyncListRemoteStateResponse{
		Items: prepared.states.page(token.offset, end),
		// A title missing from a complete snapshot of ratings lost its rating,
		// so one that newer mappings may add must not look missing.
		CompleteSnapshot: !incremental && !(ratings && prepared.unconfirmed != nil),
	}
	if end < total {
		response.NextPageToken = formatPageToken(key, end)
		return response, nil
	}
	if ratings {
		response.NextCursor = ratingsCursor
	} else {
		// The durable checkpoint is the moment the list was fetched, so the
		// next traversal sees every entry updated at or after this snapshot.
		response.NextCursor = formatImportCursor(snapshot.fetchedAt)
		response.Warnings = append(unmappedWarnings(prepared.summary.unmapped), shokoSkippedWarnings(prepared.summary.shokoSkipped)...)
		if prepared.unconfirmed != nil {
			// Silo imports the items and keeps its cursor when none is given.
			response.NextCursor = ""
			response.Warnings = append(response.Warnings, fmt.Sprintf("These entries are read again at the next sync: %v", prepared.unconfirmed))
		}
	}
	s.status.recordImport(ctx, userID, prepared.summary, ratings)
	s.importCache().finished(prepared)
	return response, nil
}

// requestedKinds reports which supported state kinds a traversal asks for.
// No kinds means watched state, as before kinds existed.
func requestedKinds(kinds []pluginv1.WatchSyncRemoteStateKind) (watched, ratings bool) {
	if len(kinds) == 0 {
		return true, false
	}
	for _, kind := range kinds {
		switch kind {
		case pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_WATCHED:
			watched = true
		case pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_RATING:
			ratings = true
		}
	}
	return watched, ratings
}

func credentialUserID(credentials *pluginv1.WatchSyncCredentials) int {
	userID, err := strconv.Atoi(credentials.GetSecretAttributes()["user_id"])
	if err != nil || userID < 1 {
		return 0
	}
	return userID
}

// entriesChangedSince keeps list entries updated at or after the traversal
// checkpoint. The inclusive boundary closes the race where an entry is
// updated in the same second the previous snapshot was fetched. A zero time
// (full scan) keeps everything.
func entriesChangedSince(entries []anilist.ListEntry, since time.Time) []anilist.ListEntry {
	if since.IsZero() {
		return entries
	}
	// The expansion keeps the result, so it must not reserve the whole
	// list's size for a few changed entries.
	var filtered []anilist.ListEntry
	for _, entry := range entries {
		if int64(entry.UpdatedAt) >= since.Unix() {
			filtered = append(filtered, entry)
		}
	}
	return filtered
}

// parseImportCursor reads the durable traversal checkpoint. Empty or
// unrecognized cursors (first run, pre-0.6.0 "full-v1", another format)
// mean a full traversal.
func parseImportCursor(cursor string) time.Time {
	trimmed, ok := strings.CutPrefix(strings.TrimSpace(cursor), importCursorPrefix)
	if !ok {
		return time.Time{}
	}
	sec, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || sec <= 0 {
		return time.Time{}
	}
	return time.Unix(sec, 0).UTC()
}

// formatImportCursor renders the checkpoint for the given list snapshot.
func formatImportCursor(fetchedAt time.Time) string {
	if fetchedAt.IsZero() {
		fetchedAt = time.Now().UTC()
	}
	return importCursorPrefix + strconv.FormatInt(fetchedAt.Unix(), 10)
}

// pageToken is a position in an expansion of a list snapshot. pinned is set
// when the token names the expansion; see preparedKey.
type pageToken struct {
	snapshotUnix int64
	offset       int
	pinned       bool
	sinceUnix    int64
	shokoIndexAt int64
}

// remotePageToken reads a page token,
// "v2:<snapshot unix>:<offset>:<since unix>:<Shoko index unix nano>". Tokens
// up to 0.12.0 lack the last two, and those from 0.7, which have only
// "<page>:<offset>", return a zero snapshot.
func remotePageToken(text string) (pageToken, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return pageToken{}, nil
	}
	invalid := errors.New("remote state page token is invalid")
	rest, versioned := strings.CutPrefix(text, pageTokenPrefix)
	parts := strings.Split(rest, ":")
	pinned := versioned && len(parts) == 4
	if len(parts) != 2 && !pinned {
		return pageToken{}, invalid
	}
	var numbers [4]int64
	for i, part := range parts {
		number, err := strconv.ParseInt(part, 10, 64)
		if err != nil || number < 0 {
			return pageToken{}, invalid
		}
		numbers[i] = number
	}
	if numbers[0] < 1 {
		return pageToken{}, invalid
	}
	token := pageToken{offset: int(numbers[1]), pinned: pinned, sinceUnix: numbers[2], shokoIndexAt: numbers[3]}
	if versioned {
		token.snapshotUnix = numbers[0]
	}
	return token, nil
}

func formatPageToken(key preparedKey, offset int) string {
	return fmt.Sprintf("%s%d:%d:%d:%d", pageTokenPrefix, key.snapshotAt.Unix(), offset, key.sinceUnix, key.shokoIndexAt)
}

// watchedStates expands list progress into mapped episodes and movies. It
// also returns the watched entries that no mapping covers.
//
// shows are the profile's Shoko VFS shows, if known. A TVDB, TMDB or IMDb
// state for a VFS show is dropped, because the show's seasons follow the
// Shoko group. The entry's AniDB episodes are emitted instead, naming each
// VFS episode by its own external IDs, or, for a VFS anime's episode Silo
// shows no IDs for, by the TVDB episode ID animap gives that AniDB episode.
// It also returns how many entries were left with no state because only VFS
// shows matched their TVDB, TMDB or IMDb mappings. A nil index changes
// nothing.
func watchedStates(entries []anilist.ListEntry, dataset mapping.Catalog, shows *shokoIndex) (*packedStates, []anilist.ListEntry, int) {
	states := &packedStates{entries: entries}
	var unmapped []anilist.ListEntry
	skipped := 0
	for index, entry := range entries {
		progress := entry.CompletedProgress()
		if progress < 1 || entry.Media.ID < 1 || entry.ID < 1 {
			continue
		}
		first := states.len()
		// named holds the TVDB episodes named by their episode ID, so the
		// same episode is not also sent by its show and number.
		var named map[[3]string]struct{}
		if shows != nil {
			seen := make(map[string]struct{})
			named = make(map[[3]string]struct{})
			for _, source := range dataset.ReverseAniDB(entry.Media.ID, progress) {
				key := shokoAniDBKey{anime: source.AnimeID, scope: source.Scope, number: source.Episode}
				episode, ok := shows.episode(key.anime, key.scope, key.number)
				if !ok || len(episode.ids) == 0 {
					tvdb, found := dataset.AniDBTVDBEpisode(source)
					if !found || !shows.hasAnime(key.anime) {
						continue
					}
					episode = &shokoIndexedEpisode{contentID: "tvdb:" + tvdb.EpisodeID, ids: map[string]string{"tvdb": tvdb.EpisodeID}}
					named[[3]string{strconv.Itoa(tvdb.Series), strconv.Itoa(tvdb.Season), strconv.Itoa(tvdb.Episode)}] = struct{}{}
				}
				if _, dup := seen[episode.contentID]; dup {
					continue
				}
				seen[episode.contentID] = struct{}{}
				states.addShoko(index, key, episode.ids)
			}
		}
		sources := dataset.Reverse(entry.Media.ID, progress)
		if len(sources) == 0 && states.len() == first {
			unmapped = append(unmapped, entry)
			continue
		}
		expectMovie := entry.Media.Format == "MOVIE"
		hasExpectedSource := false
		for _, source := range sources {
			hasExpectedSource = hasExpectedSource || source.Movie == expectMovie
		}
		dropped := false
		for _, source := range sources {
			if hasExpectedSource && source.Movie != expectMovie {
				continue
			}
			if !source.Movie && shows.isShow(source.ExternalIDs) {
				dropped = true
				continue
			}
			if _, dup := named[[3]string{source.ExternalIDs["tvdb"], strconv.Itoa(source.Season), strconv.Itoa(source.Episode)}]; dup && !source.Movie {
				continue
			}
			states.addSource(index, source, false)
		}
		if dropped && states.len() == first {
			skipped++
		}
	}
	return states, unmapped, skipped
}

// shokoSkippedWarnings tells the sync run about entries that only Shoko VFS
// shows matched by TVDB, TMDB or IMDb numbering.
func shokoSkippedWarnings(skipped int) []string {
	switch {
	case skipped == 1:
		return []string{"1 AniList entry maps only to a Shoko VFS show by TVDB, TMDB or IMDb numbering, which the Shoko group order does not follow, and was not imported: its AniDB episodes are not in Silo."}
	case skipped > 1:
		return []string{fmt.Sprintf("%d AniList entries map only to Shoko VFS shows by TVDB, TMDB or IMDb numbering, which the Shoko group order does not follow, and were not imported: their AniDB episodes are not in Silo.", skipped)}
	}
	return nil
}

// ratingStates lists scored entries that map to exactly one movie. Series
// ratings are not synced: one Silo series usually spans several AniList
// entries, so no single score belongs to it.
func ratingStates(entries []anilist.ListEntry, dataset mapping.Catalog) *packedStates {
	states := &packedStates{entries: entries}
	for index, entry := range entries {
		if anilist.RatingFromScore(entry.Score) == 0 || entry.Media.ID < 1 || entry.ID < 1 {
			continue
		}
		var movies []mapping.MediaSource
		hasShow := false
		for _, source := range dataset.Reverse(entry.Media.ID, max(1, entry.CompletedProgress())) {
			if source.Movie {
				movies = append(movies, source)
			} else {
				hasShow = true
			}
		}
		if len(movies) != 1 || (hasShow && entry.Media.Format != "MOVIE") {
			continue
		}
		states.addSource(index, movies[0], true)
	}
	return states
}

// unmappedWarnings tells the sync run which watched entries were not
// imported because no mapping covers them. Silo cuts a warning at
// maxWarningBytes, so the count and where to find the full list come first
// and only as many titles are named as fit.
func unmappedWarnings(unmapped []anilist.ListEntry) []string {
	if len(unmapped) == 0 {
		return nil
	}
	warning := fmt.Sprintf("%d AniList entries have no TVDB, TMDB or IMDb mapping and were not imported. The AniList Sync admin page lists them.", len(unmapped))
	if len(unmapped) == 1 {
		warning = "1 AniList entry has no TVDB, TMDB or IMDb mapping and was not imported. The AniList Sync admin page lists it."
	}
	// ending closes the list after the given number of named titles.
	ending := func(named int) string {
		if more := len(unmapped) - named; more > 0 {
			return fmt.Sprintf(", and %d more.", more)
		}
		return "."
	}
	titles, named := "", 0
	for _, entry := range unmapped[:min(len(unmapped), maxWarningTitles)] {
		candidate := titles + ", " + entry.PreferredTitle()
		if named == 0 {
			candidate = " Not imported: " + entry.PreferredTitle()
		}
		if len(warning)+len(candidate)+len(ending(named+1)) > maxWarningBytes {
			break
		}
		titles, named = candidate, named+1
	}
	if named == 0 {
		return []string{warning}
	}
	return []string{warning + titles + ending(named)}
}

// importCache keeps recently fetched AniList lists, one per account, so a
// multi-page traversal costs a single AniList request and every page sees one
// stable snapshot. Several accounts can import at once without evicting each
// other's snapshot mid-traversal. Failures are never cached. One timer for
// all accounts drops a list with its expansions when it expires, and an
// expansion soon after its traversal ends.
type importCache struct {
	mu       sync.Mutex
	lists    map[int]*listSnapshot
	fetching map[int]*sync.Mutex
	prepared map[preparedSlot]*preparedImport
	// release runs releaseUnused when the next thing can be dropped.
	release *time.Timer
	// preparedMu serializes mapping expansion, which is CPU-heavy, so
	// concurrent pages of one traversal never repeat it.
	preparedMu sync.Mutex
}

type listSnapshot struct {
	entries   []anilist.ListEntry
	fetchedAt time.Time
}

type preparedSlot struct {
	userID  int
	ratings bool
}

// preparedKey names one expansion of a list snapshot. A changed credential,
// snapshot, cursor or scan mode replaces it.
type preparedKey struct {
	userID     int
	credential [sha256.Size]byte
	snapshotAt time.Time
	sinceUnix  int64
	ratings    bool
	// shokoIndexAt is when the Shoko VFS index the states used was read, in
	// Unix nanoseconds, or zero without one.
	shokoIndexAt int64
}

type preparedImport struct {
	key     preparedKey
	states  *packedStates
	summary importSummary
	// unconfirmed is set when newer mappings may place more of the entries.
	// Silo's cursor must not move past them then.
	unconfirmed error
	// finishedAt is when the last page was served, or zero when another page
	// was served since. importCache.mu guards it.
	finishedAt time.Time
}

func newImportCache() *importCache {
	return &importCache{
		lists:    make(map[int]*listSnapshot),
		fetching: make(map[int]*sync.Mutex),
		prepared: make(map[preparedSlot]*preparedImport),
	}
}

// list returns the account's cached list, fetching it when missing or
// expired. Fetches for one account are serialized; other accounts proceed.
func (c *importCache) list(ctx context.Context, client *anilist.Client, userID int) (*listSnapshot, error) {
	c.mu.Lock()
	if snapshot := c.freshLocked(userID); snapshot != nil {
		c.mu.Unlock()
		return snapshot, nil
	}
	fetch := c.fetching[userID]
	if fetch == nil {
		fetch = &sync.Mutex{}
		c.fetching[userID] = fetch
	}
	c.mu.Unlock()

	fetch.Lock()
	defer fetch.Unlock()
	c.mu.Lock()
	if snapshot := c.freshLocked(userID); snapshot != nil {
		c.mu.Unlock()
		return snapshot, nil
	}
	c.mu.Unlock()
	entries, err := client.ListEntries(ctx, userID)
	if err != nil {
		return nil, err
	}
	snapshot := &listSnapshot{entries: entries, fetchedAt: time.Now().UTC()}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropLocked(userID)
	c.lists[userID] = snapshot
	c.evictLocked()
	c.scheduleReleaseLocked()
	return snapshot, nil
}

func (c *importCache) freshLocked(userID int) *listSnapshot {
	snapshot := c.lists[userID]
	if snapshot == nil || time.Since(snapshot.fetchedAt) >= importCacheTTL {
		return nil
	}
	return snapshot
}

// evictLocked drops the oldest lists beyond maxCachedLists.
func (c *importCache) evictLocked() {
	for len(c.lists) > maxCachedLists {
		oldest := 0
		for userID, snapshot := range c.lists {
			if oldest == 0 || snapshot.fetchedAt.Before(c.lists[oldest].fetchedAt) {
				oldest = userID
			}
		}
		c.dropLocked(oldest)
	}
}

// expansion returns the cached expansion for key, or nil.
func (c *importCache) expansion(key preparedKey) *preparedImport {
	c.mu.Lock()
	defer c.mu.Unlock()
	cached := c.prepared[preparedSlot{key.userID, key.ratings}]
	if cached == nil || cached.key != key {
		return nil
	}
	cached.finishedAt = time.Time{}
	return cached
}

// prepare returns the expansion for key, building it with build when the
// cached one is for another key. The mappings, which may be downloading, are
// waited for before preparedMu, so other imports go on meanwhile.
func (c *importCache) prepare(ctx context.Context, key preparedKey, build func(mapping.Catalog) *preparedImport, mappings func(context.Context) (mapping.Catalog, error)) (*preparedImport, error) {
	if cached := c.expansion(key); cached != nil {
		return cached, nil
	}
	dataset, err := mappings(ctx)
	if err != nil {
		return nil, err
	}
	// Without the reverse mappings every entry would look unmapped, and Silo
	// would take the empty page for the account's whole state.
	if err := dataset.ReverseUnavailable(); err != nil {
		return nil, err
	}
	c.preparedMu.Lock()
	defer c.preparedMu.Unlock()
	// Another call for the same traversal may have built it meanwhile.
	if cached := c.expansion(key); cached != nil {
		return cached, nil
	}
	prepared := build(dataset)
	prepared.key = key
	c.mu.Lock()
	defer c.mu.Unlock()
	// An expansion is kept only beside its list, so both are dropped
	// together. Without the list no later page can ask for it.
	if snapshot := c.lists[key.userID]; snapshot != nil && snapshot.fetchedAt.Equal(key.snapshotAt) {
		c.prepared[preparedSlot{key.userID, key.ratings}] = prepared
	}
	return prepared, nil
}

// finished notes that a traversal's last page was served, so its expansion
// is dropped after preparedGrace unless another page asks for it.
func (c *importCache) finished(prepared *preparedImport) {
	c.mu.Lock()
	defer c.mu.Unlock()
	prepared.finishedAt = time.Now()
	c.scheduleReleaseLocked()
}

// releaseUnused drops expired lists with their expansions, and the
// expansions of finished traversals.
func (c *importCache) releaseUnused() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for userID := range c.lists {
		if c.freshLocked(userID) == nil {
			c.dropLocked(userID)
		}
	}
	for slot, prepared := range c.prepared {
		if !prepared.finishedAt.IsZero() && time.Since(prepared.finishedAt) >= preparedGrace {
			delete(c.prepared, slot)
		}
	}
	c.scheduleReleaseLocked()
}

// scheduleReleaseLocked sets the timer for the next list or expansion that
// can be dropped, and leaves none running when nothing is kept.
func (c *importCache) scheduleReleaseLocked() {
	if c.release != nil {
		c.release.Stop()
		c.release = nil
	}
	var next time.Time
	consider := func(at time.Time) {
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	for _, snapshot := range c.lists {
		consider(snapshot.fetchedAt.Add(importCacheTTL))
	}
	for _, prepared := range c.prepared {
		if !prepared.finishedAt.IsZero() {
			consider(prepared.finishedAt.Add(preparedGrace))
		}
	}
	if !next.IsZero() {
		c.release = time.AfterFunc(time.Until(next), c.releaseUnused)
	}
}

func (c *importCache) dropLocked(userID int) {
	delete(c.lists, userID)
	delete(c.prepared, preparedSlot{userID, false})
	delete(c.prepared, preparedSlot{userID, true})
}
