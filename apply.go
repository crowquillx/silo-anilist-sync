package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
	"github.com/crowquillx/silo-anilist-sync/mapping"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// requestsPerEvent is the AniList requests one export takes at least: a
	// read of the list entry and the write.
	requestsPerEvent = 2
	// requestAllowance is the time budgeted for one AniList request itself,
	// on top of the pacing delay before it.
	requestAllowance = 3 * time.Second
	// deadlineMargin is kept free before Silo's call deadline so the response
	// arrives in time.
	deadlineMargin = 10 * time.Second
	// deferredRetryAfter is when Silo should send events deferred because
	// the call ran out of time.
	deferredRetryAfter = 30 * time.Second
	// siloRetryAfter is the wait Silo is told instead of the real one. Silo
	// leaves a deferred account out when a play ends, and that play is lost.
	// The plugin's own pacing keeps to AniList's limit. Without a wait, Silo
	// takes an hour.
	siloRetryAfter = time.Second
	// resolveTime is how long a call may take to check and map its events
	// before it starts on AniList with those it has. All of that comes before
	// the first request, so a mapping service or Silo that hangs or refuses
	// must not use up the whole call. Loading the mapping data is not counted.
	resolveTime = 45 * time.Second
)

func (s *server) ApplyEvents(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) (*pluginv1.WatchSyncApplyEventsResponse, error) {
	s.retries.useCredentials(req.GetContext().GetCapabilityId(), req.GetContext().GetCredentials())
	response, err := s.applyEvents(ctx, req, false)
	if err == nil {
		s.retries.keepFailed(ctx, req, response) // needs the real wait
		deferBriefly(response.GetFault())
		for _, result := range response.GetResults() {
			deferBriefly(result.GetFault())
		}
	}
	return response, err
}

// deferBriefly shortens the wait of a rate limit that is reported to Silo.
func deferBriefly(fault *pluginv1.WatchSyncFault) {
	if fault.GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED {
		fault.RetryAfter = durationpb.New(siloRetryAfter)
	}
}

// applyEvents applies Silo's events. retry is set when the plugin tries a
// finished play again itself; failing once more is then not reported on the
// status page, which already shows the play, and a rejected token is left to
// playRetries to report.
func (s *server) applyEvents(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest, retry bool) (*pluginv1.WatchSyncApplyEventsResponse, error) {
	events := req.GetEvents()
	if len(events) == 0 {
		return &pluginv1.WatchSyncApplyEventsResponse{}, nil
	}
	auth := req.GetContext()
	userID := credentialUserID(auth.GetCredentials())
	behavior := watchBehaviorFromContext(auth)
	verified := make([]bool, len(events))
	results := make([]*pluginv1.WatchSyncApplyResult, len(events))
	// Finished plays are noted as pending before any request is made for
	// them, and forgotten once their outcome is final. See pending.go.
	pendingKeys, behaviors := s.notePendingCompletions(ctx, userID, events, behavior, results)
	needsMapping := false
	var verifiedKeys []string
	resolveUntil := time.Now().Add(resolveTime)
	for i, event := range events {
		if results[i] != nil {
			continue
		}
		var err error
		if isZeroStop(auth, event) {
			if time.Now().After(resolveUntil) {
				results[i] = deferredResult(event.GetEventId())
				continue
			}
			verified[i], err = waitOutRefusals(ctx, resolveUntil, func() (bool, error) { return verifyZeroStop(ctx, auth, event) })
		}
		if err != nil {
			results[i] = siloVerificationErrorResult(event.GetEventId(), err)
			continue
		}
		if verified[i] && pendingKeys[i] == "" {
			if pendingKeys[i] = pendingKey(userID, event); pendingKeys[i] != "" {
				verifiedKeys = append(verifiedKeys, pendingKeys[i])
			}
		}
		needsMapping = needsMapping || needsAniList(event, behaviors[i], verified[i])
	}
	s.pending.add(ctx, verifiedKeys)
	var dataset mapping.Catalog
	var client *anilist.Client
	deferred := false
	if needsMapping {
		client = anilist.NewClient(auth.GetCredentials().GetAccessToken(), s.anilistHTTP)
		// Without time for one export, all of them are deferred below, so
		// the mappings are not read.
		deferred = deadlineTooClose(ctx, client, requestsPerEvent)
	}
	if needsMapping && !deferred {
		var err error
		loadStart := time.Now()
		dataset, err = mappingsInTime(ctx, client, s.mappings.Dataset)
		resolveUntil = resolveUntil.Add(time.Since(loadStart))
		if err != nil {
			return &pluginv1.WatchSyncApplyEventsResponse{Fault: faultFromError(err)}, nil
		}
	}
	shoko := s.exportShokoLookup(auth, resolveUntil)
	newBatch := func() *exportBatch {
		return &exportBatch{client: client, locks: &s.entryLocks, pages: &s.pageHints, userID: userID, onlyExisting: behavior.onlyExistingEntries}
	}
	batch, late := newBatch(), newBatch()
	planned := make([]*plannedExport, len(events))
	// unmapped are the events the held mapping files do not place, though
	// newer files may. Silo never sends a rejected play again, so these wait
	// for a check of the files, after the other events are written.
	var unmapped []int
	var checked func(context.Context) (mapping.Catalog, error)
	reachesAniList := make([]bool, len(events))
	for i, event := range events {
		if results[i] == nil {
			reachesAniList[i] = needsAniList(event, behaviors[i], verified[i])
			unplaced := false
			plan := func(ctx context.Context) {
				planned[i], results[i], unplaced = planHeld(ctx, dataset, event, behaviors[i], verified[i], shoko)
			}
			if !reachesAniList[i] {
				plan(ctx)
			} else if deferred = deferred || !resolveInTime(ctx, client, resolveUntil, plan); deferred {
				planned[i], results[i] = nil, deferredResult(event.GetEventId())
				continue
			}
			if unplaced {
				if len(unmapped) == 0 {
					checked = s.mappings.StartCheck() // runs while the others are written
				}
				unmapped = append(unmapped, i)
				continue
			}
			if planned[i] != nil {
				batch.exports = append(batch.exports, planned[i])
			}
		}
		if results[i].GetFault().GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL {
			break
		}
	}
	batchFault := batch.apply(ctx)
	if batchFault == nil && len(unmapped) > 0 {
		// Without time for one export, all of them are deferred.
		deferred = deadlineTooClose(ctx, client, requestsPerEvent)
		if !deferred {
			if newer, err := mappingsInTime(ctx, client, checked); err == nil {
				dataset = newer
			}
		}
		// ARM and Silo are asked again here, so this has a limit of its own.
		resolveUntil = time.Now().Add(resolveTime)
		shoko = s.exportShokoLookup(auth, resolveUntil)
		for _, i := range unmapped {
			unplaced := false
			deferred = deferred || !resolveInTime(ctx, client, resolveUntil, func(ctx context.Context) {
				planned[i], results[i], unplaced = planHeld(ctx, dataset, events[i], behaviors[i], verified[i], shoko)
			})
			if deferred {
				planned[i], results[i] = nil, deferredResult(events[i].GetEventId())
			} else if unplaced {
				// The check failed. Silo counts this as one of its five
				// attempts, without holding back the connection.
				results[i] = applyErrorResult(events[i].GetEventId(), dataset.Unconfirmed())
			}
			if planned[i] != nil {
				late.exports = append(late.exports, planned[i])
			}
		}
		batchFault = late.apply(ctx)
	}
	var outcomes []exportOutcome
	failure := ""
	for i, event := range events {
		if planned[i] != nil {
			if slices.Contains(unmapped, i) {
				results[i] = late.result(planned[i])
			} else {
				results[i] = batch.result(planned[i])
			}
		}
		fault := results[i].GetFault()
		if results[i] == nil {
			fault = batchFault
		}
		if fault.GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL {
			// A rejected credential fails every event. Report it for the
			// whole batch so Silo keeps the events and asks for a reconnect,
			// instead of recording each one as failed.
			if !retry {
				s.status.recordCall(ctx, userID, auth.GetCapabilityId(), auth.GetCredentials().GetAccessToken(), true, fault.GetSafeMessage())
			}
			s.status.recordExports(ctx, userID, outcomes)
			return &pluginv1.WatchSyncApplyEventsResponse{Fault: fault}, nil
		}
		if reachesAniList[i] || results[i].GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE {
			outcome := outcomeFor(event, results[i])
			if !retry || outcome.status != "retry" {
				outcomes = append(outcomes, outcome)
			}
			if outcome.status == "retry" && failure == "" {
				failure = outcome.reason
			}
		}
	}
	var settled []string
	for i, key := range pendingKeys {
		if key != "" && pendingResultIsFinal(results[i]) {
			settled = append(settled, key)
		}
	}
	if retry {
		s.pending.settle(ctx, settled)
	} else {
		s.pending.remove(ctx, settled)
	}
	s.status.recordExports(ctx, userID, outcomes)
	if needsMapping {
		s.status.recordCall(ctx, userID, auth.GetCapabilityId(), auth.GetCredentials().GetAccessToken(), false, failure)
	}
	return &pluginv1.WatchSyncApplyEventsResponse{Results: results}, nil
}

// notePendingCompletions records the batch's finished plays as pending and
// returns, per event, the pending play it concerns (empty for none) and the
// behavior to apply. A watched mark for a pending play is the retry of a
// finished play whose first delivery did not complete, so it is applied even
// when manual marks are not synced. A play that the plugin's own retry already
// delivered gets its result here. Silo gives every play and every manual mark
// its own watch history ID, so a rewatch or a new mark is not mistaken for it.
func (s *server) notePendingCompletions(ctx context.Context, userID int, events []*pluginv1.WatchSyncEvent, behavior watchBehavior, results []*pluginv1.WatchSyncApplyResult) ([]string, []watchBehavior) {
	keys := make([]string, len(events))
	behaviors := make([]watchBehavior, len(events))
	var finished []string
	for i, event := range events {
		behaviors[i] = behavior
		if s.alreadyRetried(ctx, userID, event) {
			results[i] = &pluginv1.WatchSyncApplyResult{
				EventId: event.GetEventId(), Status: pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE,
			}
			continue
		}
		switch event.GetOperation() {
		case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP:
			if appliesWatchedState(event, behavior) {
				if keys[i] = pendingKey(userID, event); keys[i] != "" {
					finished = append(finished, keys[i])
				}
			}
		case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED:
			if key := pendingKey(userID, event); s.pending.has(ctx, key) {
				keys[i] = key
				behaviors[i].syncManualWatched = true
			}
		}
	}
	s.pending.add(ctx, finished)
	return keys, behaviors
}

// inTime ends ctx early enough for one export before the call's deadline.
func inTime(ctx context.Context, client *anilist.Client) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok {
		return context.WithDeadline(ctx, deadline.Add(-timeNeeded(client, requestsPerEvent)))
	}
	return context.WithCancel(ctx)
}

// mappingsInTime reads the mappings, which may wait for a download, leaving
// time for one export before the call's deadline.
func mappingsInTime(ctx context.Context, client *anilist.Client, read func(context.Context) (mapping.Catalog, error)) (mapping.Catalog, error) {
	ctx, cancel := inTime(ctx, client)
	defer cancel()
	return read(ctx)
}

// resolveInTime runs plan, which may ask ARM and Silo, and reports whether it
// was done in time. A service that hangs must not use up the call: once it is
// past until, or too late for another export, the events left are deferred.
// Silo gives each call a deadline, and one that misses it records nothing.
// Deferred events are handed back as rate limited, so Silo sends them again
// shortly without counting them as failures.
func resolveInTime(ctx context.Context, client *anilist.Client, until time.Time, plan func(context.Context)) bool {
	if deadlineTooClose(ctx, client, requestsPerEvent) || time.Now().After(until) {
		return false
	}
	ctx, cancel := inTime(ctx, client)
	defer cancel()
	plan(ctx)
	return ctx.Err() == nil
}

// planHeld plans an event with the held mapping files. unplaced is set instead
// when they do not place it but newer files may.
func planHeld(ctx context.Context, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, behavior watchBehavior, siloPlayed bool, shoko shokoLookup) (planned *plannedExport, result *pluginv1.WatchSyncApplyResult, unplaced bool) {
	if needsAniList(event, behavior, siloPlayed) && dataset.Unconfirmed() != nil {
		siloFailed := false
		noted := shoko
		if shoko != nil {
			noted = func(ctx context.Context, mediaItemID string) (shokoEpisode, error) {
				episode, err := shoko(ctx, mediaItemID)
				siloFailed = err != nil
				return episode, err
			}
		}
		// ARM names an anime's AniList entry but not the episode in it, which
		// newer files may, so it does not count as placing.
		planned, result = planEvent(ctx, dataset.WithoutARM(), event, behavior, siloPlayed, noted)
		if siloFailed {
			return planned, result, false // no mapping helps, and a hanging Silo is not asked twice
		}
		// Without AniBridge's file there is nothing to be newer than, and ARM
		// answers as well as it can.
		if planned == nil && (isRejected(result) || dataset.AniBridge != nil) {
			return nil, nil, true
		}
	}
	planned, result = planEvent(ctx, dataset, event, behavior, siloPlayed, shoko)
	if isRejected(result) && dataset.Unconfirmed() != nil {
		return nil, nil, true
	}
	return planned, result, false
}

func isRejected(result *pluginv1.WatchSyncApplyResult) bool {
	return result.GetStatus() == pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED
}

// deadlineTooClose reports whether the given AniList requests might not finish
// before the call's deadline, given the pacing ahead of them.
func deadlineTooClose(ctx context.Context, client *anilist.Client, requests int) bool {
	deadline, ok := ctx.Deadline()
	return ok && time.Until(deadline) < timeNeeded(client, requests)
}

// timeNeeded is the time to keep free before a call's deadline for the given
// AniList requests, with the pacing ahead of them.
func timeNeeded(client *anilist.Client, requests int) time.Duration {
	return client.EstimatedDelay(requests) + time.Duration(requests)*requestAllowance + deadlineMargin
}

func deferredResult(eventID string) *pluginv1.WatchSyncApplyResult {
	return &pluginv1.WatchSyncApplyResult{
		EventId: eventID,
		Status:  pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY,
		Fault: &pluginv1.WatchSyncFault{
			Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED,
			SafeMessage: "AniList requests are paced; the rest of this batch is sent shortly",
			RetryAfter:  durationpb.New(deferredRetryAfter),
		},
	}
}

// needsAniList reports whether an event leads to AniList requests.
func needsAniList(event *pluginv1.WatchSyncEvent, behavior watchBehavior, siloPlayed bool) bool {
	switch event.GetOperation() {
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING:
		return true
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP:
		return siloPlayed || appliesWatchedState(event, behavior)
	}
	return appliesWatchedState(event, behavior)
}

type watchBehavior struct {
	syncManualWatched   bool
	onlyExistingEntries bool
}

// watchBehaviorFromContext combines the plugin's global settings with the
// connection's own switches. A switch turned on in either place applies.
func watchBehaviorFromContext(auth *pluginv1.WatchSyncAuthenticatedContext) watchBehavior {
	behavior := watchBehaviorFromConfig(auth.GetProviderConfig())
	settings := auth.GetConnectionSettings()
	if on, _ := strconv.ParseBool(settings["sync_manual_watched"]); on {
		behavior.syncManualWatched = true
	}
	if on, _ := strconv.ParseBool(settings["only_existing_entries"]); on {
		behavior.onlyExistingEntries = true
	}
	return behavior
}

// watchBehaviorFromConfig reads the global settings. Installs from before
// Silo reported completion may still have provider.playback_completion_percent
// saved; it is ignored.
func watchBehaviorFromConfig(config *pluginv1.WatchSyncProviderConfig) watchBehavior {
	var behavior watchBehavior
	if config == nil {
		return behavior
	}
	behavior.syncManualWatched, _ = strconv.ParseBool(config.GetValues()["provider.sync_manual_watched"])
	behavior.onlyExistingEntries, _ = strconv.ParseBool(config.GetValues()["provider.only_existing_entries"])
	return behavior
}

// appliesWatchedState reports whether an event marks its item watched. Silo
// decides with its own watched threshold whether playback finished and says
// so in completed; the plugin does not second-guess it from the position.
func appliesWatchedState(event *pluginv1.WatchSyncEvent, behavior watchBehavior) bool {
	switch event.GetOperation() {
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP:
		return event.GetCompleted()
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED:
		return event.GetOrigin() == pluginv1.WatchSyncOrigin_WATCH_SYNC_ORIGIN_PLAYBACK_COMPLETION ||
			behavior.syncManualWatched
	default:
		return false
	}
}

// planEvent resolves an event to its AniList entries, or returns its result
// when it needs none. shoko, set for a connection with Silo access, reads
// episode files so Shoko VFS episodes map by AniDB.
func planEvent(ctx context.Context, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, behavior watchBehavior, siloPlayed bool, shoko shokoLookup) (*plannedExport, *pluginv1.WatchSyncApplyResult) {
	result := &pluginv1.WatchSyncApplyResult{EventId: event.GetEventId()}
	switch event.GetOperation() {
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_START,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_PAUSE:
		result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
		return nil, result
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED:
		if !appliesWatchedState(event, behavior) && !(siloPlayed && event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP) {
			result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
			return nil, result
		}
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING:
		return planRating(ctx, dataset, event)
	default:
		return nil, rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT, "AniList does not support this watch synchronization operation")
	}
	targets, failed := mappedEventTargets(ctx, dataset, event, result, shoko)
	if failed != nil {
		return nil, failed
	}
	return newPlannedExport(event, targets), nil
}

// planRating resolves a movie rating to its AniList entry.
func planRating(ctx context.Context, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent) (*plannedExport, *pluginv1.WatchSyncApplyResult) {
	result := &pluginv1.WatchSyncApplyResult{EventId: event.GetEventId()}
	if event.GetMedia().GetMediaType() != pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE {
		return nil, rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT, "AniList Sync syncs ratings for movies only")
	}
	set := event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING
	if set && (event.GetRating() < 1 || event.GetRating() > 10) {
		return nil, rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_REQUEST, "rating must be from 1 to 10")
	}
	targets, failed := mappedTargets(ctx, dataset, event, result)
	if failed != nil {
		return nil, failed
	}
	if len(targets) != 1 {
		return nil, rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT, "the movie maps to several AniList entries, so its rating is not synced")
	}
	return newPlannedExport(event, targets), nil
}

// mappedTargets resolves an event to AniList entries, or returns the result
// to send when it cannot.
func mappedTargets(ctx context.Context, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, result *pluginv1.WatchSyncApplyResult) (map[int]int, *pluginv1.WatchSyncApplyResult) {
	targets, err := resolveTargets(ctx, dataset, event.GetMedia())
	if err != nil {
		var mappingErr *mapping.TemporaryError
		if errors.As(err, &mappingErr) {
			return nil, applyErrorResult(event.GetEventId(), err)
		}
		return nil, rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_REQUEST, err.Error())
	}
	if len(targets) == 0 {
		return nil, rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT, "no unambiguous animap, AniBridge, Anime-Lists, or ARM mapping was found")
	}
	return targets, nil
}

func rejected(result *pluginv1.WatchSyncApplyResult, code pluginv1.WatchSyncFaultCode, message string) *pluginv1.WatchSyncApplyResult {
	result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED
	result.Fault = &pluginv1.WatchSyncFault{Code: code, SafeMessage: message}
	return result
}

func resolveTargets(ctx context.Context, dataset mapping.Catalog, media *pluginv1.WatchSyncMedia) (map[int]int, error) {
	if media == nil {
		return nil, errors.New("watch event has no media identity")
	}
	season, episode := int(media.GetSeasonNumber()), int(media.GetEpisodeNumber())
	ids := media.GetSeriesExternalIds()
	switch media.GetMediaType() {
	case pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE:
		season, episode = -1, 1
		ids = media.GetExternalIds()
	case pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE:
		if season < 0 || episode < 1 {
			return nil, errors.New("episode watch events require season and episode numbers")
		}
	default:
		return nil, fmt.Errorf("unsupported watch media type %q", media.GetMediaType())
	}
	targets, err := convergedMappings(ctx, dataset, ids, season, episode)
	if season >= 0 && strings.TrimSpace(ids["tvdb"]) == "" || season < 0 && strings.TrimSpace(ids["tmdb"]) == "" {
		return targets, err // animap has no TMDB shows and no IMDb IDs
	}
	return awaitAnimap(dataset, targets, err)
}

// awaitAnimap replaces the lack of a mapping with a temporary error while
// animap, which may have one, has never loaded. Silo sends the event again,
// up to five times. animap only fills in, so a mapping found is used as it is.
func awaitAnimap(dataset mapping.Catalog, targets map[int]int, err error) (map[int]int, error) {
	var temporary *mapping.TemporaryError
	if len(targets) == 0 && !errors.As(err, &temporary) {
		if unavailable := dataset.AnimapUnavailable(); unavailable != nil {
			return nil, unavailable
		}
	}
	return targets, err
}

// convergedMappings resolves a show episode or movie by its TVDB and TMDB
// IDs, which must agree, and a movie by its IMDb ID when neither maps. An
// answer from animap, which places TVDB episodes and TMDB movies, is taken
// as it is: the other ID can only reach AniBridge's or Anime-Lists' older
// placement, which animap supersedes.
func convergedMappings(ctx context.Context, dataset mapping.Catalog, ids map[string]string, season, episode int) (map[int]int, error) {
	for _, provider := range []string{"tvdb", "tmdb"} {
		if targets, ok := dataset.ResolveAnimap(provider, ids[provider], season, episode); ok {
			return targetsMap(targets), nil
		}
	}
	var resolved map[int]int
	for _, provider := range []string{"tvdb", "tmdb"} {
		providerID := strings.TrimSpace(ids[provider])
		if providerID == "" {
			continue
		}
		targets, err := dataset.Resolve(ctx, provider, providerID, season, episode)
		if err != nil {
			return nil, err
		}
		if len(targets) == 0 {
			continue
		}
		candidate := targetsMap(targets)
		if resolved != nil && !sameTargets(resolved, candidate) {
			return nil, fmt.Errorf("anime mappings disagree between provider IDs")
		}
		resolved = candidate
	}
	if resolved == nil && season < 0 && strings.TrimSpace(ids["imdb"]) != "" {
		targets, err := dataset.Resolve(ctx, "imdb", ids["imdb"], season, episode)
		if err != nil {
			return nil, err
		}
		resolved = targetsMap(targets)
	}
	return resolved, nil
}

func targetsMap(targets []mapping.Target) map[int]int {
	out := make(map[int]int, len(targets))
	for _, target := range targets {
		if target.Episode > out[target.AniListID] {
			out[target.AniListID] = target.Episode
		}
	}
	return out
}

func sameTargets(a, b map[int]int) bool {
	if len(a) != len(b) {
		return false
	}
	for id, progress := range a {
		if b[id] != progress {
			return false
		}
	}
	return true
}

// outcomeFor describes an event's result for the status page.
func outcomeFor(event *pluginv1.WatchSyncEvent, result *pluginv1.WatchSyncApplyResult) exportOutcome {
	outcome := exportOutcome{item: describeEvent(event), reason: result.GetFault().GetSafeMessage()}
	switch result.GetStatus() {
	case pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED:
		outcome.status = "applied"
	case pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE:
		outcome.status = "no change"
	case pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED:
		outcome.status = "rejected"
	default:
		outcome.status = "retry"
		if result.GetFault().GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED {
			outcome.status = "deferred"
		}
	}
	return outcome
}

func describeEvent(event *pluginv1.WatchSyncEvent) string {
	media := event.GetMedia()
	var item string
	switch media.GetMediaType() {
	case pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE:
		title := media.GetSeriesTitle()
		if title == "" {
			title = media.GetTitle()
		}
		item = fmt.Sprintf("%s S%d E%d", orUnknown(title), media.GetSeasonNumber(), media.GetEpisodeNumber())
	default:
		item = orUnknown(media.GetTitle())
		if year := media.GetYear(); year > 0 {
			item += fmt.Sprintf(" (%d)", year)
		}
	}
	switch event.GetOperation() {
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING:
		item += fmt.Sprintf(", rating %d", event.GetRating())
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING:
		item += ", rating removed"
	}
	return item
}

func orUnknown(title string) string {
	if strings.TrimSpace(title) == "" {
		return "Untitled item"
	}
	return title
}
