package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
	"github.com/crowquillx/silo-anilist-sync/mapping"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// requestsPerEvent is the AniList requests one export usually takes: a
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
)

func (s *server) ApplyEvents(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) (*pluginv1.WatchSyncApplyEventsResponse, error) {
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
	pendingKeys, behaviors := s.notePendingCompletions(ctx, userID, events, behavior)
	needsMapping := false
	var verifiedKeys []string
	for i, event := range events {
		var err error
		verified[i], err = verifyZeroStop(ctx, auth, event)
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
	if needsMapping {
		var err error
		dataset, err = mappingsInTime(ctx, s.mappings.Dataset)
		if err != nil {
			return &pluginv1.WatchSyncApplyEventsResponse{Fault: faultFromError(err)}, nil
		}
		client = anilist.NewClient(auth.GetCredentials().GetAccessToken(), nil)
	}
	shoko := s.exportShokoLookup(auth)
	var outcomes []exportOutcome
	failure := ""
	deferred := false
	// settle notes an event's result for the status page. It returns the
	// fault for the whole batch when AniList rejected the credential.
	settle := func(i int) *pluginv1.WatchSyncFault {
		event := events[i]
		if fault := results[i].GetFault(); fault.GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL {
			// A rejected credential fails every event. Report it for the
			// whole batch so Silo keeps the events and asks for a reconnect,
			// instead of recording each one as failed.
			s.status.recordCall(ctx, userID, auth.GetCapabilityId(), auth.GetCredentials().GetAccessToken(), true, fault.GetSafeMessage())
			s.status.recordExports(ctx, userID, outcomes)
			return fault
		}
		if needsAniList(event, behaviors[i], verified[i]) || results[i].GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE {
			outcome := outcomeFor(event, results[i])
			outcomes = append(outcomes, outcome)
			if outcome.status == "retry" && failure == "" {
				failure = outcome.reason
			}
		}
		return nil
	}
	// unmapped are the events the held mappings do not cover while the last
	// check for newer ones is not done or failed. They are settled after all the others.
	var unmapped []int
	for i, event := range events {
		reachesAniList := results[i] == nil && needsAniList(event, behaviors[i], verified[i])
		if results[i] == nil {
			// Silo gives each call a deadline. Events that may not finish in
			// time are handed back as rate limited, so Silo sends them again
			// shortly without counting them as failures.
			deferred = deferred || (reachesAniList && deadlineTooClose(ctx))
			if deferred && reachesAniList {
				results[i] = deferredResult(event.GetEventId())
				continue
			}
			if reachesAniList && waitsForCheck(ctx, dataset, event, shoko) {
				unmapped = append(unmapped, i)
				continue
			}
			results[i] = applyVerifiedEvent(ctx, client, dataset, event, behaviors[i], verified[i], shoko)
		}
		if fault := settle(i); fault != nil {
			return &pluginv1.WatchSyncApplyEventsResponse{Fault: fault}, nil
		}
	}
	if len(unmapped) > 0 {
		dataset, err := mappingsInTime(ctx, s.mappings.Checked)
		for _, i := range unmapped {
			switch {
			case err != nil:
				results[i] = applyErrorResult(events[i].GetEventId(), err)
			case deadlineTooClose(ctx) && mapsEvent(ctx, dataset, events[i], shoko):
				// Not a rate limit, for which Silo would hold back the whole
				// connection: only this event has to come again.
				results[i] = applyErrorResult(events[i].GetEventId(), errNoTimeLeft)
			default:
				results[i] = applyVerifiedEvent(ctx, client, dataset, events[i], behaviors[i], verified[i], shoko)
			}
			if fault := settle(i); fault != nil {
				return &pluginv1.WatchSyncApplyEventsResponse{Fault: fault}, nil
			}
		}
	}
	var settled []string
	for i, key := range pendingKeys {
		if key != "" && pendingResultIsFinal(results[i]) {
			settled = append(settled, key)
		}
	}
	s.pending.remove(ctx, settled)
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
// when manual marks are not synced.
func (s *server) notePendingCompletions(ctx context.Context, userID int, events []*pluginv1.WatchSyncEvent, behavior watchBehavior) ([]string, []watchBehavior) {
	keys := make([]string, len(events))
	behaviors := make([]watchBehavior, len(events))
	var finished []string
	for i, event := range events {
		behaviors[i] = behavior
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

// deadlineTooClose reports whether one more export might not finish before
// the call's deadline, given the AniList pacing ahead of it.
func deadlineTooClose(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	if !ok {
		return false
	}
	return time.Until(deadline) < exportAllowance()
}

func exportAllowance() time.Duration {
	return anilist.EstimatedDelay(requestsPerEvent) + requestsPerEvent*requestAllowance + deadlineMargin
}

// errNoTimeLeft hands back an event whose mapping arrived too late in the call.
var errNoTimeLeft = &mapping.TemporaryError{Err: errors.New("newer mappings arrived too late in this call; the next sync sends it")}

// mappingsInTime reads the mappings, which may wait for a download, leaving
// time for one export before the call's deadline.
func mappingsInTime(ctx context.Context, read func(context.Context) (mapping.Catalog, error)) (mapping.Catalog, error) {
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-exportAllowance()))
		defer cancel()
	}
	return read(ctx)
}

// waitsForCheck reports whether an event is to be settled only after the check
// for newer mappings, because the held files do not place it. An answer that
// takes ARM does not count: ARM names an AniDB anime's AniList entry but not
// the episode in it, which a newer file may.
func waitsForCheck(ctx context.Context, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, shoko shokoLookup) bool {
	return dataset.Unchecked() &&
		!(mapsEvent(ctx, dataset.WithoutARM(), event, shoko) && mapsEvent(ctx, dataset, event, shoko))
}

// mapsEvent reports whether applying an event would not end in a rejection
// for its mapping. Any other outcome, such as a failed read, counts as
// mapped, as newer mappings would not change it.
func mapsEvent(ctx context.Context, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, shoko shokoLookup) bool {
	scratch := &pluginv1.WatchSyncApplyResult{}
	if isRating(event) {
		if event.GetMedia().GetMediaType() != pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE {
			return true
		}
		targets, failed := mappedTargets(ctx, dataset, event, scratch)
		return !isRejected(failed) && len(targets) < 2
	}
	_, failed := mappedEventTargets(ctx, dataset, event, scratch, shoko)
	return !isRejected(failed)
}

func isRejected(result *pluginv1.WatchSyncApplyResult) bool {
	return result.GetStatus() == pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED
}

func isRating(event *pluginv1.WatchSyncEvent) bool {
	return event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING ||
		event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING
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

func applyEvent(ctx context.Context, client *anilist.Client, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, behavior watchBehavior) *pluginv1.WatchSyncApplyResult {
	return applyVerifiedEvent(ctx, client, dataset, event, behavior, false, nil)
}

// applyVerifiedEvent applies one event. shoko, set for a connection with
// Silo access, reads episode files so Shoko VFS episodes map by AniDB.
func applyVerifiedEvent(ctx context.Context, client *anilist.Client, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, behavior watchBehavior, siloPlayed bool, shoko shokoLookup) *pluginv1.WatchSyncApplyResult {
	result := &pluginv1.WatchSyncApplyResult{EventId: event.GetEventId()}
	switch event.GetOperation() {
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_START,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_PAUSE:
		result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
		return result
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED:
		if !appliesWatchedState(event, behavior) && !(siloPlayed && event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP) {
			result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
			return result
		}
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING:
		return applyRating(ctx, client, dataset, event, behavior)
	default:
		return rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT, "AniList does not support this watch synchronization operation")
	}
	targets, failed := mappedEventTargets(ctx, dataset, event, result, shoko)
	if failed != nil {
		return failed
	}
	ids := make([]int, 0, len(targets))
	for id := range targets {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	applied := !behavior.onlyExistingEntries
	for _, id := range ids {
		if behavior.onlyExistingEntries {
			updated, err := client.AdvanceProgressIfExisting(ctx, id, targets[id])
			if err != nil {
				return applyErrorResult(event.GetEventId(), err)
			}
			applied = applied || updated
			continue
		}
		if err := client.AdvanceProgress(ctx, id, targets[id]); err != nil {
			return applyErrorResult(event.GetEventId(), err)
		}
	}
	if !applied {
		result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
		return result
	}
	result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED
	return result
}

// applyRating sets or clears a movie's AniList score.
func applyRating(ctx context.Context, client *anilist.Client, dataset mapping.Catalog, event *pluginv1.WatchSyncEvent, behavior watchBehavior) *pluginv1.WatchSyncApplyResult {
	result := &pluginv1.WatchSyncApplyResult{EventId: event.GetEventId()}
	if event.GetMedia().GetMediaType() != pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE {
		return rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT, "AniList Sync syncs ratings for movies only")
	}
	set := event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING
	if set && (event.GetRating() < 1 || event.GetRating() > 10) {
		return rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_REQUEST, "rating must be from 1 to 10")
	}
	targets, failed := mappedTargets(ctx, dataset, event, result)
	if failed != nil {
		return failed
	}
	if len(targets) != 1 {
		return rejected(result, pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT, "the movie maps to several AniList entries, so its rating is not synced")
	}
	var mediaID int
	for id := range targets {
		mediaID = id
	}
	var changed bool
	var err error
	if set {
		changed, err = client.SetScore(ctx, mediaID, int(event.GetRating()), behavior.onlyExistingEntries)
	} else {
		changed, err = client.RemoveScore(ctx, mediaID)
	}
	if err != nil {
		return applyErrorResult(event.GetEventId(), err)
	}
	result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
	if changed {
		result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED
	}
	return result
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
	return convergedMappings(ctx, dataset, ids, season, episode)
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
