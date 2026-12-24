package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
)

// maxAnimePerRead is how many anime one read covers. They stay locked until
// written, so it also bounds how long a play that finishes meanwhile waits:
// one read and twelve paced writes, well under Silo's 120 s call deadline. Two
// reads cover a full batch of max_batch_size events.
const maxAnimePerRead = 12

// errDeferred marks an anime the call has no time left for.
var errDeferred = errors.New("deferred to a later call")

// plannedExport is an event resolved to AniList entries, and its progress
// through an exportBatch.
type plannedExport struct {
	event *pluginv1.WatchSyncEvent
	// targets maps AniList IDs to the progress watched; ids are its keys in
	// ascending order, the order the event is applied in.
	targets map[int]int
	ids     []int

	// tried counts the ids applied to the local entries so far.
	tried   int
	changed bool
	// needs are the anime whose write the event's result depends on.
	needs []int
	// err ends the event.
	err error
}

func newPlannedExport(event *pluginv1.WatchSyncEvent, targets map[int]int) *plannedExport {
	export := &plannedExport{event: event, targets: targets}
	for id := range targets {
		export.ids = append(export.ids, id)
	}
	slices.Sort(export.ids)
	return export
}

// exportBatch applies the events of one call. It reads each anime once,
// applies the events in order to that copy, and writes each changed anime once.
type exportBatch struct {
	client       *anilist.Client
	locks        *entryLocks
	userID       int
	onlyExisting bool
	exports      []*plannedExport
	// unwritten are the changed anime whose write has not ended.
	unwritten map[int]bool
}

// apply runs the batch. A rejected credential ends it and is returned; the
// events finished before that still have a result.
func (b *exportBatch) apply(ctx context.Context) *pluginv1.WatchSyncFault {
	b.unwritten = make(map[int]bool)
	var ids []int
	for _, export := range b.exports {
		ids = append(ids, export.ids...)
	}
	// An event moves to its next anime only when the earlier ones succeeded,
	// so the anime are taken in the order of an event's own ids.
	slices.Sort(ids)
	for chunk := range slices.Chunk(slices.Compact(ids), maxAnimePerRead) {
		if err := b.applyAnime(ctx, chunk); err != nil {
			return faultFromError(err)
		}
	}
	return nil
}

// applyAnime applies every event's changes to the given anime. It returns an
// error only for a rejected credential; any other error stays with the events
// it concerns.
func (b *exportBatch) applyAnime(ctx context.Context, ids []int) error {
	ids = slices.DeleteFunc(slices.Clone(ids), func(id int) bool {
		return !slices.ContainsFunc(b.exports, func(e *plannedExport) bool { return e.err == nil && slices.Contains(e.ids, id) })
	})
	if len(ids) == 0 {
		return nil
	}
	unlock, err := b.lock(ctx, ids)
	defer unlock(ids...)
	entries, failed := make(map[int]*anilist.MediaEntry), make(map[int]error)
	if err == nil {
		entries, failed, err = b.read(ctx, ids)
	}
	if isInvalidCredential(err) {
		return err
	}
	if err != nil {
		for _, id := range ids {
			failed[id] = err
		}
	}

	var order []int
	for _, export := range b.exports {
		for export.err == nil && export.tried < len(export.ids) && slices.Contains(ids, export.ids[export.tried]) {
			id := export.ids[export.tried]
			if export.err = failed[id]; export.err != nil {
				break
			}
			var changed bool
			if changed, export.err = b.change(entries[id], export.event, export.targets[id]); export.err != nil {
				break
			}
			export.tried++
			export.changed = export.changed || changed
			// An event that found its progress already there because of an
			// earlier event depends on that event's write as well.
			if entries[id].Changed() {
				export.needs = append(export.needs, id)
				if !b.unwritten[id] {
					b.unwritten[id] = true
					order = append(order, id)
				}
			}
		}
	}
	for _, id := range ids {
		if !b.unwritten[id] {
			unlock(id)
		}
	}

	for _, id := range order {
		err := errDeferred
		if !deadlineTooClose(ctx, b.client, 1) {
			err = b.client.SaveMediaEntry(ctx, entries[id])
		}
		if isInvalidCredential(err) {
			return err
		}
		unlock(id)
		delete(b.unwritten, id)
		failed[id] = err
	}
	// A failed write outranks a later rejection of the same event: the event
	// must come back so that write is repeated.
	for _, export := range b.exports {
		for _, id := range export.needs {
			if failed[id] != nil {
				export.err = failed[id]
				break
			}
		}
	}
	return nil
}

// lock takes the anime's locks, giving up while the call can still answer.
func (b *exportBatch) lock(ctx context.Context, ids []int) (func(...int), error) {
	waitCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithDeadline(ctx, deadline.Add(-timeNeeded(b.client, requestsPerEvent)))
		defer cancel()
	}
	unlock, err := b.locks.lock(waitCtx, b.userID, ids)
	switch {
	case err != nil && ctx.Err() == nil:
		err = errDeferred
	case err != nil:
		err = fmt.Errorf("wait for another AniList update: %w", err)
	case deadlineTooClose(ctx, b.client, requestsPerEvent):
		err = errDeferred
	}
	return unlock, err
}

// read returns the anime's entries, and an error for each it could not read.
func (b *exportBatch) read(ctx context.Context, ids []int) (map[int]*anilist.MediaEntry, map[int]error, error) {
	entries, failed := make(map[int]*anilist.MediaEntry), make(map[int]error)
	if len(ids) > 1 {
		page, err := b.client.ReadMediaEntries(ctx, ids)
		// An error that retrying cannot fix would reject every event, so it
		// has to come from the anime's own read below.
		if err != nil && faultFromError(err).GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT {
			return entries, failed, err
		}
		if err == nil {
			entries = page
		}
	}
	// AniList does not say why a page lacks an anime. Reading it on its own
	// gives the reason, or the entry.
	for _, id := range ids {
		if entries[id] != nil {
			continue
		}
		if len(ids) > 1 && deadlineTooClose(ctx, b.client, 1) {
			failed[id] = errDeferred
			continue
		}
		entry, err := b.client.ReadMediaEntry(ctx, id)
		if isInvalidCredential(err) {
			return entries, failed, err
		}
		if err != nil {
			failed[id] = err
			continue
		}
		entries[id] = entry
	}
	return entries, failed, nil
}

func (b *exportBatch) change(entry *anilist.MediaEntry, event *pluginv1.WatchSyncEvent, progress int) (bool, error) {
	switch event.GetOperation() {
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING:
		return entry.SetScore(int(event.GetRating()), b.onlyExisting)
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING:
		return entry.RemoveScore(), nil
	}
	return entry.AdvanceProgress(progress, b.onlyExisting)
}

// result is an event's outcome, or nil while it is not finished.
func (b *exportBatch) result(export *plannedExport) *pluginv1.WatchSyncApplyResult {
	eventID := export.event.GetEventId()
	if slices.ContainsFunc(export.needs, func(id int) bool { return b.unwritten[id] }) {
		return nil
	}
	if errors.Is(export.err, errDeferred) {
		return deferredResult(eventID)
	}
	if export.err != nil {
		return applyErrorResult(eventID, export.err)
	}
	if export.tried < len(export.ids) {
		return nil
	}
	result := &pluginv1.WatchSyncApplyResult{EventId: eventID, Status: pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE}
	// A watched event for an entry that is already ahead counts as applied. A
	// rating, or an event for an anime kept off the list, does not.
	if export.changed || (!isRating(export.event) && !b.onlyExisting) {
		result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED
	}
	return result
}

func isRating(event *pluginv1.WatchSyncEvent) bool {
	return event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SET_RATING ||
		event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_REMOVE_RATING
}

func isInvalidCredential(err error) bool {
	return err != nil && faultFromError(err).GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL
}

type entryKey struct{ userID, mediaID int }

// entryLocks lets one call at a time work on an account's entry, from its read
// to its write. Without it a play that finishes while a batch runs could have
// its progress lowered by the batch's older copy. The zero value is ready.
type entryLocks struct {
	mu sync.Mutex
	// held has a channel per locked entry, closed when it is unlocked.
	held map[entryKey]chan struct{}
}

// lock locks the account's entries. The IDs must be in ascending order, so
// that two calls never wait for each other. The returned function unlocks
// some of them; unlocking one again does nothing. It must be called even
// after an error, which leaves the entries locked so far locked.
func (l *entryLocks) lock(ctx context.Context, userID int, ids []int) (func(...int), error) {
	mine := make(map[entryKey]chan struct{}, len(ids))
	unlock := func(ids ...int) {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, id := range ids {
			key := entryKey{userID, id}
			if released, ok := mine[key]; ok {
				close(released)
				delete(mine, key)
				delete(l.held, key)
			}
		}
	}
	for _, id := range ids {
		key := entryKey{userID, id}
		for mine[key] == nil {
			l.mu.Lock()
			released, busy := l.held[key]
			if !busy {
				if l.held == nil {
					l.held = make(map[entryKey]chan struct{})
				}
				mine[key] = make(chan struct{})
				l.held[key] = mine[key]
			}
			l.mu.Unlock()
			if !busy {
				break
			}
			select {
			case <-released:
			case <-ctx.Done():
				return unlock, ctx.Err()
			}
		}
	}
	return unlock, nil
}
