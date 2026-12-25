package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
)

const (
	// maxAnimePerRead is how many anime one page read covers.
	maxAnimePerRead = 12
	// pagePause is how long pages are left alone after one failed.
	pagePause = time.Hour
)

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

	// done counts the ids finished so far.
	done    int
	changed bool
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

// exportBatch applies the events of one call, one anime after the other: it
// reads the anime, applies all its events in order, and writes the result at
// once.
//
// A page of several anime only serves to find those that need no write.
// Nothing is written on the strength of a page, and an anime it does not
// settle, for whatever reason, is read on its own as if there were no page.
type exportBatch struct {
	client       *anilist.Client
	locks        *entryLocks
	pages        *pageHints
	userID       int
	onlyExisting bool
	exports      []*plannedExport
	// writeRepeated is set once the batch has made a failed write again.
	writeRepeated bool
}

// apply runs the batch. A rejected credential ends it and is returned; the
// events finished before that still have a result.
func (b *exportBatch) apply(ctx context.Context) *pluginv1.WatchSyncFault {
	var ids []int
	for _, export := range b.exports {
		ids = append(ids, export.ids...)
	}
	// An event moves to its next anime only when the earlier ones succeeded,
	// so the anime are taken in the order of an event's own ids.
	slices.Sort(ids)
	ids = slices.Compact(ids)
	paged := 0 // how many of the ids pages have covered
	var settled map[int]bool
	for i, id := range ids {
		// A play on its own must not take more requests than its own.
		if i >= paged && len(b.exports) > 1 && len(ids)-i > 1 && b.pages.worthwhile(b.userID) {
			paged = min(i+maxAnimePerRead, len(ids))
			settled = b.settledOnPage(ctx, ids[i:paged])
		}
		if settled[id] {
			for _, export := range b.waitingFor(id) {
				export.done++
			}
			continue
		}
		if err := b.applyAnime(ctx, id); err != nil {
			return faultFromError(err)
		}
	}
	return nil
}

// waitingFor returns the events to apply to the anime.
func (b *exportBatch) waitingFor(id int) []*plannedExport {
	var waiting []*plannedExport
	for _, export := range b.exports {
		if export.err == nil && slices.Contains(export.ids, id) {
			waiting = append(waiting, export)
		}
	}
	return waiting
}

// settledOnPage reads the anime as one page and returns those whose entry
// already has all that their events would write.
func (b *exportBatch) settledOnPage(ctx context.Context, ids []int) map[int]bool {
	if deadlineTooClose(ctx, b.client, 1+requestsPerEvent) {
		return nil
	}
	entries, err := b.client.ReadMediaEntries(ctx, ids)
	if err != nil {
		b.pages.failed()
		return nil
	}
	settled := make(map[int]bool)
	for _, id := range ids {
		entry := entries[id]
		if entry != nil && !slices.ContainsFunc(b.waitingFor(id), func(export *plannedExport) bool {
			changed, err := b.change(entry, export.event, export.targets[id])
			return changed || err != nil
		}) {
			settled[id] = true
		}
	}
	b.pages.learn(b.userID, len(settled) > 0)
	return settled
}

// applyAnime applies the waiting events to an anime. It returns only a
// rejected credential, which leaves them unfinished.
func (b *exportBatch) applyAnime(ctx context.Context, id int) error {
	waiting := b.waitingFor(id)
	if len(waiting) == 0 {
		return nil
	}
	unlock, err := b.lock(ctx, id)
	defer unlock()
	relying, written := waiting, false
	changedBefore := make(map[*plannedExport]bool)
	for _, export := range waiting {
		changedBefore[export] = export.changed
	}
	if err == nil {
		relying, written, err = b.applyTogether(ctx, id, waiting)
	}
	if written && err != nil {
		switch faultFromError(err).GetCode() {
		case pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY:
			// The write may have arrived although its answer did not. A new
			// read shows it, and only what is missing is written again.
			if !b.writeRepeated && !errors.Is(err, errDeferred) && !deadlineTooClose(ctx, b.client, requestsPerEvent) {
				b.writeRepeated = true
				relying, _, err = b.applyTogether(ctx, id, relying)
			}
		case pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT:
			// AniList refused what the events add up to, perhaps because of
			// one of them, so each gets a read and a write of its own.
			if len(relying) > 1 {
				for _, export := range relying {
					export.changed = changedBefore[export]
					err = errDeferred
					if !deadlineTooClose(ctx, b.client, requestsPerEvent) {
						_, _, err = b.applyTogether(ctx, id, []*plannedExport{export})
					}
					if isInvalidCredential(err) {
						return err
					}
					if err != nil {
						export.err = err
					}
				}
				relying, err = nil, nil
			}
		}
	}
	if isInvalidCredential(err) {
		return err
	}
	if err != nil {
		for _, export := range relying {
			export.err = err
		}
	}
	for _, export := range waiting {
		if export.err == nil {
			export.done++
		}
	}
	return nil
}

// applyTogether reads the anime, applies the events in order and writes the
// result once. An event the entry rules out ends with that error. For any
// other error it returns the events that share it, and whether it came from
// the write.
func (b *exportBatch) applyTogether(ctx context.Context, id int, exports []*plannedExport) (relying []*plannedExport, written bool, err error) {
	entry, err := b.client.ReadMediaEntry(ctx, id)
	if err != nil {
		return exports, false, err
	}
	ruledOut := false
	for _, export := range exports {
		changed, err := b.change(entry, export.event, export.targets[id])
		if err != nil {
			export.err, ruledOut = err, true
			continue
		}
		export.changed = export.changed || changed
		// An event that found its progress already there because of an
		// earlier event depends on that event's write as well.
		if entry.Changed() {
			relying = append(relying, export)
		}
	}
	if !entry.Changed() {
		if entry.Listed() && !ruledOut {
			b.pages.learn(b.userID, true) // a page could have settled it
		}
		return nil, false, nil
	}
	if deadlineTooClose(ctx, b.client, 1) {
		return relying, false, errDeferred
	}
	return relying, true, b.client.SaveMediaEntry(ctx, entry)
}

// lock takes the anime's lock, giving up while the call can still answer.
func (b *exportBatch) lock(ctx context.Context, id int) (func(), error) {
	waitCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithDeadline(ctx, deadline.Add(-timeNeeded(b.client, requestsPerEvent)))
		defer cancel()
	}
	unlock, err := b.locks.lock(waitCtx, b.userID, id)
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
	if errors.Is(export.err, errDeferred) {
		return deferredResult(eventID)
	}
	if export.err != nil {
		return applyErrorResult(eventID, export.err)
	}
	if export.done < len(export.ids) {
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

// pageHints remembers whether page reads are of use. A page costs a request
// and saves one for every anime it settles, so an account's anime are read as
// pages only after one of them needed no write, and until a page settles
// none. The zero value is ready.
type pageHints struct {
	mu         sync.Mutex
	pays       map[int]bool
	pausedTill time.Time
}

func (p *pageHints) worthwhile(userID int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pays[userID] && !time.Now().Before(p.pausedTill)
}

func (p *pageHints) learn(userID int, pays bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pays == nil {
		p.pays = make(map[int]bool)
	}
	p.pays[userID] = pays
}

// failed pauses pages for every account, in case AniList no longer answers
// them.
func (p *pageHints) failed() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pausedTill = time.Now().Add(pagePause)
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

// lock locks an account's entry. The returned function unlocks it, and does
// nothing after an error.
func (l *entryLocks) lock(ctx context.Context, userID, mediaID int) (func(), error) {
	key := entryKey{userID, mediaID}
	for {
		l.mu.Lock()
		released, busy := l.held[key]
		if !busy {
			if l.held == nil {
				l.held = make(map[entryKey]chan struct{})
			}
			released = make(chan struct{})
			l.held[key] = released
			l.mu.Unlock()
			return func() {
				l.mu.Lock()
				defer l.mu.Unlock()
				delete(l.held, key)
				close(released)
			}, nil
		}
		l.mu.Unlock()
		select {
		case <-released:
		case <-ctx.Done():
			return func() {}, ctx.Err()
		}
	}
}
