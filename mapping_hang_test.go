package main

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/internal/testhttp"
)

// armEpisode is an episode of a show that only ARM can place, or with mapped
// set one that AniBridge places too, by its other ID.
func armEpisode(n int, mapped bool) *pluginv1.WatchSyncEvent {
	event := episodeEvent(fmt.Sprint("arm", n), 1)
	event.Media.SeriesExternalIds = map[string]string{"tmdb": fmt.Sprint(3000 + n)}
	if mapped {
		event.Media.SeriesExternalIds["tvdb"] = "100"
	}
	return event
}

// armShows are Anime-Lists' rows for the episodes of armEpisode.
func armShows(count int) string {
	var rows strings.Builder
	for n := range count {
		fmt.Fprintf(&rows, `<anime anidbid="%d" tmdbtv="%d" tmdbseason="1"/>`, 5000+n, 3000+n)
	}
	return rows.String()
}

// outcomes counts a response's results: applied, handed back as deferred,
// which uses none of Silo's attempts, handed back as failed, and rejected.
func outcomes(response *pluginv1.WatchSyncApplyEventsResponse) (applied, deferred, failed, rejected int) {
	for _, result := range response.GetResults() {
		switch {
		case result.GetStatus() == statusApplied:
			applied++
		case result.GetFault().GetCode() == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED:
			deferred++
		case result.GetStatus() == statusRetry:
			failed++
		case result.GetStatus() == statusRejected:
			rejected++
		}
	}
	return
}

// While ARM hangs, a call answers well before Silo's deadline: what the files
// map is written, and episodes ARM was not asked about use no attempt.
func TestHangingARMLeavesTheCallTimeToAnswer(t *testing.T) {
	const others = 11
	for _, tc := range []struct {
		name            string
		age             time.Duration // of the copy when the call starts
		mapped          int           // of the episodes, by AniBridge as well
		applied, failed int
		took            time.Duration
	}{
		{"files just checked", 10 * time.Second, 0, 1, 2, time.Minute},
		{"files to be checked", 10 * time.Hour, 0, 1, 2, time.Minute},
		// ARM is asked in both loops.
		{"ARM hangs before and after the check", 10 * time.Hour, 1, 1, 3, 90 * time.Second},
	} {
		dir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			host := &mappingHost{body: mappingsBefore, lists: armShows(others)}
			first, _ := host.start(t, dir)
			if _, err := first.mappings.Dataset(context.Background()); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(tc.age)
			srv, _ := host.start(t, dir)
			host.armWait, host.wait = time.Hour, time.Second
			if tc.age > confirmed {
				// The check at start is over, so that the call's own is seen.
				srv.mappings.LoadSaved()
				time.Sleep(2 * confirmed)
			}
			events := []*pluginv1.WatchSyncEvent{moviePlay(mappedFilm)}
			for n := range others {
				events = append(events, armEpisode(n, n < tc.mapped))
			}
			ctx, cancel := context.WithTimeout(context.Background(), siloCall)
			defer cancel()
			started := time.Now()
			response := applyBatch(t, srv, ctx, events...)
			took := time.Since(started)
			applied, deferred, failed, rejected := outcomes(response)
			if ctx.Err() != nil || took < tc.took || took > tc.took+10*time.Second || applied != tc.applied || failed != tc.failed || rejected != 0 || deferred != others-tc.failed {
				t.Errorf("%s: %d applied, %d deferred, %d failed and %d rejected after %s (%v)", tc.name, applied, deferred, failed, rejected, took, ctx.Err())
			}
		})
	}
}

// A hanging answer that would leave no time to write is cut off. The files'
// plays before it are still written, and the episode uses no attempt.
func TestHangingARMIsCutOffInTimeToWrite(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		host := &mappingHost{body: mappingsBefore, lists: armShows(1), armWait: time.Hour}
		srv, _ := host.start(t, dir)
		if _, err := srv.mappings.Dataset(context.Background()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		response := applyBatch(t, srv, ctx, moviePlay(mappedFilm), armEpisode(0, false))
		if applied, deferred, _, _ := outcomes(response); applied != 1 || deferred != 1 || ctx.Err() != nil {
			t.Fatalf("response = %v (%v)", response, ctx.Err())
		}
	})
}

// confirmed is longer than a check of the mapping files counts as current.
const confirmed = time.Minute + time.Second

// While Silo's file lookup hangs, the call answers in time as well, and an
// episode is asked for once.
func TestHangingSiloLeavesTheCallTimeToAnswer(t *testing.T) {
	for _, age := range []time.Duration{10 * time.Second, 10 * time.Hour} {
		dir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			host := oldCopy(t, dir, age)
			var asked atomic.Int32
			silo := testhttp.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				asked.Add(1)
				<-r.Context().Done()
			}))
			defer silo.Close()
			srv, _ := host.start(t, dir)
			if age > confirmed {
				srv.mappings.LoadSaved() // the check at start
				time.Sleep(2 * confirmed)
			}
			auth := authContext("7")
			auth.CapabilityId = siloVerifiedCapability
			auth.Credentials.SecretAttributes = map[string]string{"silo.base_url": silo.URL, "silo.api_key": "key", "silo.profile_id": "profile"}
			events := []*pluginv1.WatchSyncEvent{moviePlay(mappedFilm)}
			for n := range 20 {
				event := episodeEvent(fmt.Sprint(n), 1)
				event.Media.MediaItemId = fmt.Sprint("item", n)
				events = append(events, event)
			}
			ctx, cancel := context.WithTimeout(context.Background(), siloCall)
			defer cancel()
			started := time.Now()
			response, err := srv.ApplyEvents(ctx, &pluginv1.WatchSyncApplyEventsRequest{Context: auth, Events: events})
			if err != nil {
				t.Fatal(err)
			}
			applied, deferred, failed, _ := outcomes(response)
			if took := time.Since(started); took > time.Minute || applied != 1 || deferred == 0 || failed != int(asked.Load()) || failed+deferred != 20 {
				t.Errorf("copy checked %s ago: %d applied, %d deferred and %d failed after %d lookups and %s", age, applied, deferred, failed, asked.Load(), took)
			}
		})
	}
}

// The check for a play the files lack starts before the other plays are
// written, so a slow AniList cannot take its time. When nothing is left of the
// call, the play waits for the next one without using an attempt.
func TestCheckStartsBeforeTheOtherPlaysAreWritten(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration // of AniList's answers
		want  []string
	}{
		// The check is over for more than a minute when it is needed.
		{"slow", 17 * time.Second, []string{"applied", "applied", "applied"}},
		{"too slow", 27 * time.Second, []string{"deferred", "applied", "applied"}},
	} {
		dir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			host := oldCopy(t, dir, 10*time.Hour)
			host.body = mappingsBefore
			srv, fake := host.start(t, dir)
			srv.mappings.LoadSaved()
			time.Sleep(2 * confirmed)
			synctest.Wait()
			host.body, host.requests, host.wait, fake.delay = mappingsAfter, 0, 5*time.Second, tc.delay
			ctx, cancel := context.WithTimeout(context.Background(), siloCall)
			defer cancel()
			done := make(chan *pluginv1.WatchSyncApplyEventsResponse)
			go func() {
				done <- applyBatch(t, srv, ctx, moviePlay(newFilm), moviePlay(mappedFilm), showEvent("show", 100, 1))
			}()
			time.Sleep(time.Second)
			synctest.Wait()
			host.mu.Lock()
			if host.requests != 2 {
				t.Errorf("%s: %d mapping requests while the other play is written, want 2", tc.name, host.requests)
			}
			host.mu.Unlock()
			response := <-done
			synctest.Wait()
			if host.requests != 2 {
				t.Errorf("%s: %d mapping requests in the call, want one check", tc.name, host.requests)
			}
			var got []string
			for _, result := range response.GetResults() {
				applied, deferred, _, _ := outcomes(&pluginv1.WatchSyncApplyEventsResponse{Results: []*pluginv1.WatchSyncApplyResult{result}})
				got = append(got, map[bool]string{true: "applied", false: map[bool]string{true: "deferred", false: "failed"}[deferred == 1]}[applied == 1])
			}
			if !slices.Equal(got, tc.want) || ctx.Err() != nil {
				t.Errorf("%s: %v, want %v (%v)", tc.name, got, tc.want, ctx.Err())
			}
		})
	}
}

// A call without time for one export does not wait for the mappings.
func TestCallWithoutTimeDoesNotReadTheMappings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host := &mappingHost{body: mappingsBefore, wait: 20 * time.Second}
		srv, _ := host.start(t, "")
		ctx, cancel := context.WithTimeout(context.Background(), deadlineMargin)
		defer cancel()
		started := time.Now()
		response := applyBatch(t, srv, ctx, moviePlay(mappedFilm), moviePlay(newFilm))
		if _, deferred, _, _ := outcomes(response); deferred != 2 || time.Since(started) != 0 || host.requests != 0 {
			t.Fatalf("after %s and %d mapping requests: %v", time.Since(started), host.requests, response)
		}
	})
}

// A play tried every two minutes during an outage does not make the host be
// asked that often, nor a file that keeps breaking off be downloaded.
func TestFrequentRetriesRespectTheHostsBackoff(t *testing.T) {
	for _, state := range []string{"refusing", "dropped"} {
		dir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			host := oldCopy(t, dir, 10*time.Hour)
			srv, _ := host.start(t, dir)
			host.state = state
			var hours []int
			for range 4 {
				synctest.Wait()
				host.requests = 0
				for range 30 {
					if got := answers(t, srv, moviePlay(newFilm))[0]; got != "retry" {
						t.Fatalf("%s: %s", state, got)
					}
					time.Sleep(2 * time.Minute)
				}
				synctest.Wait()
				hours = append(hours, host.requests)
			}
			// Both files count.
			if hours[0] > 12 || hours[2] > 4 || hours[3] > 4 {
				t.Errorf("%s: %v mapping requests an hour", state, hours)
			}
			t.Logf("%s: %v mapping requests an hour", state, hours)
			synctest.Wait()
			host.state = ""
			back := time.Now()
			for answers(t, srv, moviePlay(newFilm))[0] != "applied" {
				time.Sleep(2 * time.Minute)
			}
			if waited := time.Since(back); waited > time.Hour+2*time.Minute {
				t.Errorf("%s: applied %s after the host was back", state, waited)
			}
		})
	}
}
