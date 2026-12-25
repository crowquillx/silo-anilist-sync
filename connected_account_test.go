package main

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
)

func TestGetAccountReusesTheAccountThatJustConnectedOnce(t *testing.T) {
	onSimulatedTime(t, func(t *testing.T) {
		fake := &fakeAniList{}
		fake.serve(t, func(_ graphQLRequest, w http.ResponseWriter) {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"errors": []map[string]any{{"message": "Invalid token"}}})
		})
		seen := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		srv := &server{status: &statusStore{now: func() time.Time { return seen }}}
		request := &pluginv1.WatchSyncGetAccountRequest{Context: authContext("7")}
		srv.onAuthorized(context.Background(), anilist.Account{
			ID: 7, Name: "tester", AvatarURL: "http://x/y.png", ProfileURL: "https://anilist.co/user/tester",
		}, "token")

		seen = seen.Add(time.Second)
		resp, err := srv.GetAccount(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		account := resp.GetAccount()
		if resp.GetFault() != nil || account.GetExternalSubject() != "7" || account.GetUsername() != "tester" ||
			account.GetAvatarUrl() != "http://x/y.png" || account.GetProfileUrl() != "https://anilist.co/user/tester" {
			t.Fatalf("response = %#v", resp)
		}
		if len(fake.requests) != 0 {
			t.Fatalf("GetAccount sent %d AniList requests right after connecting", len(fake.requests))
		}
		_, accounts := srv.status.snapshot(context.Background())
		if len(accounts) != 1 || accounts[0].Name != "tester" || accounts[0].Capability != "anilist" || !accounts[0].LastSeenAt.Equal(seen) {
			t.Fatalf("status = %#v", accounts)
		}

		// The token was revoked in the meantime, so the next call must notice.
		resp, err = srv.GetAccount(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL || len(fake.requests) != 1 {
			t.Fatalf("fault = %#v after %d requests", resp.GetFault(), len(fake.requests))
		}
		if _, accounts = srv.status.snapshot(context.Background()); !accounts[0].NeedsReconnect {
			t.Fatal("a revoked token did not flag the account for reconnecting")
		}
	})
}

func TestConnectedAccountIsOnlyForItsTokenAndExpires(t *testing.T) {
	var connected connectedAccounts
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	connected.put("a", anilist.Account{ID: 1}, start)
	connected.put("b", anilist.Account{ID: 2}, start)
	if account, ok := connected.take("other", start); ok {
		t.Fatalf("another token got %#v", account)
	}
	if account, ok := connected.take("a", start.Add(connectedAccountMaxAge-time.Second)); !ok || account.ID != 1 {
		t.Fatalf("account = %#v, %v", account, ok)
	}
	if account, ok := connected.take("b", start.Add(connectedAccountMaxAge)); ok {
		t.Fatalf("an expired entry returned %#v", account)
	}
}

func TestConnectedAccountsAreBounded(t *testing.T) {
	var connected connectedAccounts
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range maxConnectedAccounts + 5 {
		connected.put(strconv.Itoa(i), anilist.Account{ID: i + 1}, start)
	}
	if len(connected.accounts) != maxConnectedAccounts {
		t.Fatalf("kept %d accounts, want %d", len(connected.accounts), maxConnectedAccounts)
	}
	// Expired accounts make room for new ones.
	connected.put("new", anilist.Account{ID: 99}, start.Add(connectedAccountMaxAge))
	if account, ok := connected.take("new", start.Add(connectedAccountMaxAge)); !ok || account.ID != 99 || len(connected.accounts) != 0 {
		t.Fatalf("account = %#v, %v with %d left", account, ok, len(connected.accounts))
	}
}

func TestConnectedAccountIsTakenOnceByConcurrentCalls(t *testing.T) {
	var connected connectedAccounts
	now := time.Now()
	connected.put("token", anilist.Account{ID: 7}, now)
	var taken atomic.Int32
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			connected.put("other"+strconv.Itoa(i), anilist.Account{ID: 100 + i}, now)
			if _, ok := connected.take("token", now); ok {
				taken.Add(1)
			}
		})
	}
	wg.Wait()
	if taken.Load() != 1 {
		t.Fatalf("the account was handed over %d times", taken.Load())
	}
}
