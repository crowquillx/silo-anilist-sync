package main

import (
	"crypto/sha256"
	"sync"
	"time"

	"github.com/crowquillx/silo-anilist-sync/anilist"
)

const (
	connectedAccountMaxAge = 30 * time.Second
	maxConnectedAccounts   = 32
)

// connectedAccounts hands the account that validated a new token to the
// GetAccount call Silo makes right after, which would otherwise wait for the
// shared AniList pacing to ask the same question again. Each account is handed
// over once and only briefly, so later calls still notice a revoked token. The
// zero value is ready to use.
type connectedAccounts struct {
	mu sync.Mutex
	// accounts is keyed by token hash, so tokens are not kept.
	accounts map[[sha256.Size]byte]connectedAccount
}

type connectedAccount struct {
	account     anilist.Account
	validatedAt time.Time
}

func (c *connectedAccounts) put(token string, account anilist.Account, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, connected := range c.accounts {
		if now.Sub(connected.validatedAt) >= connectedAccountMaxAge {
			delete(c.accounts, key)
		}
	}
	// Past the limit, GetAccount asks AniList itself.
	if len(c.accounts) >= maxConnectedAccounts {
		return
	}
	if c.accounts == nil {
		c.accounts = make(map[[sha256.Size]byte]connectedAccount)
	}
	c.accounts[sha256.Sum256([]byte(token))] = connectedAccount{account: account, validatedAt: now}
}

func (c *connectedAccounts) take(token string, now time.Time) (anilist.Account, bool) {
	key := sha256.Sum256([]byte(token))
	c.mu.Lock()
	defer c.mu.Unlock()
	connected, ok := c.accounts[key]
	delete(c.accounts, key)
	if !ok || now.Sub(connected.validatedAt) >= connectedAccountMaxAge {
		return anilist.Account{}, false
	}
	return connected.account, true
}
