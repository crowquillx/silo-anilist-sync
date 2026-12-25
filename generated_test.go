package main

import (
	"fmt"
	"os"
	"runtime/debug"
	"strconv"
	"testing"

	"github.com/crowquillx/silo-anilist-sync/mapping"
)

func TestMain(m *testing.M) {
	// The tests keep little memory and allocate a lot, so with the default
	// half of their time goes to collecting it.
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(400)
	}
	// They also use mapping files of a few rows.
	mapping.MinRows.AniBridge, mapping.MinRows.AnimeLists = 0, 0
	os.Exit(m.Run())
}

// generated runs a test of random cases with several seeds at once and waits
// for them. TEST_ROUNDS=20 go test . takes 20 times as many seeds.
func generated(t *testing.T, seeds int64, test func(t *testing.T, seed int64)) {
	t.Helper()
	if value := os.Getenv("TEST_ROUNDS"); value != "" {
		rounds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || rounds < 1 {
			t.Fatalf("TEST_ROUNDS = %q", value)
		}
		seeds *= rounds
	}
	t.Run("seeds", func(t *testing.T) {
		for seed := range seeds {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				test(t, seed)
			})
		}
	})
}
