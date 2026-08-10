package smt

// Slot-counter invariants (2026-08-10 prod incident):
//  1. A URL with NO max key admits exactly ONE task, not unlimited.
//  2. A URL with a NEGATIVE acquired counter self-heals and admits exactly one.
//  3. Release can never push acquired below zero.
// These run against real Redis (same env the distributed suite uses) because
// the bugs lived in the Lua scripts, not in Go.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

func invariantsRedis(t *testing.T) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", DB: 13})
	if err := c.Ping(context.Background()).Err(); err != nil {
		t.Skipf("redis not available: %v", err)
	}
	return c
}

func TestAcquireWithoutMaxKeyAdmitsExactlyOne(t *testing.T) {
	c := invariantsRedis(t)
	logger := zerolog.Nop()
	rsc := NewRedisSlotCoordinator(c, "inv-test-1", &logger)
	ctx := context.Background()
	url := fmt.Sprintf("http://inv-test-nomax-%d/call", time.Now().UnixNano())

	// No SetServerMaxConcurrency call — the max key does not exist.
	if !rsc.AcquireSlot(ctx, url) {
		t.Fatalf("first acquire on unlimited-history URL should succeed")
	}
	if rsc.AcquireSlot(ctx, url) {
		t.Fatalf("second concurrent acquire admitted — missing max key must mean 1, not unlimited")
	}
	// And the admission must have been COUNTED (the old -1 path admitted
	// without INCR, which is what let releases drive the counter negative).
	got, _ := c.Get(ctx, fmt.Sprintf("smt:slots:%s:acquired", url)).Int()
	if got != 1 {
		t.Fatalf("acquired counter = %d after one admission, want 1", got)
	}
	rsc.ReleaseSlot(ctx, url)
	if got, _ := c.Get(ctx, fmt.Sprintf("smt:slots:%s:acquired", url)).Int(); got != 0 {
		t.Fatalf("acquired counter = %d after release, want 0", got)
	}
}

func TestNegativeAcquiredSelfHealsToSingleAdmission(t *testing.T) {
	c := invariantsRedis(t)
	logger := zerolog.Nop()
	rsc := NewRedisSlotCoordinator(c, "inv-test-2", &logger)
	ctx := context.Background()
	url := fmt.Sprintf("http://inv-test-neg-%d/call", time.Now().UnixNano())

	// Poisoned state as found in prod: max=1, acquired=-1.
	c.Set(ctx, fmt.Sprintf("smt:slots:%s:max", url), 1, 0)
	c.Set(ctx, fmt.Sprintf("smt:slots:%s:acquired", url), -1, 0)

	if !rsc.AcquireSlot(ctx, url) {
		t.Fatalf("acquire on healed counter should succeed")
	}
	// Old behavior: -1 -> 0 -> two admissions. Healed behavior: exactly one.
	if rsc.AcquireSlot(ctx, url) {
		t.Fatalf("negative counter admitted a second concurrent task — self-heal failed")
	}
	if got, _ := c.Get(ctx, fmt.Sprintf("smt:slots:%s:acquired", url)).Int(); got != 1 {
		t.Fatalf("acquired = %d while one task holds, want 1", got)
	}
}

func TestReleaseNeverGoesNegative(t *testing.T) {
	c := invariantsRedis(t)
	logger := zerolog.Nop()
	rsc := NewRedisSlotCoordinator(c, "inv-test-3", &logger)
	ctx := context.Background()
	url := fmt.Sprintf("http://inv-test-floor-%d/call", time.Now().UnixNano())

	c.Set(ctx, fmt.Sprintf("smt:slots:%s:max", url), 1, 0)
	// Fabricate the imbalance directly: instance shown as holder while the
	// counter is already 0 (the shape the old keyless-admission path produced).
	c.Set(ctx, fmt.Sprintf("smt:slots:%s:acquired", url), 0, 0)
	c.HSet(ctx, fmt.Sprintf("smt:slots:%s:holders", url), "inv-test-3", 1)

	rsc.ReleaseSlot(ctx, url)
	got, _ := c.Get(ctx, fmt.Sprintf("smt:slots:%s:acquired", url)).Int()
	if got < 0 {
		t.Fatalf("acquired went negative on imbalanced release: %d", got)
	}
	// The floored state must still admit exactly one, not two.
	if !rsc.AcquireSlot(ctx, url) {
		t.Fatalf("acquire after floored release should succeed")
	}
	if rsc.AcquireSlot(ctx, url) {
		t.Fatalf("floored counter still admitted two concurrent tasks")
	}
}
