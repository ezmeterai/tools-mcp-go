package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTTLCache_ExpiryAndSingleflight(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	c := NewTTLCache[string]()
	c.nowFn = func() time.Time { return now }

	var calls atomic.Int32
	loader := func(ctx context.Context) (string, error) {
		calls.Add(1)
		time.Sleep(20 * time.Millisecond)
		return "loaded-value", nil
	}

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			val, err := c.GetOrLoad(context.Background(), "flip", 300*time.Second, loader)
			if err != nil || val != "loaded-value" {
				t.Errorf("unexpected result: val=%q err=%v", val, err)
			}
		}()
	}
	wg.Wait()

	if calls.Load() != 1 {
		t.Fatalf("expected singleflight loader to run once, ran %d times", calls.Load())
	}

	// Hit before expiry
	val, ok := c.Get("flip")
	if !ok || val != "loaded-value" {
		t.Fatalf("expected cache hit, got ok=%v val=%q", ok, val)
	}

	// Advance clock past TTL
	now = now.Add(301 * time.Second)
	if _, ok := c.Get("flip"); ok {
		t.Fatalf("expected cache miss after expiry")
	}

	// Reload after expiry
	val2, err := c.GetOrLoad(context.Background(), "flip", 300*time.Second, loader)
	if err != nil || val2 != "loaded-value" {
		t.Fatalf("unexpected reload result: val=%q err=%v", val2, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 total loader calls, got %d", calls.Load())
	}
}
