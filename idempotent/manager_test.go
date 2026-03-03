package idempotent

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDoSharesConcurrentCalls(t *testing.T) {
	mgr := New()
	defer mgr.Close()

	var executions atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup

	results := make([]any, 1000)
	errs := make([]error, 1000)

	for i := 0; i < len(results); i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = mgr.Do(context.Background(), "same-key", func(ctx context.Context) (any, error) {
				executions.Add(1)
				time.Sleep(20 * time.Millisecond)
				return "ok", nil
			})
		}(i)
	}

	close(start)
	wg.Wait()

	if got := executions.Load(); got != 1 {
		t.Fatalf("expected one execution, got %d", got)
	}

	for i, result := range results {
		if errs[i] != nil {
			t.Fatalf("call %d returned error: %v", i, errs[i])
		}
		if result != "ok" {
			t.Fatalf("call %d returned %v", i, result)
		}
	}

	stats := mgr.Stats()
	if stats.Executions != 1 {
		t.Fatalf("expected one execution in stats, got %d", stats.Executions)
	}
	if stats.SharedHits != uint64(len(results)-1) {
		t.Fatalf("expected %d shared hits, got %d", len(results)-1, stats.SharedHits)
	}
}

func TestDoUsesTTLCache(t *testing.T) {
	mgr := New(WithTTL(80*time.Millisecond), WithCleanerInterval(10*time.Millisecond), WithShards(8))
	defer mgr.Close()

	var executions atomic.Int32

	run := func() (any, error) {
		return mgr.Do(context.Background(), "cache-key", func(ctx context.Context) (any, error) {
			executions.Add(1)
			return "cached", nil
		})
	}

	first, err := run()
	if err != nil || first != "cached" {
		t.Fatalf("first call = (%v, %v)", first, err)
	}

	second, err := run()
	if err != nil || second != "cached" {
		t.Fatalf("second call = (%v, %v)", second, err)
	}

	if got := executions.Load(); got != 1 {
		t.Fatalf("expected one execution before ttl expires, got %d", got)
	}

	time.Sleep(100 * time.Millisecond)

	third, err := run()
	if err != nil || third != "cached" {
		t.Fatalf("third call = (%v, %v)", third, err)
	}

	if got := executions.Load(); got != 2 {
		t.Fatalf("expected second execution after ttl expiry, got %d", got)
	}

	stats := mgr.Stats()
	if stats.CacheHits == 0 {
		t.Fatalf("expected cache hit to be recorded")
	}
}

func TestWaiterCancellationDoesNotCancelExecution(t *testing.T) {
	mgr := New()
	defer mgr.Close()

	executed := make(chan struct{})
	release := make(chan struct{})

	go func() {
		_, _ = mgr.Do(context.Background(), "slow-key", func(ctx context.Context) (any, error) {
			close(executed)
			<-release
			return "done", nil
		})
	}()

	<-executed

	waiterCtx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()

	result, err := mgr.Do(waiterCtx, "slow-key", func(ctx context.Context) (any, error) {
		t.Fatal("waiter should not become executor")
		return nil, nil
	})

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got result=%v err=%v", result, err)
	}

	close(release)

	final, err := mgr.Do(context.Background(), "slow-key", func(ctx context.Context) (any, error) {
		t.Fatal("final call should read completed result")
		return nil, nil
	})

	if err != nil || final != "done" {
		t.Fatalf("expected shared result after release, got (%v, %v)", final, err)
	}
}

func TestOnlyCacheSuccess(t *testing.T) {
	mgr := New(WithTTL(time.Second), WithOnlyCacheSuccess(true))
	defer mgr.Close()

	var executions atomic.Int32

	fn := func(ctx context.Context) (any, error) {
		executions.Add(1)
		return nil, errors.New("boom")
	}

	_, _ = mgr.Do(context.Background(), "err-key", fn)
	_, _ = mgr.Do(context.Background(), "err-key", fn)

	if got := executions.Load(); got != 2 {
		t.Fatalf("expected errors to bypass cache, got %d executions", got)
	}
}

func TestPanicRecovery(t *testing.T) {
	mgr := New()
	defer mgr.Close()

	result, err := mgr.Do(context.Background(), "panic-key", func(ctx context.Context) (any, error) {
		panic("bad")
	})

	if err == nil {
		t.Fatal("expected recovered panic error")
	}
	if result != nil {
		t.Fatalf("expected nil result, got %v", result)
	}
}

func TestEmptyKey(t *testing.T) {
	mgr := New()
	defer mgr.Close()

	_, err := mgr.Do(context.Background(), "", func(ctx context.Context) (any, error) {
		return nil, nil
	})

	if !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
}

func TestDoTyped(t *testing.T) {
	mgr := New(WithTTL(time.Second), WithShards(16))
	defer mgr.Close()

	var executions atomic.Int32

	first, err := DoTyped[int](mgr, context.Background(), "typed-key", func(ctx context.Context) (int, error) {
		executions.Add(1)
		return 42, nil
	})
	if err != nil || first != 42 {
		t.Fatalf("first typed call = (%v, %v)", first, err)
	}

	second, err := DoTyped[int](mgr, context.Background(), "typed-key", func(ctx context.Context) (int, error) {
		t.Fatal("typed cache should have been used")
		return 0, nil
	})
	if err != nil || second != 42 {
		t.Fatalf("second typed call = (%v, %v)", second, err)
	}

	if got := executions.Load(); got != 1 {
		t.Fatalf("expected one typed execution, got %d", got)
	}
}

func TestDoTypedTypeMismatch(t *testing.T) {
	mgr := New(WithTTL(time.Second))
	defer mgr.Close()

	_, err := mgr.Do(context.Background(), "mixed-key", func(ctx context.Context) (any, error) {
		return "string-value", nil
	})
	if err != nil {
		t.Fatalf("seed call failed: %v", err)
	}

	_, err = DoTyped[int](mgr, context.Background(), "mixed-key", func(ctx context.Context) (int, error) {
		t.Fatal("typed read should fail before executing")
		return 0, nil
	})
	if err == nil {
		t.Fatal("expected type mismatch error")
	}
}
