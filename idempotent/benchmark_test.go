package idempotent

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkDirectExecution(b *testing.B) {
	var executions atomic.Int64

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			executions.Add(1)
			_, _ = simulatedWork(context.Background())
		}
	})
}

func BenchmarkManagerSharedKey(b *testing.B) {
	mgr := New(WithShards(32))
	defer mgr.Close()

	var executions atomic.Int64

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = mgr.Do(context.Background(), "shared", func(ctx context.Context) (any, error) {
				executions.Add(1)
				return simulatedWork(ctx)
			})
		}
	})

	b.ReportMetric(float64(executions.Load()), "executions")
}

func BenchmarkManagerTTLCache(b *testing.B) {
	mgr := New(WithTTL(time.Second), WithShards(32))
	defer mgr.Close()

	var executions atomic.Int64

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = mgr.Do(context.Background(), "cached", func(ctx context.Context) (any, error) {
				executions.Add(1)
				return simulatedWork(ctx)
			})
		}
	})

	b.ReportMetric(float64(executions.Load()), "executions")
}

func BenchmarkManagerDistinctKeys(b *testing.B) {
	mgr := New(WithShards(64))
	defer mgr.Close()

	var counter atomic.Int64

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := fmt.Sprintf("key-%d", counter.Add(1))
			_, _ = mgr.Do(context.Background(), key, simulatedWork)
		}
	})
}

func simulatedWork(ctx context.Context) (any, error) {
	time.Sleep(50 * time.Microsecond)
	return "ok", nil
}
