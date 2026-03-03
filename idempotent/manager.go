package idempotent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var ErrEmptyKey = errors.New("idempotent: empty key")

const defaultCleanerBatchSize = 256

type Manager struct {
	shards           []shard
	shardCount       int
	ttl              time.Duration
	cleanerInterval  time.Duration
	onlyCacheSuccess bool
	metricsEnabled   bool
	metrics          metrics

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func New(opts ...Option) *Manager {
	m := &Manager{
		shardCount:      defaultShardCount,
		cleanerInterval: time.Second,
		metricsEnabled:  true,
		stopCh:          make(chan struct{}),
	}

	for _, opt := range opts {
		opt(m)
	}

	m.shards = newShards(m.shardCount)

	if m.ttl > 0 && m.cleanerInterval > 0 {
		m.wg.Add(1)
		go m.runCleaner()
	}

	return m
}

func (m *Manager) Do(ctx context.Context, key string, fn func(context.Context) (any, error)) (any, error) {
	if key == "" {
		return nil, ErrEmptyKey
	}
	if fn == nil {
		return nil, errors.New("idempotent: nil function")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	m.recordTotal()

	if result, err, ok := m.getCached(key); ok {
		m.recordCacheHit()
		return result, err
	}

	shard := m.shardForKey(key)
	shard.mu.Lock()
	if existing := shard.calls[key]; existing != nil {
		m.recordSharedHit()
		shard.mu.Unlock()
		return waitForCall(ctx, existing)
	}

	current := &call{
		done:  make(chan struct{}),
		start: time.Now(),
	}
	shard.calls[key] = current
	m.recordExecution()
	shard.mu.Unlock()

	result, err := m.invoke(context.WithoutCancel(ctx), fn)
	current.result = result
	current.err = err

	if m.shouldCache(err) {
		m.storeCache(key, result, err)
	}

	close(current.done)

	shard.mu.Lock()
	delete(shard.calls, key)
	shard.mu.Unlock()

	return result, err
}

func (m *Manager) Forget(key string) {
	if key == "" {
		return
	}

	shard := m.shardForKey(key)
	shard.mu.Lock()
	delete(shard.cache, key)
	delete(shard.calls, key)
	shard.mu.Unlock()
}

func (m *Manager) Stats() Stats {
	return m.metrics.snapshot(m.metricsEnabled)
}

func (m *Manager) Close() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
		m.wg.Wait()
	})
}

func (m *Manager) runCleaner() {
	defer m.wg.Done()

	ticker := time.NewTicker(m.cleanerInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.cleanupExpired(time.Now().UnixNano())
		case <-m.stopCh:
			return
		}
	}
}

func (m *Manager) cleanupExpired(now int64) {
	for i := range m.shards {
		shard := &m.shards[i]
		shard.mu.Lock()

		removed := 0
		for key, entry := range shard.cache {
			if entry.expireAt > now {
				continue
			}
			delete(shard.cache, key)
			removed++
			if removed >= defaultCleanerBatchSize {
				break
			}
		}

		shard.mu.Unlock()
	}
}

func (m *Manager) getCached(key string) (any, error, bool) {
	if m.ttl <= 0 {
		return nil, nil, false
	}

	now := time.Now().UnixNano()

	shard := m.shardForKey(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.cache[key]
	if !ok {
		return nil, nil, false
	}
	if entry.expireAt <= now {
		delete(shard.cache, key)
		return nil, nil, false
	}
	return entry.result, entry.err, true
}

func (m *Manager) storeCache(key string, result any, err error) {
	if m.ttl <= 0 {
		return
	}

	shard := m.shardForKey(key)
	shard.mu.Lock()
	shard.cache[key] = &cacheEntry{
		result:   result,
		err:      err,
		expireAt: time.Now().Add(m.ttl).UnixNano(),
	}
	shard.mu.Unlock()
}

func (m *Manager) shouldCache(err error) bool {
	if m.ttl <= 0 {
		return false
	}
	if err != nil && m.onlyCacheSuccess {
		return false
	}
	return true
}

func (m *Manager) invoke(ctx context.Context, fn func(context.Context) (any, error)) (result any, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("idempotent: panic recovered: %v", recovered)
			result = nil
		}
	}()

	return fn(ctx)
}

func (m *Manager) shardForKey(key string) *shard {
	return &m.shards[shardIndex(key, len(m.shards))]
}

func waitForCall(ctx context.Context, current *call) (any, error) {
	select {
	case <-current.done:
		return current.result, current.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (m *Manager) recordTotal() {
	if m.metricsEnabled {
		m.metrics.totalCalls.Add(1)
	}
}

func (m *Manager) recordSharedHit() {
	if m.metricsEnabled {
		m.metrics.sharedHits.Add(1)
	}
}

func (m *Manager) recordCacheHit() {
	if m.metricsEnabled {
		m.metrics.cacheHits.Add(1)
	}
}

func (m *Manager) recordExecution() {
	if m.metricsEnabled {
		m.metrics.executions.Add(1)
	}
}
