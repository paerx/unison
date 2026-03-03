package idempotent

import "time"

type Option func(*Manager)

func WithTTL(ttl time.Duration) Option {
	return func(m *Manager) {
		if ttl < 0 {
			ttl = 0
		}
		m.ttl = ttl
	}
}

func WithCleanerInterval(interval time.Duration) Option {
	return func(m *Manager) {
		if interval <= 0 {
			m.cleanerInterval = 0
			return
		}
		m.cleanerInterval = interval
	}
}

func WithMetrics(enabled bool) Option {
	return func(m *Manager) {
		m.metricsEnabled = enabled
	}
}

func WithOnlyCacheSuccess(enabled bool) Option {
	return func(m *Manager) {
		m.onlyCacheSuccess = enabled
	}
}

func WithShards(count int) Option {
	return func(m *Manager) {
		if count <= 0 {
			count = defaultShardCount
		}
		m.shardCount = count
	}
}
