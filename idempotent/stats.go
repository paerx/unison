package idempotent

import "sync/atomic"

type Stats struct {
	TotalCalls uint64
	SharedHits uint64
	CacheHits  uint64
	Executions uint64
}

type metrics struct {
	totalCalls atomic.Uint64
	sharedHits atomic.Uint64
	cacheHits  atomic.Uint64
	executions atomic.Uint64
}

func (m *metrics) snapshot(enabled bool) Stats {
	if !enabled {
		return Stats{}
	}

	return Stats{
		TotalCalls: m.totalCalls.Load(),
		SharedHits: m.sharedHits.Load(),
		CacheHits:  m.cacheHits.Load(),
		Executions: m.executions.Load(),
	}
}
