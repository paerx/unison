package idempotent

import (
	"hash/fnv"
	"sync"
)

const defaultShardCount = 32

type shard struct {
	mu    sync.Mutex
	calls map[string]*call
	cache map[string]*cacheEntry
}

func newShards(count int) []shard {
	if count <= 0 {
		count = defaultShardCount
	}

	shards := make([]shard, count)
	for i := range shards {
		shards[i] = shard{
			calls: make(map[string]*call),
			cache: make(map[string]*cacheEntry),
		}
	}

	return shards
}

func shardIndex(key string, count int) int {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(key))
	return int(hasher.Sum32() % uint32(count))
}
