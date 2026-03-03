package idempotent

type cacheEntry struct {
	result   any
	err      error
	expireAt int64
}
