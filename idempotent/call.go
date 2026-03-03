package idempotent

import "time"

type call struct {
	done   chan struct{}
	result any
	err    error
	start  time.Time
}
