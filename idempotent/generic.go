package idempotent

import (
	"context"
	"fmt"
)

func DoTyped[T any](m *Manager, ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if m == nil {
		return zero, fmt.Errorf("idempotent: nil manager")
	}
	if fn == nil {
		return zero, fmt.Errorf("idempotent: nil function")
	}

	result, err := m.Do(ctx, key, func(inner context.Context) (any, error) {
		return fn(inner)
	})
	if err != nil {
		return zero, err
	}
	if result == nil {
		return zero, nil
	}

	typed, ok := result.(T)
	if !ok {
		return zero, fmt.Errorf("idempotent: cached result for key %q has type %T, not %T", key, result, zero)
	}

	return typed, nil
}
