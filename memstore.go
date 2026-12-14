package feed

import (
	"context"
	"sync"
)

// MemStore is an in-memory Store for tests and the local demo. RedisStore is
// the one to use when more than one instance runs.
type MemStore struct {
	mu     sync.Mutex
	totals map[Key]int64
	writes int
}

// NewMemStore returns an empty MemStore.
func NewMemStore() *MemStore {
	return &MemStore{totals: make(map[Key]int64)}
}

// ApplyDeltas adds the deltas and returns the new totals.
func (m *MemStore) ApplyDeltas(ctx context.Context, deltas map[Key]int64) (map[Key]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writes++
	out := make(map[Key]int64, len(deltas))
	for k, d := range deltas {
		m.totals[k] += d
		out[k] = m.totals[k]
	}
	return out, nil
}

// Get returns the stored totals; missing counters are 0.
func (m *MemStore) Get(ctx context.Context, keys []Key) (map[Key]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[Key]int64, len(keys))
	for _, k := range keys {
		out[k] = m.totals[k]
	}
	return out, nil
}

// Writes returns how many times ApplyDeltas has run.
func (m *MemStore) Writes() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.writes
}
