package ingest

import (
	"context"
	"sync"
	"time"

	"github.com/clickguard/clickguard/internal/storage"
)

// Deduplicator checks whether an event has already been received within a TTL window.
type Deduplicator interface {
	IsDuplicate(ctx context.Context, eventID string) (bool, error)
}

// RedisDeduplicator implements Deduplicator backed by Redis SETNX.
type RedisDeduplicator struct {
	redis *storage.RedisClient
	ttl   time.Duration
}

// NewRedisDeduplicator creates a Redis-backed deduplicator.
func NewRedisDeduplicator(r *storage.RedisClient, ttl time.Duration) *RedisDeduplicator {
	return &RedisDeduplicator{
		redis: r,
		ttl:   ttl,
	}
}

// IsDuplicate returns true if the eventID has already been seen, false if it is new.
func (d *RedisDeduplicator) IsDuplicate(ctx context.Context, eventID string) (bool, error) {
	isNew, err := d.redis.Deduplicate(ctx, eventID, d.ttl)
	if err != nil {
		return false, err
	}
	return !isNew, nil
}

// MemoryDeduplicator is an in-memory thread-safe deduplicator for unit tests and local mocks.
type MemoryDeduplicator struct {
	mu   sync.Mutex
	seen map[string]time.Time
	ttl  time.Duration
}

// NewMemoryDeduplicator creates an in-memory deduplicator.
func NewMemoryDeduplicator(ttl time.Duration) *MemoryDeduplicator {
	return &MemoryDeduplicator{
		seen: make(map[string]time.Time),
		ttl:  ttl,
	}
}

// IsDuplicate checks the memory cache.
func (m *MemoryDeduplicator) IsDuplicate(ctx context.Context, eventID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	if exp, exists := m.seen[eventID]; exists && exp.After(now) {
		return true, nil
	}

	m.seen[eventID] = now.Add(m.ttl)
	return false, nil
}
