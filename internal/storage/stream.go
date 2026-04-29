package storage

import (
	"context"
)

// StreamMessage represents a generic message consumed from Redis Streams or Kafka/Redpanda.
type StreamMessage struct {
	ID      string
	Key     string
	Payload []byte
	Commit  func(ctx context.Context) error
}

// StreamProducer defines standard write operations for buffering events.
type StreamProducer interface {
	Enqueue(ctx context.Context, key string, payload []byte) error
	Close() error
}

// StreamConsumer defines standard batch-reading operations for event consumers.
type StreamConsumer interface {
	FetchBatch(ctx context.Context, maxCount int) ([]StreamMessage, error)
	Close() error
}
