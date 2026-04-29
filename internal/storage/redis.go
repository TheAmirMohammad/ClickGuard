package storage

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisClient wraps go-redis client with ClickGuard-specific stream and cache primitives.
type RedisClient struct {
	client *redis.Client
}

// NewRedisClient creates and validates a connected Redis client.
func NewRedisClient(addr, password string, db int) (*RedisClient, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		PoolSize:     50,
		MinIdleConns: 10,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping failed at %s: %w", addr, err)
	}

	return &RedisClient{client: rdb}, nil
}

// Client returns the underlying go-redis client.
func (r *RedisClient) Client() *redis.Client {
	return r.client
}

// Ping checks Redis connectivity.
func (r *RedisClient) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// Close closes the Redis connection pool.
func (r *RedisClient) Close() error {
	return r.client.Close()
}

// Deduplicate atomically registers an event ID. Returns true if key was set (new event), false if duplicate.
func (r *RedisClient) Deduplicate(ctx context.Context, eventID string, ttl time.Duration) (bool, error) {
	key := fmt.Sprintf("dedupe:%s", eventID)
	return r.client.SetNX(ctx, key, "1", ttl).Result()
}

// EnqueueEvent appends an event payload to the specified Redis stream.
func (r *RedisClient) EnqueueEvent(ctx context.Context, streamName string, payload []byte) (string, error) {
	args := &redis.XAddArgs{
		Stream: streamName,
		Values: map[string]interface{}{
			"payload": payload,
		},
	}
	return r.client.XAdd(ctx, args).Result()
}

// GetStreamLength returns the number of events in the stream.
func (r *RedisClient) GetStreamLength(ctx context.Context, streamName string) (int64, error) {
	return r.client.XLen(ctx, streamName).Result()
}

// EnsureConsumerGroup ensures the consumer group exists on the stream.
func (r *RedisClient) EnsureConsumerGroup(ctx context.Context, stream, group string) error {
	err := r.client.XGroupCreateMkStream(ctx, stream, group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("failed to create consumer group %s on %s: %w", group, stream, err)
	}
	return nil
}

// RedisStreamProducer implements StreamProducer for Redis Streams.
type RedisStreamProducer struct {
	client     *RedisClient
	streamName string
}

// NewRedisStreamProducer wraps RedisClient to implement StreamProducer.
func NewRedisStreamProducer(client *RedisClient, streamName string) *RedisStreamProducer {
	return &RedisStreamProducer{client: client, streamName: streamName}
}

func (p *RedisStreamProducer) Enqueue(ctx context.Context, key string, payload []byte) error {
	_, err := p.client.EnqueueEvent(ctx, p.streamName, payload)
	return err
}

func (p *RedisStreamProducer) Close() error {
	return nil
}

// RedisStreamConsumer implements StreamConsumer for Redis Streams.
type RedisStreamConsumer struct {
	client       *RedisClient
	streamName   string
	groupName    string
	consumerName string
}

// NewRedisStreamConsumer wraps RedisClient to implement StreamConsumer.
func NewRedisStreamConsumer(client *RedisClient, streamName, groupName, consumerName string) *RedisStreamConsumer {
	return &RedisStreamConsumer{
		client:       client,
		streamName:   streamName,
		groupName:    groupName,
		consumerName: consumerName,
	}
}

func (c *RedisStreamConsumer) FetchBatch(ctx context.Context, maxCount int) ([]StreamMessage, error) {
	streams, err := c.client.Client().XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    c.groupName,
		Consumer: c.consumerName,
		Streams:  []string{c.streamName, ">"},
		Count:    int64(maxCount),
		Block:    500 * time.Millisecond,
	}).Result()

	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var messages []StreamMessage
	for _, s := range streams {
		for _, msg := range s.Messages {
			rawPayload, ok := msg.Values["payload"].(string)
			if !ok {
				if b, isBytes := msg.Values["payload"].([]byte); isBytes {
					rawPayload = string(b)
				}
			}
			msgID := msg.ID
			messages = append(messages, StreamMessage{
				ID:      msgID,
				Key:     "",
				Payload: []byte(rawPayload),
				Commit: func(commitCtx context.Context) error {
					return c.client.Client().XAck(commitCtx, c.streamName, c.groupName, msgID).Err()
				},
			})
		}
	}
	return messages, nil
}

func (c *RedisStreamConsumer) Close() error {
	return nil
}

