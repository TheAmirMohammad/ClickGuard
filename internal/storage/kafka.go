package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaProducer buffers and delivers events to Kafka or Redpanda topics.
type KafkaProducer struct {
	writer *kafka.Writer
}

// NewKafkaProducer constructs an optimized Kafka writer with partition hashing.
func NewKafkaProducer(brokers []string, topic string) *KafkaProducer {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{}, // Guarantees in-order delivery per key (e.g., DeviceID / CampaignID)
		MaxAttempts:  3,
		BatchSize:    1000,
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}
	return &KafkaProducer{writer: writer}
}

// Enqueue sends an event payload into Kafka partitioned by key.
func (p *KafkaProducer) Enqueue(ctx context.Context, key string, payload []byte) error {
	msg := kafka.Message{
		Key:   []byte(key),
		Value: payload,
		Time:  time.Now(),
	}
	return p.writer.WriteMessages(ctx, msg)
}

// Close flushes buffers and terminates connection pool.
func (p *KafkaProducer) Close() error {
	return p.writer.Close()
}

// KafkaConsumer reads events from Kafka/Redpanda topic using consumer group partitions.
type KafkaConsumer struct {
	reader *kafka.Reader
}

// NewKafkaConsumer constructs a balanced Kafka consumer group reader.
func NewKafkaConsumer(brokers []string, topic, groupID string) *KafkaConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		MaxWait:        500 * time.Millisecond,
		CommitInterval: 0, // Manual atomic commit after ClickHouse flush
		StartOffset:    kafka.FirstOffset,
	})
	return &KafkaConsumer{reader: reader}
}

// FetchBatch pulls up to maxCount messages without auto-committing offsets.
func (c *KafkaConsumer) FetchBatch(ctx context.Context, maxCount int) ([]StreamMessage, error) {
	messages := make([]StreamMessage, 0, maxCount)

	for i := 0; i < maxCount; i++ {
		readCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		m, err := c.reader.FetchMessage(readCtx)
		cancel()

		if err != nil {
			// If timeout reached or context canceled, return whatever we have accumulated
			break
		}

		capturedMsg := m
		messages = append(messages, StreamMessage{
			ID:      fmt.Sprintf("%d:%d", capturedMsg.Partition, capturedMsg.Offset),
			Key:     string(capturedMsg.Key),
			Payload: capturedMsg.Value,
			Commit: func(commitCtx context.Context) error {
				return c.reader.CommitMessages(commitCtx, capturedMsg)
			},
		})
	}

	return messages, nil
}

// Close closes the consumer group reader.
func (c *KafkaConsumer) Close() error {
	return c.reader.Close()
}
