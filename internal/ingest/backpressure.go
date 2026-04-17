package ingest

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/clickguard/clickguard/internal/storage"
	"github.com/clickguard/clickguard/internal/telemetry"
)

var ErrBackpressureExceeded = errors.New("stream queue depth exceeded capacity, backpressure active")

// BackpressureController monitors Redis stream depth to shed load when downstream processing falls behind.
type BackpressureController struct {
	redis         *storage.RedisClient
	streamName    string
	maxQueueDepth int64
	currentDepth  atomic.Int64
	stopChan      chan struct{}
}

// NewBackpressureController initializes queue monitoring with background sampling.
func NewBackpressureController(r *storage.RedisClient, streamName string, maxQueueDepth int64) *BackpressureController {
	c := &BackpressureController{
		redis:         r,
		streamName:    streamName,
		maxQueueDepth: maxQueueDepth,
		stopChan:      make(chan struct{}),
	}

	// Initial sample
	c.sample()

	// Periodic depth sampling (every 500ms to avoid XLEN roundtrip on every HTTP request)
	go c.pollLoop()

	return c
}

func (c *BackpressureController) sample() {
	if c.redis == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	depth, err := c.redis.GetStreamLength(ctx, c.streamName)
	if err == nil {
		c.currentDepth.Store(depth)
		telemetry.RedisStreamDepth.Set(float64(depth))
	}
}

func (c *BackpressureController) pollLoop() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.sample()
		case <-c.stopChan:
			return
		}
	}
}

// Allow checks if the current queue depth is below the max threshold.
func (c *BackpressureController) Allow() bool {
	return c.currentDepth.Load() < c.maxQueueDepth
}

// CurrentDepth returns the most recently sampled stream length.
func (c *BackpressureController) CurrentDepth() int64 {
	return c.currentDepth.Load()
}

// Close stops background polling.
func (c *BackpressureController) Close() {
	select {
	case <-c.stopChan:
	default:
		close(c.stopChan)
	}
}
