package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/storage"
)

// ImpressionMetadata stores core attributes needed to score a subsequent click.
type ImpressionMetadata struct {
	CampaignID  string    `json:"campaign_id"`
	PlacementID string    `json:"placement_id"`
	DeviceID    string    `json:"device_id"`
	IP          string    `json:"ip"`
	Timestamp   time.Time `json:"timestamp"`
}

// FeatureCache manages short-window impression and velocity features.
type FeatureCache interface {
	CacheImpression(ctx context.Context, imp domain.Event) error
	GetImpression(ctx context.Context, impressionID string) (*ImpressionMetadata, error)
	TrackDeviceClick(ctx context.Context, deviceID string) (vel10s, vel60s int64, err error)
	TrackIPClick(ctx context.Context, ip string) (vel10s int64, err error)
}

// RedisFeatureCache implements FeatureCache backed by Redis.
type RedisFeatureCache struct {
	redis *storage.RedisClient
}

// NewRedisFeatureCache constructs a Redis-backed feature cache.
func NewRedisFeatureCache(r *storage.RedisClient) *RedisFeatureCache {
	return &RedisFeatureCache{redis: r}
}

// CacheImpression stores impression metadata for 1 hour.
func (c *RedisFeatureCache) CacheImpression(ctx context.Context, imp domain.Event) error {
	meta := ImpressionMetadata{
		CampaignID:  imp.CampaignID,
		PlacementID: imp.PlacementID,
		DeviceID:    imp.DeviceID,
		IP:          imp.IP,
		Timestamp:   imp.Timestamp,
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}

	key := fmt.Sprintf("feat:imp:%s", imp.EventID)
	return c.redis.Client().Set(ctx, key, data, 1*time.Hour).Err()
}

// GetImpression retrieves cached impression metadata.
func (c *RedisFeatureCache) GetImpression(ctx context.Context, impressionID string) (*ImpressionMetadata, error) {
	key := fmt.Sprintf("feat:imp:%s", impressionID)
	data, err := c.redis.Client().Get(ctx, key).Bytes()
	if err != nil {
		return nil, err
	}

	var meta ImpressionMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

// TrackDeviceClick increments rolling 10s and 60s device click counters.
func (c *RedisFeatureCache) TrackDeviceClick(ctx context.Context, deviceID string) (int64, int64, error) {
	pipe := c.redis.Client().Pipeline()

	key10 := fmt.Sprintf("feat:vel:dev:10s:%s", deviceID)
	incr10 := pipe.Incr(ctx, key10)
	pipe.Expire(ctx, key10, 10*time.Second)

	key60 := fmt.Sprintf("feat:vel:dev:60s:%s", deviceID)
	incr60 := pipe.Incr(ctx, key60)
	pipe.Expire(ctx, key60, 60*time.Second)

	_, err := pipe.Exec(ctx)
	if err != nil {
		return 1, 1, err
	}

	return incr10.Val(), incr60.Val(), nil
}

// TrackIPClick increments rolling 10s IP click counter.
func (c *RedisFeatureCache) TrackIPClick(ctx context.Context, ip string) (int64, error) {
	key := fmt.Sprintf("feat:vel:ip:10s:%s", ip)
	val, err := c.redis.Client().Incr(ctx, key).Result()
	if err != nil {
		return 1, err
	}
	c.redis.Client().Expire(ctx, key, 10*time.Second)
	return val, nil
}

// MemoryFeatureCache is a lightweight in-memory cache for unit tests and local execution.
type MemoryFeatureCache struct {
	mu          sync.RWMutex
	impressions map[string]ImpressionMetadata
	device10    map[string][]time.Time
	device60    map[string][]time.Time
	ip10        map[string][]time.Time
}

// NewMemoryFeatureCache constructs an in-memory feature cache.
func NewMemoryFeatureCache() *MemoryFeatureCache {
	return &MemoryFeatureCache{
		impressions: make(map[string]ImpressionMetadata),
		device10:    make(map[string][]time.Time),
		device60:    make(map[string][]time.Time),
		ip10:        make(map[string][]time.Time),
	}
}

func (m *MemoryFeatureCache) CacheImpression(ctx context.Context, imp domain.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.impressions[imp.EventID] = ImpressionMetadata{
		CampaignID:  imp.CampaignID,
		PlacementID: imp.PlacementID,
		DeviceID:    imp.DeviceID,
		IP:          imp.IP,
		Timestamp:   imp.Timestamp,
	}
	return nil
}

func (m *MemoryFeatureCache) GetImpression(ctx context.Context, impressionID string) (*ImpressionMetadata, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	imp, exists := m.impressions[impressionID]
	if !exists {
		return nil, fmt.Errorf("impression %s not found in cache", impressionID)
	}
	return &imp, nil
}

func (m *MemoryFeatureCache) TrackDeviceClick(ctx context.Context, deviceID string) (int64, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()

	// 10s window
	t10 := m.device10[deviceID]
	valid10 := make([]time.Time, 0, len(t10)+1)
	for _, t := range t10 {
		if now.Sub(t) <= 10*time.Second {
			valid10 = append(valid10, t)
		}
	}
	valid10 = append(valid10, now)
	m.device10[deviceID] = valid10

	// 60s window
	t60 := m.device60[deviceID]
	valid60 := make([]time.Time, 0, len(t60)+1)
	for _, t := range t60 {
		if now.Sub(t) <= 60*time.Second {
			valid60 = append(valid60, t)
		}
	}
	valid60 = append(valid60, now)
	m.device60[deviceID] = valid60

	return int64(len(valid10)), int64(len(valid60)), nil
}

func (m *MemoryFeatureCache) TrackIPClick(ctx context.Context, ip string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()

	t10 := m.ip10[ip]
	valid10 := make([]time.Time, 0, len(t10)+1)
	for _, t := range t10 {
		if now.Sub(t) <= 10*time.Second {
			valid10 = append(valid10, t)
		}
	}
	valid10 = append(valid10, now)
	m.ip10[ip] = valid10

	return int64(len(valid10)), nil
}
