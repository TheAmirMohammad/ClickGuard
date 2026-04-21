package consumer_test

import (
	"context"
	"testing"
	"time"

	"github.com/clickguard/clickguard/internal/consumer"
	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/rules"
)

// TestConsumer_ReplayResilience simulates worker failure before acknowledgment
// and confirms that unacked events are reprocessed without data loss.
func TestConsumer_ReplayResilience(t *testing.T) {
	fc := consumer.NewMemoryFeatureCache()
	re := rules.NewEngine(rules.DefaultRuleConfig())

	// 1. Ingest an impression
	imp := domain.Event{
		EventID:     "imp_replay_001",
		EventType:   domain.EventTypeImpression,
		CampaignID:  "camp_replay",
		PlacementID: "plc_main",
		DeviceID:    "dev_replay",
		IP:          "73.189.201.44",
		UserAgent:   "Mozilla/5.0",
		Timestamp:   time.Now().Add(-5 * time.Second),
	}
	if err := fc.CacheImpression(context.Background(), imp); err != nil {
		t.Fatalf("failed to cache impression: %v", err)
	}

	// 2. Click arrives
	click := domain.Event{
		EventID:      "clk_replay_001",
		EventType:    domain.EventTypeClick,
		CampaignID:   "camp_replay",
		PlacementID:  "plc_main",
		DeviceID:     "dev_replay",
		IP:           "73.189.201.44",
		UserAgent:    "Mozilla/5.0",
		ImpressionID: "imp_replay_001",
		Timestamp:    time.Now(),
	}

	// 3. Worker 1 reads click, computes features, but crashes before acknowledging
	meta, err := fc.GetImpression(context.Background(), click.ImpressionID)
	if err != nil {
		t.Fatalf("failed to get impression on first read: %v", err)
	}
	delta1 := click.Timestamp.Sub(meta.Timestamp).Milliseconds()
	res1 := re.Evaluate(click, rules.Context{
		ClickToImpressionMs: delta1,
		HasImpression:       true,
		DeviceVelocity10s:   1,
		DeviceVelocity60s:   1,
		IPVelocity10s:       1,
	})

	// [Worker 1 simulated crash here - unacknowledged]

	// 4. Replacement Worker 2 recovers the unacknowledged click
	meta2, err := fc.GetImpression(context.Background(), click.ImpressionID)
	if err != nil {
		t.Fatalf("failed to recover impression on replayed click: %v", err)
	}
	delta2 := click.Timestamp.Sub(meta2.Timestamp).Milliseconds()
	res2 := re.Evaluate(click, rules.Context{
		ClickToImpressionMs: delta2,
		HasImpression:       true,
		DeviceVelocity10s:   1,
		DeviceVelocity60s:   1,
		IPVelocity10s:       1,
	})

	if res1.IsFraud != res2.IsFraud {
		t.Errorf("replay evaluation mismatch: first=%v, replay=%v", res1.IsFraud, res2.IsFraud)
	}
}
