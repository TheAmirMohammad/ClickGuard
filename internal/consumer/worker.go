package consumer

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/mlclient"
	"github.com/clickguard/clickguard/internal/rules"
	"github.com/clickguard/clickguard/internal/storage"
	"github.com/clickguard/clickguard/internal/telemetry"
	"github.com/redis/go-redis/v9"
)

// Worker coordinates stream consumption, feature enrichment, rule evaluation, ML scoring, and ClickHouse batch inserts.
type Worker struct {
	redis          *storage.RedisClient
	streamConsumer storage.StreamConsumer
	streamName     string
	groupName      string
	consumerName   string
	featureCache   FeatureCache
	ruleEngine     *rules.Engine
	mlClient       *mlclient.Client
	batchWriter    *storage.BatchWriter

	stopChan chan struct{}
	wg       sync.WaitGroup
}

// SetStreamConsumer configures the stream consumer (e.g., Kafka or Redis).
func (w *Worker) SetStreamConsumer(c storage.StreamConsumer) {
	w.streamConsumer = c
}

// NewWorker constructs an initialized stream worker.
func NewWorker(
	r *storage.RedisClient,
	streamName, groupName, consumerName string,
	fc FeatureCache,
	re *rules.Engine,
	ml *mlclient.Client,
	bw *storage.BatchWriter,
) *Worker {
	return &Worker{
		redis:        r,
		streamName:   streamName,
		groupName:    groupName,
		consumerName: consumerName,
		featureCache: fc,
		ruleEngine:   re,
		mlClient:     ml,
		batchWriter:  bw,
		stopChan:     make(chan struct{}),
	}
}

// Start launches the consumer loop and stuck entry autoclaim worker.
func (w *Worker) Start(ctx context.Context) {
	w.wg.Add(2)
	go w.consumeLoop(ctx)
	go w.autoClaimLoop(ctx)
}

// Stop initiates graceful shutdown.
func (w *Worker) Stop() {
	close(w.stopChan)
	w.wg.Wait()
}

func (w *Worker) consumeLoop(ctx context.Context) {
	defer w.wg.Done()

	for {
		select {
		case <-w.stopChan:
			return
		case <-ctx.Done():
			return
		default:
			w.readAndProcessBatch(ctx)
		}
	}
}

func (w *Worker) readAndProcessBatch(ctx context.Context) {
	if w.streamConsumer != nil {
		msgs, err := w.streamConsumer.FetchBatch(ctx, 500)
		if err != nil {
			if !errorsIsContextCanceled(err) {
				slog.Warn("StreamConsumer fetch error", "error", err)
				time.Sleep(100 * time.Millisecond)
			}
			return
		}
		if len(msgs) > 0 {
			w.processStreamMessages(ctx, msgs)
		}
		return
	}

	if w.redis == nil {
		time.Sleep(500 * time.Millisecond)
		return
	}

	readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	streams, err := w.redis.Client().XReadGroup(readCtx, &redis.XReadGroupArgs{
		Group:    w.groupName,
		Consumer: w.consumerName,
		Streams:  []string{w.streamName, ">"},
		Count:    500,
		Block:    1 * time.Second,
	}).Result()

	if err != nil {
		if err != redis.Nil && !errorsIsContextCanceled(err) {
			slog.Warn("XReadGroup error", "stream", w.streamName, "error", err)
			time.Sleep(100 * time.Millisecond)
		}
		return
	}

	for _, stream := range streams {
		if len(stream.Messages) == 0 {
			continue
		}
		w.processMessages(ctx, stream.Messages)
	}
}

func (w *Worker) processStreamMessages(ctx context.Context, msgs []storage.StreamMessage) {
	start := time.Now()
	pendingClicks := make([]domain.ScoredClick, 0)
	commitFuncs := make([]func(ctx context.Context) error, 0, len(msgs))

	for _, msg := range msgs {
		var event domain.Event
		if err := json.Unmarshal(msg.Payload, &event); err != nil {
			slog.Warn("Failed to unmarshal stream event", "msg_id", msg.ID, "error", err)
			if msg.Commit != nil {
				_ = msg.Commit(ctx)
			}
			continue
		}

		if event.EventType == domain.EventTypeImpression {
			if w.featureCache != nil {
				_ = w.featureCache.CacheImpression(ctx, event)
			}
			if w.batchWriter != nil {
				_ = w.batchWriter.AppendImpression(ctx, event)
			}
			telemetry.ConsumerEventsProcessedTotal.WithLabelValues("impression", "false", "none").Inc()
			if msg.Commit != nil {
				commitFuncs = append(commitFuncs, msg.Commit)
			}
		} else if event.EventType == domain.EventTypeClick {
			if w.batchWriter != nil {
				_ = w.batchWriter.AppendRawClick(ctx, event)
			}

			var clickToImpMs int64 = 999999
			hasImpression := false
			if w.featureCache != nil {
				if meta, err := w.featureCache.GetImpression(ctx, event.ImpressionID); err == nil && meta != nil {
					hasImpression = true
					clickToImpMs = event.Timestamp.Sub(meta.Timestamp).Milliseconds()
					if clickToImpMs < 0 {
						clickToImpMs = 0
					}
				}
			}

			var dev10, dev60, ip10 int64 = 1, 1, 1
			if w.featureCache != nil {
				d10, d60, err := w.featureCache.TrackDeviceClick(ctx, event.DeviceID)
				if err == nil {
					dev10, dev60 = d10, d60
				}
				i10, err := w.featureCache.TrackIPClick(ctx, event.IP)
				if err == nil {
					ip10 = i10
				}
			}

			ruleCtx := rules.Context{
				ClickToImpressionMs: clickToImpMs,
				HasImpression:       hasImpression,
				DeviceVelocity10s:   dev10,
				DeviceVelocity60s:   dev60,
				IPVelocity10s:       ip10,
			}

			var evalResult rules.EvaluationResult
			if w.ruleEngine != nil {
				evalResult = w.ruleEngine.Evaluate(event, ruleCtx)
			}

			scored := domain.ScoredClick{
				ClickID:               event.EventID,
				ImpressionID:          event.ImpressionID,
				CampaignID:            event.CampaignID,
				PlacementID:           event.PlacementID,
				PublisherID:           event.PublisherID,
				DeviceID:              event.DeviceID,
				IP:                    event.IP,
				UserAgent:             event.UserAgent,
				ClickCost:             event.ClickCost,
				Timestamp:             event.Timestamp,
				ClickToImpressionMs:   clickToImpMs,
				Biometrics:            event.Biometrics,
				IsFraud:               evalResult.IsFraud,
				FraudScore:            evalResult.Score,
				FraudReason:           evalResult.FraudReason,
				RuleTriggered:         evalResult.RuleTriggered,
				MLScore:               0.0,
				EvaluatedAt:           time.Now().UTC(),
				IsFraudGroundTruth:    event.IsFraudGroundTruth,
				FraudTypeGroundTruth:  event.FraudTypeGroundTruth,
			}

			pendingClicks = append(pendingClicks, scored)
			if msg.Commit != nil {
				commitFuncs = append(commitFuncs, msg.Commit)
			}
		}
	}

	if len(pendingClicks) > 0 && w.mlClient != nil {
		scoredBatch, err := w.mlClient.ScoreBatch(ctx, pendingClicks)
		if err == nil {
			pendingClicks = scoredBatch
		}
	}

	for _, sc := range pendingClicks {
		if w.batchWriter != nil {
			_ = w.batchWriter.AppendScoredClick(ctx, sc)
		}
		isFraudStr := "false"
		if sc.IsFraud {
			isFraudStr = "true"
		}
		telemetry.ConsumerEventsProcessedTotal.WithLabelValues("click", isFraudStr, string(sc.FraudReason)).Inc()
	}

	for _, commit := range commitFuncs {
		_ = commit(ctx)
	}

	telemetry.ConsumerProcessingDurationSeconds.Observe(time.Since(start).Seconds())
}

func (w *Worker) processMessages(ctx context.Context, msgs []redis.XMessage) {
	start := time.Now()
	ackedIDs := make([]string, 0, len(msgs))
	pendingClicks := make([]domain.ScoredClick, 0)

	for _, msg := range msgs {
		rawPayload, ok := msg.Values["payload"].(string)
		if !ok {
			if b, isBytes := msg.Values["payload"].([]byte); isBytes {
				rawPayload = string(b)
			}
		}

		var event domain.Event
		if err := json.Unmarshal([]byte(rawPayload), &event); err != nil {
			slog.Warn("Failed to unmarshal stream event", "msg_id", msg.ID, "error", err)
			ackedIDs = append(ackedIDs, msg.ID)
			continue
		}

		if event.EventType == domain.EventTypeImpression {
			// Cache impression in Redis feature cache
			if w.featureCache != nil {
				_ = w.featureCache.CacheImpression(ctx, event)
			}
			// Enqueue to ClickHouse batch buffer
			if w.batchWriter != nil {
				_ = w.batchWriter.AppendImpression(ctx, event)
			}
			telemetry.ConsumerEventsProcessedTotal.WithLabelValues("impression", "false", "none").Inc()
			ackedIDs = append(ackedIDs, msg.ID)
		} else if event.EventType == domain.EventTypeClick {
			// Append raw click
			if w.batchWriter != nil {
				_ = w.batchWriter.AppendRawClick(ctx, event)
			}

			// Feature lookups
			var clickToImpMs int64 = 999999
			hasImpression := false

			if w.featureCache != nil {
				if meta, err := w.featureCache.GetImpression(ctx, event.ImpressionID); err == nil && meta != nil {
					hasImpression = true
					clickToImpMs = event.Timestamp.Sub(meta.Timestamp).Milliseconds()
					if clickToImpMs < 0 {
						clickToImpMs = 0
					}
				}
			}

			var dev10, dev60, ip10 int64 = 1, 1, 1
			if w.featureCache != nil {
				d10, d60, err := w.featureCache.TrackDeviceClick(ctx, event.DeviceID)
				if err == nil {
					dev10, dev60 = d10, d60
				}
				i10, err := w.featureCache.TrackIPClick(ctx, event.IP)
				if err == nil {
					ip10 = i10
				}
			}

			// Deterministic rule evaluation
			ruleCtx := rules.Context{
				ClickToImpressionMs: clickToImpMs,
				HasImpression:       hasImpression,
				DeviceVelocity10s:   dev10,
				DeviceVelocity60s:   dev60,
				IPVelocity10s:       ip10,
			}

			var evalResult rules.EvaluationResult
			if w.ruleEngine != nil {
				evalResult = w.ruleEngine.Evaluate(event, ruleCtx)
			}

			scored := domain.ScoredClick{
				ClickID:               event.EventID,
				ImpressionID:          event.ImpressionID,
				CampaignID:            event.CampaignID,
				PlacementID:           event.PlacementID,
				PublisherID:           event.PublisherID,
				DeviceID:              event.DeviceID,
				IP:                    event.IP,
				UserAgent:             event.UserAgent,
				ClickCost:             event.ClickCost,
				Timestamp:             event.Timestamp,
				ClickToImpressionMs:   clickToImpMs,
				Biometrics:            event.Biometrics,
				IsFraud:               evalResult.IsFraud,
				FraudScore:            evalResult.Score,
				FraudReason:           evalResult.FraudReason,
				RuleTriggered:         evalResult.RuleTriggered,
				MLScore:               0.0,
				EvaluatedAt:           time.Now().UTC(),
				IsFraudGroundTruth:    event.IsFraudGroundTruth,
				FraudTypeGroundTruth:  event.FraudTypeGroundTruth,
			}

			pendingClicks = append(pendingClicks, scored)
			ackedIDs = append(ackedIDs, msg.ID)
		}
	}

	// Asynchronous ML Scoring for clicks
	if len(pendingClicks) > 0 && w.mlClient != nil {
		scoredBatch, err := w.mlClient.ScoreBatch(ctx, pendingClicks)
		if err == nil {
			pendingClicks = scoredBatch
		}
	}

	// Append scored clicks to ClickHouse batch buffer
	for _, sc := range pendingClicks {
		if w.batchWriter != nil {
			_ = w.batchWriter.AppendScoredClick(ctx, sc)
		}
		isFraudStr := "false"
		if sc.IsFraud {
			isFraudStr = "true"
		}
		telemetry.ConsumerEventsProcessedTotal.WithLabelValues("click", isFraudStr, string(sc.FraudReason)).Inc()
	}

	// At-least-once guarantee: Bulk acknowledge stream messages
	if len(ackedIDs) > 0 && w.redis != nil {
		_ = w.redis.Client().XAck(ctx, w.streamName, w.groupName, ackedIDs...).Err()
	}

	telemetry.ConsumerProcessingDurationSeconds.Observe(time.Since(start).Seconds())
}

// autoClaimLoop reclaims messages pending for longer than 30s (e.g. from crashed consumer workers).
func (w *Worker) autoClaimLoop(ctx context.Context) {
	defer w.wg.Done()
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopChan:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			if w.redis == nil {
				continue
			}
			claimCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			msgs, _, err := w.redis.Client().XAutoClaim(claimCtx, &redis.XAutoClaimArgs{
				Stream:   w.streamName,
				Group:    w.groupName,
				Consumer: w.consumerName,
				MinIdle:  30 * time.Second,
				Start:    "0-0",
				Count:    100,
			}).Result()
			cancel()

			if err == nil && len(msgs) > 0 {
				slog.Info("Auto-claimed pending stream messages", "count", len(msgs))
				w.processMessages(ctx, msgs)
			}
		}
	}
}

func errorsIsContextCanceled(err error) bool {
	return err == context.Canceled || err == context.DeadlineExceeded
}
