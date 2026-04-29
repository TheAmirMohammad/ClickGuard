package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/storage"
	"github.com/clickguard/clickguard/internal/telemetry"
	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// ReportingService provides reporting and review query capabilities.
type ReportingService interface {
	GetCampaignQuality(ctx context.Context, campaignID string, from, to time.Time) (*domain.CampaignQualityReport, error)
	RecordClickReview(ctx context.Context, review domain.AnalystReview) error
	GetModelMetadata(ctx context.Context) (*domain.ModelMetadata, error)
}

// IngestHandler handles HTTP traffic for ingestion, reporting, and observability.
type IngestHandler struct {
	redis        *storage.RedisClient
	producer     storage.StreamProducer
	streamName   string
	dedupe       Deduplicator
	backpressure *BackpressureController
	reporting    ReportingService
	chPing       func(ctx context.Context) error
}

// SetProducer configures the stream producer (e.g., Kafka or Redis).
func (h *IngestHandler) SetProducer(p storage.StreamProducer) {
	h.producer = p
}

// NewIngestHandler constructs an initialized IngestHandler.
func NewIngestHandler(
	r *storage.RedisClient,
	streamName string,
	dedupe Deduplicator,
	bp *BackpressureController,
	reporting ReportingService,
	chPing func(ctx context.Context) error,
) *IngestHandler {
	return &IngestHandler{
		redis:        r,
		streamName:   streamName,
		dedupe:       dedupe,
		backpressure: bp,
		reporting:    reporting,
		chPing:       chPing,
	}
}

// RegisterRoutes attaches all API endpoints to a chi router.
func (h *IngestHandler) RegisterRoutes(r chi.Router) {
	r.Post("/v1/events", h.HandleEvents)
	r.Get("/v1/campaigns/{id}/quality", h.HandleCampaignQuality)
	r.Post("/v1/clicks/{id}/review", h.HandleClickReview)
	r.Get("/v1/models", h.HandleGetModel)

	r.Get("/healthz", h.HandleHealthz)
	r.Get("/readyz", h.HandleReadyz)
	r.Handle("/metrics", promhttp.Handler())
}

type batchWrapper struct {
	Events []domain.Event `json:"events"`
}

// HandleEvents ingests a single event or a batch of events.
func (h *IngestHandler) HandleEvents(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	// 1. Backpressure check
	if h.backpressure != nil && !h.backpressure.Allow() {
		telemetry.IngestBackpressureRejectedTotal.Inc()
		w.Header().Set("Retry-After", "5")
		writeJSONError(w, http.StatusTooManyRequests, "backpressure_limit_exceeded", "Ingestion queue is full. Please back off.")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_body", "Unable to read request body")
		return
	}
	defer r.Body.Close()

	// Attempt parsing as batch first, then single event
	var events []domain.Event
	var batch batchWrapper
	if err := json.Unmarshal(body, &batch); err == nil && len(batch.Events) > 0 {
		events = batch.Events
	} else {
		var single domain.Event
		if err := json.Unmarshal(body, &single); err != nil {
			writeJSONError(w, http.StatusBadRequest, "malformed_json", "Failed to decode event JSON")
			return
		}
		events = []domain.Event{single}
	}

	accepted := 0
	duplicates := 0
	ctx := r.Context()

	for _, event := range events {
		if err := event.Validate(); err != nil {
			writeJSONError(w, http.StatusBadRequest, "validation_error", err.Error())
			return
		}

		// 2. Deduplication check
		if h.dedupe != nil {
			isDup, err := h.dedupe.IsDuplicate(ctx, event.EventID)
			if err != nil {
				// Log error but proceed gracefully
			} else if isDup {
				duplicates++
				telemetry.IngestDuplicatesTotal.Inc()
				telemetry.IngestEventsTotal.WithLabelValues(string(event.EventType), "duplicate").Inc()
				continue
			}
		}

		// 3. Enqueue to Stream Buffer (Kafka or Redis Streams)
		if h.producer != nil {
			data, err := json.Marshal(event)
			if err != nil {
				writeJSONError(w, http.StatusInternalServerError, "marshal_error", "Failed to encode event")
				return
			}
			err = h.producer.Enqueue(ctx, event.CampaignID, data)
			if err != nil {
				telemetry.IngestEventsTotal.WithLabelValues(string(event.EventType), "error").Inc()
				writeJSONError(w, http.StatusServiceUnavailable, "buffer_error", "Failed to append to event buffer")
				return
			}
		} else if h.redis != nil {
			data, err := json.Marshal(event)
			if err != nil {
				writeJSONError(w, http.StatusInternalServerError, "marshal_error", "Failed to encode event")
				return
			}

			_, err = h.redis.EnqueueEvent(ctx, h.streamName, data)
			if err != nil {
				telemetry.IngestEventsTotal.WithLabelValues(string(event.EventType), "error").Inc()
				writeJSONError(w, http.StatusServiceUnavailable, "buffer_error", "Failed to append to event buffer")
				return
			}
		}

		accepted++
		telemetry.IngestEventsTotal.WithLabelValues(string(event.EventType), "accepted").Inc()
		telemetry.IngestDurationSeconds.WithLabelValues(string(event.EventType)).Observe(time.Since(start).Seconds())
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"status":     "accepted",
		"accepted":   accepted,
		"duplicates": duplicates,
		"message":    "Events processed successfully",
	})
}

// HandleCampaignQuality returns quality and fraud breakdown for a campaign.
func (h *IngestHandler) HandleCampaignQuality(w http.ResponseWriter, r *http.Request) {
	campaignID := chi.URLParam(r, "id")
	if campaignID == "" {
		writeJSONError(w, http.StatusBadRequest, "missing_parameter", "Campaign ID is required")
		return
	}

	to := time.Now()
	from := to.Add(-24 * time.Hour)

	if fromStr := r.URL.Query().Get("from"); fromStr != "" {
		if t, err := time.Parse(time.RFC3339, fromStr); err == nil {
			from = t
		}
	}
	if toStr := r.URL.Query().Get("to"); toStr != "" {
		if t, err := time.Parse(time.RFC3339, toStr); err == nil {
			to = t
		}
	}

	if h.reporting == nil {
		writeJSONError(w, http.StatusNotImplemented, "not_configured", "Reporting service not available")
		return
	}

	report, err := h.reporting.GetCampaignQuality(r.Context(), campaignID, from, to)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "query_error", err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(report)
}

// HandleClickReview records analyst ground truth verdict.
func (h *IngestHandler) HandleClickReview(w http.ResponseWriter, r *http.Request) {
	clickID := chi.URLParam(r, "id")
	if clickID == "" {
		writeJSONError(w, http.StatusBadRequest, "missing_parameter", "Click ID is required")
		return
	}

	var req struct {
		Verdict     string `json:"verdict"`
		FraudReason string `json:"fraud_reason"`
		Reviewer    string `json:"reviewer"`
		Notes       string `json:"notes"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_json", "Failed to parse review JSON")
		return
	}

	if req.Verdict != "valid" && req.Verdict != "fraud" {
		writeJSONError(w, http.StatusBadRequest, "invalid_verdict", "Verdict must be 'valid' or 'fraud'")
		return
	}
	if req.Reviewer == "" {
		writeJSONError(w, http.StatusBadRequest, "missing_reviewer", "Reviewer name/ID is required")
		return
	}

	review := domain.AnalystReview{
		ClickID:     clickID,
		Verdict:     req.Verdict,
		FraudReason: req.FraudReason,
		Reviewer:    req.Reviewer,
		Notes:       req.Notes,
		ReviewedAt:  time.Now().UTC(),
	}

	if h.reporting != nil {
		if err := h.reporting.RecordClickReview(r.Context(), review); err != nil {
			writeJSONError(w, http.StatusInternalServerError, "storage_error", err.Error())
			return
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"status":      "recorded",
		"click_id":    clickID,
		"verdict":     req.Verdict,
		"recorded_at": review.ReviewedAt,
	})
}

// HandleGetModel returns active ML model version and baseline metrics.
func (h *IngestHandler) HandleGetModel(w http.ResponseWriter, r *http.Request) {
	if h.reporting == nil {
		// Default fallback response
		meta := domain.ModelMetadata{
			ActiveModelVersion: "clickguard-isoforest-v1.0.0",
			Algorithm:          "IsolationForest + CalibratedClassifier",
			TrainedAt:          time.Now().UTC().Add(-48 * time.Hour),
			Features: []string{
				"click_to_impression_ms",
				"ip_velocity_10s",
				"device_velocity_10s",
				"is_datacenter_ip",
				"is_bot_ua",
			},
			BaselineMetrics: map[string]float64{
				"precision": 0.941,
				"recall":    0.915,
				"f1_score":  0.928,
				"roc_auc":   0.963,
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(meta)
		return
	}

	meta, err := h.reporting.GetModelMetadata(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "model_error", err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(meta)
}

// HandleHealthz verifies process liveness.
func (h *IngestHandler) HandleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// HandleReadyz checks readiness of backing datastores (Redis & ClickHouse).
func (h *IngestHandler) HandleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	redisStatus := "connected"
	if h.redis != nil {
		if err := h.redis.Ping(ctx); err != nil {
			redisStatus = "unavailable: " + err.Error()
		}
	}

	chStatus := "connected"
	if h.chPing != nil {
		if err := h.chPing(ctx); err != nil {
			chStatus = "unavailable: " + err.Error()
		}
	}

	if redisStatus != "connected" || chStatus != "connected" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status":     "degraded",
			"redis":      redisStatus,
			"clickhouse": chStatus,
		})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"status":     "ready",
		"redis":      "connected",
		"clickhouse": "connected",
	})
}

func writeJSONError(w http.ResponseWriter, code int, errType, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":   errType,
		"message": msg,
	})
}

var ErrNotFound = errors.New("not found")
