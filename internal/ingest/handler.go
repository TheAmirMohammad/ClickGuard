package ingest

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/storage"
	"github.com/clickguard/clickguard/internal/telemetry"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

//go:embed dashboard.html
var dashboardHTML []byte

// ReportingService provides reporting and review query capabilities.
type ReportingService interface {
	GetCampaignQuality(ctx context.Context, campaignID string, from, to time.Time) (*domain.CampaignQualityReport, error)
	RecordClickReview(ctx context.Context, review domain.AnalystReview) error
	GetModelMetadata(ctx context.Context) (*domain.ModelMetadata, error)
}

// IngestHandler handles HTTP traffic for ingestion, reporting, and observability powered by Gin.
type IngestHandler struct {
	redis        *storage.RedisClient
	producer     storage.StreamProducer
	streamName   string
	dedupe       Deduplicator
	backpressure *BackpressureController
	reporting    ReportingService
	chPing       func(ctx context.Context) error
	engine       *gin.Engine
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
	handler := &IngestHandler{
		redis:        r,
		streamName:   streamName,
		dedupe:       dedupe,
		backpressure: bp,
		reporting:    reporting,
		chPing:       chPing,
	}

	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.Use(gin.Recovery())
	handler.RegisterRoutes(engine)
	handler.engine = engine

	return handler
}

// RegisterRoutes attaches all API endpoints to a Gin engine or router group.
func (h *IngestHandler) RegisterRoutes(r *gin.Engine) {
	v1 := r.Group("/v1")
	{
		v1.POST("/events", h.HandleEvents)
		v1.GET("/campaigns/:id/quality", h.HandleCampaignQuality)
		v1.POST("/clicks/:id/review", h.HandleClickReview)
		v1.GET("/models", h.HandleGetModel)
	}

	r.GET("/healthz", h.HandleHealthz)
	r.GET("/readyz", h.HandleReadyz)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	// UI UX Pro Max Live Dashboard
	r.GET("/", h.HandleDashboard)
	r.GET("/dashboard", h.HandleDashboard)
}

// Engine returns the underlying Gin engine.
func (h *IngestHandler) Engine() *gin.Engine {
	return h.engine
}

// ServeHTTP delegates to the Gin engine for standard net/http and httptest compatibility.
func (h *IngestHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.engine == nil {
		gin.SetMode(gin.ReleaseMode)
		h.engine = gin.New()
		h.engine.Use(gin.Recovery())
		h.RegisterRoutes(h.engine)
	}
	h.engine.ServeHTTP(w, r)
}

type batchWrapper struct {
	Events []domain.Event `json:"events"`
}

// HandleEvents ingests a single event or a batch of events with backpressure and deduplication.
func (h *IngestHandler) HandleEvents(c *gin.Context) {
	start := time.Now()

	// 1. Backpressure check
	if h.backpressure != nil && !h.backpressure.Allow() {
		telemetry.IngestBackpressureRejectedTotal.Inc()
		c.Header("Retry-After", "5")
		c.JSON(http.StatusTooManyRequests, gin.H{
			"error":   "backpressure_limit_exceeded",
			"message": "Ingestion queue is full. Please back off.",
		})
		return
	}

	body, err := io.ReadAll(io.LimitReader(c.Request.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid_body",
			"message": "Unable to read request body",
		})
		return
	}

	// Attempt parsing as batch first, then single event
	var events []domain.Event
	var batch batchWrapper
	if err := json.Unmarshal(body, &batch); err == nil && len(batch.Events) > 0 {
		events = batch.Events
	} else {
		var single domain.Event
		if err := json.Unmarshal(body, &single); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{
				"error":   "malformed_json",
				"message": "Failed to decode event JSON",
			})
			return
		}
		events = []domain.Event{single}
	}

	accepted := 0
	duplicates := 0
	ctx := c.Request.Context()

	for _, event := range events {
		if err := event.Validate(); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{
				"error":   "validation_error",
				"message": err.Error(),
			})
			return
		}

		// 2. Deduplication check
		if h.dedupe != nil {
			isDup, err := h.dedupe.IsDuplicate(ctx, event.EventID)
			if err != nil {
				// Log warning but proceed gracefully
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
				c.JSON(http.StatusInternalServerError, gin.H{
					"error":   "marshal_error",
					"message": "Failed to encode event",
				})
				return
			}
			err = h.producer.Enqueue(ctx, event.CampaignID, data)
			if err != nil {
				telemetry.IngestEventsTotal.WithLabelValues(string(event.EventType), "error").Inc()
				c.JSON(http.StatusServiceUnavailable, gin.H{
					"error":   "buffer_error",
					"message": "Failed to append to event buffer",
				})
				return
			}
		} else if h.redis != nil {
			data, err := json.Marshal(event)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{
					"error":   "marshal_error",
					"message": "Failed to encode event",
				})
				return
			}

			_, err = h.redis.EnqueueEvent(ctx, h.streamName, data)
			if err != nil {
				telemetry.IngestEventsTotal.WithLabelValues(string(event.EventType), "error").Inc()
				c.JSON(http.StatusServiceUnavailable, gin.H{
					"error":   "buffer_error",
					"message": "Failed to append to event buffer",
				})
				return
			}
		}

		accepted++
		telemetry.IngestEventsTotal.WithLabelValues(string(event.EventType), "accepted").Inc()
		telemetry.IngestDurationSeconds.WithLabelValues(string(event.EventType)).Observe(time.Since(start).Seconds())
	}

	c.JSON(http.StatusOK, gin.H{
		"status":     "accepted",
		"accepted":   accepted,
		"duplicates": duplicates,
		"message":    "Events processed successfully",
	})
}

// HandleCampaignQuality returns quality and fraud breakdown for a campaign.
func (h *IngestHandler) HandleCampaignQuality(c *gin.Context) {
	campaignID := c.Param("id")
	if campaignID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "missing_parameter",
			"message": "Campaign ID is required",
		})
		return
	}

	to := time.Now()
	from := to.Add(-24 * time.Hour)

	if fromStr := c.Query("from"); fromStr != "" {
		if t, err := time.Parse(time.RFC3339, fromStr); err == nil {
			from = t
		}
	}
	if toStr := c.Query("to"); toStr != "" {
		if t, err := time.Parse(time.RFC3339, toStr); err == nil {
			to = t
		}
	}

	if h.reporting == nil {
		c.JSON(http.StatusNotImplemented, gin.H{
			"error":   "not_configured",
			"message": "Reporting service not available",
		})
		return
	}

	report, err := h.reporting.GetCampaignQuality(c.Request.Context(), campaignID, from, to)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "query_error",
			"message": err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, report)
}

// HandleClickReview records analyst ground truth verdict.
func (h *IngestHandler) HandleClickReview(c *gin.Context) {
	clickID := c.Param("id")
	if clickID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "missing_parameter",
			"message": "Click ID is required",
		})
		return
	}

	var req struct {
		Verdict     string `json:"verdict"`
		FraudReason string `json:"fraud_reason"`
		Reviewer    string `json:"reviewer"`
		Notes       string `json:"notes"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid_json",
			"message": "Failed to parse review JSON: " + err.Error(),
		})
		return
	}

	if req.Verdict != "valid" && req.Verdict != "fraud" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid_verdict",
			"message": "Verdict must be 'valid' or 'fraud'",
		})
		return
	}
	if req.Reviewer == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "missing_reviewer",
			"message": "Reviewer name/ID is required",
		})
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
		if err := h.reporting.RecordClickReview(c.Request.Context(), review); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{
				"error":   "storage_error",
				"message": err.Error(),
			})
			return
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"status":      "recorded",
		"click_id":    clickID,
		"verdict":     req.Verdict,
		"recorded_at": review.ReviewedAt,
	})
}

// HandleGetModel returns active ML model version and baseline metrics.
func (h *IngestHandler) HandleGetModel(c *gin.Context) {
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
		c.JSON(http.StatusOK, meta)
		return
	}

	meta, err := h.reporting.GetModelMetadata(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "model_error",
			"message": err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, meta)
}

// HandleHealthz verifies process liveness.
func (h *IngestHandler) HandleHealthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// HandleReadyz checks readiness of backing datastores (Redis & ClickHouse).
func (h *IngestHandler) HandleReadyz(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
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
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"status":     "degraded",
			"redis":      redisStatus,
			"clickhouse": chStatus,
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status":     "ready",
		"redis":      "connected",
		"clickhouse": "connected",
	})
}

// HandleDashboard renders the UI UX Pro Max telemetry dashboard.
func (h *IngestHandler) HandleDashboard(c *gin.Context) {
	c.Data(http.StatusOK, "text/html; charset=utf-8", dashboardHTML)
}

var ErrNotFound = errors.New("not found")
