package mlclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/telemetry"
)

// Client handles communication with the Python FastAPI ML Scoring Service.
type Client struct {
	baseURL         string
	httpClient      *http.Client
	threshold       float64
	maxFailures     int
	mu              sync.RWMutex
	consecutiveFails int
	circuitOpenUntil time.Time
}

// NewClient initializes the ML scoring HTTP client.
func NewClient(baseURL string, timeout time.Duration, anomalyThreshold float64, maxFailures int) *Client {
	return &Client{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: timeout,
		},
		threshold:   anomalyThreshold,
		maxFailures: maxFailures,
	}
}

type clickFeatureInput struct {
	ClickID             string  `json:"click_id"`
	ClickToImpressionMs float64 `json:"click_to_impression_ms"`
	IPVelocity10s       float64 `json:"ip_velocity_10s"`
	DeviceVelocity10s   float64 `json:"device_velocity_10s"`
	DeviceVelocity60s   float64 `json:"device_velocity_60s"`
	IsDatacenterIP      float64 `json:"is_datacenter_ip"`
	IsBotUA             float64 `json:"is_bot_ua"`
	Hour                int     `json:"hour"`
	TouchPressure       float64 `json:"touch_pressure"`
	TrajectoryCurvature float64 `json:"trajectory_curvature"`
	GyroVariance        float64 `json:"gyro_variance"`
	IsEmulator          float64 `json:"is_emulator"`
}

type batchScoreRequest struct {
	Events []clickFeatureInput `json:"events"`
}

type scoreResult struct {
	ClickID      string  `json:"click_id"`
	AnomalyScore float64 `json:"anomaly_score"`
	IsAnomaly    bool    `json:"is_anomaly"`
}

type batchScoreResponse struct {
	Results []scoreResult `json:"results"`
}

// ScoreBatch sends click features to the ML service and updates scores in place.
func (c *Client) ScoreBatch(ctx context.Context, clicks []domain.ScoredClick) ([]domain.ScoredClick, error) {
	if len(clicks) == 0 {
		return clicks, nil
	}

	// 1. Circuit breaker check
	if c.isCircuitOpen() {
		telemetry.MLCircuitBreakerTrippedTotal.Inc()
		// Fallback: keep existing rule-based scores
		return clicks, nil
	}

	// 2. Build feature payload
	features := make([]clickFeatureInput, len(clicks))
	for i, sc := range clicks {
		isDC := 0.0
		if sc.RuleTriggered == "RULE_DATACENTER_IP" {
			isDC = 1.0
		}
		isBot := 0.0
		if sc.RuleTriggered == "RULE_KNOWN_BOT_UA" {
			isBot = 1.0
		}

		touchPressure := 0.5
		trajCurv := 0.18
		gyroVar := 0.025
		isEmu := 0.0
		if sc.Biometrics != nil {
			touchPressure = sc.Biometrics.TouchPressure
			trajCurv = sc.Biometrics.TrajectoryCurvature
			gyroVar = sc.Biometrics.GyroVariance
			if sc.Biometrics.IsEmulator {
				isEmu = 1.0
			}
		}

		features[i] = clickFeatureInput{
			ClickID:             sc.ClickID,
			ClickToImpressionMs: float64(sc.ClickToImpressionMs),
			IPVelocity10s:       1.0,
			DeviceVelocity10s:   1.0,
			DeviceVelocity60s:   2.0,
			IsDatacenterIP:      isDC,
			IsBotUA:             isBot,
			Hour:                sc.Timestamp.Hour(),
			TouchPressure:       touchPressure,
			TrajectoryCurvature: trajCurv,
			GyroVariance:        gyroVar,
			IsEmulator:          isEmu,
		}
	}

	reqBody, err := json.Marshal(batchScoreRequest{Events: features})
	if err != nil {
		return clicks, err
	}

	// 3. HTTP Call to FastAPI
	start := time.Now()
	url := fmt.Sprintf("%s/score", c.baseURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqBody))
	if err != nil {
		return clicks, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	telemetry.MLScoreDurationSeconds.Observe(time.Since(start).Seconds())

	if err != nil {
		c.recordFailure()
		return clicks, nil // Graceful fallback
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		c.recordFailure()
		return clicks, nil // Graceful fallback
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		c.recordFailure()
		return clicks, nil
	}

	var scoreResp batchScoreResponse
	if err := json.Unmarshal(body, &scoreResp); err != nil {
		c.recordFailure()
		return clicks, nil
	}

	c.recordSuccess()

	// 4. Merge ML scores back into clicks
	scoreMap := make(map[string]scoreResult, len(scoreResp.Results))
	for _, res := range scoreResp.Results {
		scoreMap[res.ClickID] = res
	}

	for i := range clicks {
		if res, exists := scoreMap[clicks[i].ClickID]; exists {
			clicks[i].MLScore = res.AnomalyScore
			// If rule already flagged fraud, rule takes priority
			if !clicks[i].IsFraud && res.AnomalyScore >= c.threshold {
				clicks[i].IsFraud = true
				clicks[i].FraudReason = domain.ReasonMLAnomaly
				clicks[i].FraudScore = res.AnomalyScore
			}
		}
	}

	return clicks, nil
}

func (c *Client) isCircuitOpen() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return time.Now().Before(c.circuitOpenUntil)
}

func (c *Client) recordFailure() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.consecutiveFails++
	if c.consecutiveFails >= c.maxFailures {
		// Open circuit breaker for 10 seconds
		c.circuitOpenUntil = time.Now().Add(10 * time.Second)
		telemetry.MLCircuitBreakerTrippedTotal.Inc()
	}
}

func (c *Client) recordSuccess() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.consecutiveFails = 0
	c.circuitOpenUntil = time.Time{}
}
