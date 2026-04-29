package domain

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
)

// EventType defines the type of ad telemetry event.
type EventType string

const (
	EventTypeImpression EventType = "impression"
	EventTypeClick      EventType = "click"
)

// Biometrics carries client-side behavioral sensor and touchscreen dynamics.
type Biometrics struct {
	TouchPressure       float64 `json:"touch_pressure"`       // Normalized [0.0, 1.0]
	TouchMajorRadius    float64 `json:"touch_major_radius"`   // Finger contact area (px)
	SwipeDurationMs     int64   `json:"swipe_duration_ms"`    // Touch down to touch up
	TrajectoryPoints    int     `json:"trajectory_points"`    // Coordinate sample count
	TrajectoryCurvature float64 `json:"trajectory_curvature"` // Deviation from straight line
	GyroVariance        float64 `json:"gyro_variance"`        // Hand tremor variance
	IsEmulator          bool    `json:"is_emulator"`          // Hardware build check
}

// Event represents an ad impression or click event ingested by ClickGuard.
type Event struct {
	EventID      string      `json:"event_id"`
	EventType    EventType   `json:"event_type"`
	CampaignID   string      `json:"campaign_id"`
	PlacementID  string      `json:"placement_id"`
	PublisherID  string      `json:"publisher_id,omitempty"`
	DeviceID     string      `json:"device_id"`
	IP           string      `json:"ip"`
	UserAgent    string      `json:"user_agent"`
	ImpressionID string      `json:"impression_id,omitempty"`
	ClickCost    float64     `json:"click_cost,omitempty"`
	Timestamp    time.Time   `json:"timestamp"`
	Biometrics   *Biometrics `json:"biometrics,omitempty"`

	// GroundTruth (used in synthetic generation / benchmarks, stripped or ignored in production)
	IsFraudGroundTruth    bool   `json:"is_fraud_ground_truth,omitempty"`
	FraudTypeGroundTruth  string `json:"fraud_type_ground_truth,omitempty"`
}

var (
	ErrMissingEventID     = errors.New("event_id is required")
	ErrInvalidEventType   = errors.New("event_type must be 'impression' or 'click'")
	ErrMissingCampaignID  = errors.New("campaign_id is required")
	ErrMissingPlacementID = errors.New("placement_id is required")
	ErrMissingDeviceID    = errors.New("device_id is required")
	ErrInvalidIP          = errors.New("ip must be a valid IPv4 or IPv6 address")
	ErrMissingUserAgent   = errors.New("user_agent is required")
	ErrMissingImpressionID= errors.New("impression_id is required for click events")
	ErrZeroTimestamp      = errors.New("timestamp cannot be zero")
	ErrFutureTimestamp    = errors.New("timestamp cannot be more than 10 minutes in the future")
	ErrAncientTimestamp   = errors.New("timestamp cannot be more than 7 days in the past")
)

// Validate performs structural and semantic checks on the event.
func (e *Event) Validate() error {
	if strings.TrimSpace(e.EventID) == "" {
		return ErrMissingEventID
	}
	if e.EventType != EventTypeImpression && e.EventType != EventTypeClick {
		return fmt.Errorf("%w: got %q", ErrInvalidEventType, e.EventType)
	}
	if strings.TrimSpace(e.CampaignID) == "" {
		return ErrMissingCampaignID
	}
	if strings.TrimSpace(e.PlacementID) == "" {
		return ErrMissingPlacementID
	}
	if strings.TrimSpace(e.DeviceID) == "" {
		return ErrMissingDeviceID
	}
	if net.ParseIP(strings.TrimSpace(e.IP)) == nil {
		return fmt.Errorf("%w: %q", ErrInvalidIP, e.IP)
	}
	if strings.TrimSpace(e.UserAgent) == "" {
		return ErrMissingUserAgent
	}
	if e.EventType == EventTypeClick && strings.TrimSpace(e.ImpressionID) == "" {
		return ErrMissingImpressionID
	}
	if e.Timestamp.IsZero() {
		return ErrZeroTimestamp
	}

	now := time.Now()
	if e.Timestamp.After(now.Add(10 * time.Minute)) {
		return ErrFutureTimestamp
	}
	if e.Timestamp.Before(now.Add(-7 * 24 * time.Hour)) {
		return ErrAncientTimestamp
	}

	return nil
}
