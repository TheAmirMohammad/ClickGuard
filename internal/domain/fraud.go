package domain

import (
	"time"
)

// FraudReason categorizes why a click was flagged as invalid.
type FraudReason string

const (
	ReasonValid           FraudReason = "valid"
	ReasonClickInjection  FraudReason = "click_injection"
	ReasonOrphanClick     FraudReason = "orphan_click"
	ReasonDeviceVelocity  FraudReason = "device_velocity"
	ReasonIPVelocity      FraudReason = "ip_velocity"
	ReasonBotUserAgent    FraudReason = "bot_user_agent"
	ReasonDatacenterIP    FraudReason = "datacenter_ip"
	ReasonBiometricBot    FraudReason = "biometric_bot"
	ReasonEmulator        FraudReason = "emulator"
	ReasonMLAnomaly       FraudReason = "ml_anomaly"
)

// ScoredClick represents an enriched click evaluated through deterministic rules and ML model.
type ScoredClick struct {
	ClickID               string      `json:"click_id"`
	ImpressionID          string      `json:"impression_id"`
	CampaignID            string      `json:"campaign_id"`
	PlacementID           string      `json:"placement_id"`
	PublisherID           string      `json:"publisher_id"`
	DeviceID              string      `json:"device_id"`
	IP                    string      `json:"ip"`
	UserAgent             string      `json:"user_agent"`
	ClickCost             float64     `json:"click_cost"`
	Timestamp             time.Time   `json:"timestamp"`
	ClickToImpressionMs   int64       `json:"click_to_impression_ms"`
	Biometrics            *Biometrics `json:"biometrics,omitempty"`
	IsFraud               bool        `json:"is_fraud"`
	FraudScore            float64     `json:"fraud_score"`
	FraudReason           FraudReason `json:"fraud_reason"`
	RuleTriggered         string      `json:"rule_triggered,omitempty"`
	MLScore               float64     `json:"ml_score"`
	EvaluatedAt           time.Time   `json:"evaluated_at"`

	// GroundTruth (if available from synthetic generator)
	IsFraudGroundTruth    bool        `json:"is_fraud_ground_truth,omitempty"`
	FraudTypeGroundTruth  string      `json:"fraud_type_ground_truth,omitempty"`
}

// AnalystReview represents a verified human label for a click.
type AnalystReview struct {
	ClickID     string    `json:"click_id"`
	Verdict     string    `json:"verdict"` // "valid" or "fraud"
	FraudReason string    `json:"fraud_reason,omitempty"`
	Reviewer    string    `json:"reviewer"`
	Notes       string    `json:"notes,omitempty"`
	ReviewedAt  time.Time `json:"reviewed_at"`
}
