package domain

import (
	"time"
)

// CampaignQualityReport represents aggregated valid vs invalid metrics for a campaign.
type CampaignQualityReport struct {
	CampaignID       string               `json:"campaign_id"`
	TimeRangeFrom    time.Time            `json:"from"`
	TimeRangeTo      time.Time            `json:"to"`
	TotalImpressions uint64               `json:"total_impressions"`
	TotalClicks      uint64               `json:"total_clicks"`
	ValidClicks      uint64               `json:"valid_clicks"`
	InvalidClicks    uint64               `json:"invalid_clicks"`
	FraudRatePct     float64              `json:"fraud_rate_pct"`
	ReasonsBreakdown map[string]uint64    `json:"reasons_breakdown"`
	Placements       []PlacementBreakdown `json:"placements"`
}

// PlacementBreakdown captures traffic breakdown per placement.
type PlacementBreakdown struct {
	PlacementID   string  `json:"placement_id"`
	TotalClicks   uint64  `json:"total_clicks"`
	InvalidClicks uint64  `json:"invalid_clicks"`
	FraudRatePct  float64 `json:"fraud_rate_pct"`
}

// ModelMetadata represents active ML model version and performance stats.
type ModelMetadata struct {
	ActiveModelVersion string             `json:"active_model_version"`
	Algorithm          string             `json:"algorithm"`
	TrainedAt          time.Time          `json:"trained_at"`
	Features           []string           `json:"features"`
	BaselineMetrics    map[string]float64 `json:"baseline_metrics"`
}
