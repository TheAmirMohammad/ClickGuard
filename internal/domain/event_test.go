package domain_test

import (
	"testing"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
)

func TestEvent_Validate(t *testing.T) {
	now := time.Now()

	validImpression := domain.Event{
		EventID:     "evt_1001",
		EventType:   domain.EventTypeImpression,
		CampaignID:  "camp_1",
		PlacementID: "plc_top",
		DeviceID:    "dev_abc",
		IP:          "192.168.1.1",
		UserAgent:   "Mozilla/5.0",
		Timestamp:   now,
	}

	if err := validImpression.Validate(); err != nil {
		t.Fatalf("expected valid impression, got error: %v", err)
	}

	validClick := domain.Event{
		EventID:      "evt_1002",
		EventType:    domain.EventTypeClick,
		CampaignID:   "camp_1",
		PlacementID:  "plc_top",
		DeviceID:     "dev_abc",
		IP:           "192.168.1.1",
		UserAgent:    "Mozilla/5.0",
		ImpressionID: "evt_1001",
		Timestamp:    now,
	}

	if err := validClick.Validate(); err != nil {
		t.Fatalf("expected valid click, got error: %v", err)
	}

	// Missing event ID
	e := validImpression
	e.EventID = ""
	if err := e.Validate(); err == nil {
		t.Error("expected error for empty event ID")
	}

	// Invalid event type
	e = validImpression
	e.EventType = "purchase"
	if err := e.Validate(); err == nil {
		t.Error("expected error for invalid event type")
	}

	// Click missing impression ID
	e = validClick
	e.ImpressionID = ""
	if err := e.Validate(); err == nil {
		t.Error("expected error for click without impression_id")
	}

	// Invalid IP
	e = validImpression
	e.IP = "not-an-ip"
	if err := e.Validate(); err == nil {
		t.Error("expected error for invalid IP")
	}

	// Future timestamp
	e = validImpression
	e.Timestamp = now.Add(20 * time.Minute)
	if err := e.Validate(); err == nil {
		t.Error("expected error for future timestamp")
	}
}
