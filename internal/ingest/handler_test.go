package ingest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/ingest"
)

func TestIngestHandler_Healthz(t *testing.T) {
	h := ingest.NewIngestHandler(nil, "test_stream", nil, nil, nil, nil)

	req := httptest.NewRequest("GET", "/healthz", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var res map[string]string
	_ = json.Unmarshal(w.Body.Bytes(), &res)
	if res["status"] != "ok" {
		t.Errorf("expected status ok, got %v", res["status"])
	}
}

func TestIngestHandler_Dashboard(t *testing.T) {
	h := ingest.NewIngestHandler(nil, "test_stream", nil, nil, nil, nil)

	req := httptest.NewRequest("GET", "/dashboard", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for dashboard, got %d", w.Code)
	}
	if !strings.Contains(w.Header().Get("Content-Type"), "text/html") {
		t.Errorf("expected text/html content-type, got %s", w.Header().Get("Content-Type"))
	}
	if !strings.Contains(w.Body.String(), "ClickGuard") {
		t.Errorf("expected ClickGuard in body")
	}
}

func TestIngestHandler_Events_Deduplication(t *testing.T) {
	dedupe := ingest.NewMemoryDeduplicator(1 * time.Hour)
	h := ingest.NewIngestHandler(nil, "test_stream", dedupe, nil, nil, nil)

	event := domain.Event{
		EventID:     "evt_dup_1",
		EventType:   domain.EventTypeImpression,
		CampaignID:  "camp_test",
		PlacementID: "plc_test",
		DeviceID:    "dev_123",
		IP:          "192.168.1.100",
		UserAgent:   "Mozilla/5.0",
		Timestamp:   time.Now(),
	}

	body, _ := json.Marshal(event)

	// First submission: accepted
	req1 := httptest.NewRequest("POST", "/v1/events", bytes.NewReader(body))
	w1 := httptest.NewRecorder()
	h.ServeHTTP(w1, req1)

	if w1.Code != http.StatusOK {
		t.Fatalf("expected first request 200, got %d: %s", w1.Code, w1.Body.String())
	}

	var res1 map[string]interface{}
	_ = json.Unmarshal(w1.Body.Bytes(), &res1)
	if res1["accepted"].(float64) != 1 || res1["duplicates"].(float64) != 0 {
		t.Errorf("expected 1 accepted, 0 duplicate, got %+v", res1)
	}

	// Second submission with same EventID: duplicate dropped
	req2 := httptest.NewRequest("POST", "/v1/events", bytes.NewReader(body))
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, req2)

	if w2.Code != http.StatusOK {
		t.Fatalf("expected duplicate request 200, got %d", w2.Code)
	}

	var res2 map[string]interface{}
	_ = json.Unmarshal(w2.Body.Bytes(), &res2)
	if res2["accepted"].(float64) != 0 || res2["duplicates"].(float64) != 1 {
		t.Errorf("expected 0 accepted, 1 duplicate, got %+v", res2)
	}
}

func TestIngestHandler_BatchEvents(t *testing.T) {
	dedupe := ingest.NewMemoryDeduplicator(1 * time.Hour)
	h := ingest.NewIngestHandler(nil, "test_stream", dedupe, nil, nil, nil)

	batch := map[string]interface{}{
		"events": []domain.Event{
			{
				EventID:     "evt_batch_1",
				EventType:   domain.EventTypeImpression,
				CampaignID:  "camp_test",
				PlacementID: "plc_test",
				DeviceID:    "dev_1",
				IP:          "192.168.1.1",
				UserAgent:   "Mozilla/5.0",
				Timestamp:   time.Now(),
			},
			{
				EventID:     "evt_batch_2",
				EventType:   domain.EventTypeImpression,
				CampaignID:  "camp_test",
				PlacementID: "plc_test",
				DeviceID:    "dev_2",
				IP:          "192.168.1.2",
				UserAgent:   "Mozilla/5.0",
				Timestamp:   time.Now(),
			},
		},
	}

	body, _ := json.Marshal(batch)
	req := httptest.NewRequest("POST", "/v1/events", bytes.NewReader(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	var res map[string]interface{}
	_ = json.Unmarshal(w.Body.Bytes(), &res)
	if res["accepted"].(float64) != 2 {
		t.Errorf("expected 2 accepted, got %v", res["accepted"])
	}
}

func TestIngestHandler_Readyz(t *testing.T) {
	chPingSuccess := func(ctx context.Context) error { return nil }
	h := ingest.NewIngestHandler(nil, "test_stream", nil, nil, nil, chPingSuccess)

	req := httptest.NewRequest("GET", "/readyz", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
}

func TestIngestHandler_GetModel(t *testing.T) {
	h := ingest.NewIngestHandler(nil, "test_stream", nil, nil, nil, nil)

	req := httptest.NewRequest("GET", "/v1/models", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var meta domain.ModelMetadata
	if err := json.Unmarshal(w.Body.Bytes(), &meta); err != nil {
		t.Fatalf("failed to parse model metadata: %v", err)
	}
	if meta.ActiveModelVersion == "" {
		t.Errorf("expected active model version, got empty")
	}
}

func TestIngestHandler_ClickReview(t *testing.T) {
	h := ingest.NewIngestHandler(nil, "test_stream", nil, nil, nil, nil)

	reviewPayload := map[string]string{
		"verdict":      "fraud",
		"fraud_reason": "click_injection",
		"reviewer":     "senior_analyst",
		"notes":        "Sub-human reaction time observed",
	}
	body, _ := json.Marshal(reviewPayload)

	req := httptest.NewRequest("POST", "/v1/clicks/clk_test_123/review", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}

	var res map[string]interface{}
	_ = json.Unmarshal(w.Body.Bytes(), &res)
	if res["status"] != "recorded" || res["click_id"] != "clk_test_123" {
		t.Errorf("unexpected response: %+v", res)
	}
}
