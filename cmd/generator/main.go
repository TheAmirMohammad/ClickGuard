package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/generator"
)

func main() {
	mode := flag.String("mode", "export", "Execution mode: 'stream' (HTTP live ingest) or 'export' (JSONL dataset)")
	url := flag.String("url", "http://localhost:8080/v1/events", "Target HTTP URL for stream mode")
	rps := flag.Int("rps", 200, "Requests per second for stream mode")
	count := flag.Int("count", 10000, "Total pairs to generate in export mode")
	exportPath := flag.String("export", "ml/data/train_events.jsonl", "Destination JSONL file for export mode")
	fraudRate := flag.Float64("fraud-rate", 0.18, "Proportion of clicks that are fraudulent (0.0 - 1.0)")
	bursty := flag.Bool("bursty", false, "Simulate bursty traffic surges")
	seed := flag.Int64("seed", 42, "RNG seed for deterministic dataset generation")
	flag.Parse()

	cfg := generator.TrafficConfig{
		Campaigns:  []string{"camp-finance-us", "camp-gaming-eu", "camp-ecommerce-global", "camp-travel-sea"},
		Placements: []string{"banner_top", "interstitial_native", "rewarded_video", "sidebar_300x250"},
		FraudRate:  *fraudRate,
		Bursty:     *bursty,
		Seed:       *seed,
	}

	gen := generator.NewSyntheticGenerator(cfg)

	switch *mode {
	case "export":
		runExport(gen, *count, *exportPath)
	case "stream":
		runStream(gen, *url, *rps)
	default:
		log.Fatalf("Unknown mode: %s (must be 'export' or 'stream')", *mode)
	}
}

func runExport(gen *generator.SyntheticGenerator, count int, path string) {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		log.Fatalf("Failed to create export directory: %v", err)
	}

	f, err := os.Create(path)
	if err != nil {
		log.Fatalf("Failed to create export file: %v", err)
	}
	defer f.Close()

	encoder := json.NewEncoder(f)
	impressionsCount := 0
	clicksCount := 0
	fraudClicksCount := 0

	fraudTypeStats := make(map[string]int)

	log.Printf("Generating %d synthetic ad event pairs into %s...", count, path)

	for i := 0; i < count; i++ {
		pair := gen.GenerateNextPair()

		if err := encoder.Encode(pair.Impression); err != nil {
			log.Fatalf("Failed to write impression: %v", err)
		}
		impressionsCount++

		if pair.Click != nil {
			if err := encoder.Encode(pair.Click); err != nil {
				log.Fatalf("Failed to write click: %v", err)
			}
			clicksCount++
			if pair.Click.IsFraudGroundTruth {
				fraudClicksCount++
				fraudTypeStats[pair.Click.FraudTypeGroundTruth]++
			} else {
				fraudTypeStats["valid"]++
			}
		}
	}

	log.Printf("Export Complete!")
	log.Printf("Total Impressions: %d", impressionsCount)
	log.Printf("Total Clicks: %d (Fraud Clicks: %d, Fraud Rate: %.2f%%)",
		clicksCount, fraudClicksCount, (float64(fraudClicksCount)/float64(clicksCount))*100.0)
	log.Printf("Breakdown by Fraud Pattern:")
	for k, v := range fraudTypeStats {
		log.Printf("  - %-20s: %d (%.1f%%)", k, v, (float64(v)/float64(clicksCount))*100.0)
	}
}

func runStream(gen *generator.SyntheticGenerator, targetURL string, rps int) {
	client := &http.Client{Timeout: 5 * time.Second}
	ticker := time.NewTicker(time.Second / time.Duration(rps))
	defer ticker.Stop()

	log.Printf("Streaming synthetic traffic to %s at ~%d req/s...", targetURL, rps)
	sent := 0

	for range ticker.C {
		pair := gen.GenerateNextPair()

		// Send impression
		sendEvent(client, targetURL, pair.Impression)
		sent++

		// If click occurred, send click
		if pair.Click != nil {
			sendEvent(client, targetURL, *pair.Click)
			sent++
		}

		if sent%1000 == 0 {
			log.Printf("Sent %d events so far...", sent)
		}
	}
}

func sendEvent(client *http.Client, url string, event domain.Event) {
	data, err := json.Marshal(event)
	if err != nil {
		log.Printf("Marshal error: %v", err)
		return
	}

	resp, err := client.Post(url, "application/json", bytes.NewBuffer(data))
	if err != nil {
		log.Printf("HTTP error sending event %s: %v", event.EventID, err)
		return
	}
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		log.Printf("HTTP response %d for event %s", resp.StatusCode, event.EventID)
	}
}
