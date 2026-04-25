package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/generator"
	"github.com/clickguard/clickguard/internal/ingest"
	"github.com/go-chi/chi/v5"
)

func main() {
	targetURL := flag.String("url", "", "Target URL (if empty, starts an optimized in-process test server)")
	concurrency := flag.Int("concurrency", 50, "Number of concurrent worker goroutines")
	totalRequests := flag.Int("requests", 50000, "Total number of event requests to send")
	batchSize := flag.Int("batch", 1, "Events per HTTP request (1 for single, >1 for batch)")
	flag.Parse()

	var client *http.Client
	var endpoint string

	if *targetURL != "" {
		endpoint = *targetURL
		client = &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:        500,
				MaxIdleConnsPerHost: 200,
				IdleConnTimeout:     90 * time.Second,
			},
			Timeout: 10 * time.Second,
		}
	} else {
		// Launch in-process test server with high-performance memory deduplication
		dedupe := ingest.NewMemoryDeduplicator(1 * time.Hour)
		handler := ingest.NewIngestHandler(nil, "bench_stream", dedupe, nil, nil, nil)
		r := chi.NewRouter()
		handler.RegisterRoutes(r)

		ts := httptest.NewServer(r)
		defer ts.Close()
		endpoint = ts.URL + "/v1/events"
		client = ts.Client()
		client.Transport.(*http.Transport).MaxIdleConns = 500
		client.Transport.(*http.Transport).MaxIdleConnsPerHost = 200
	}

	fmt.Println("================================================================================")
	fmt.Println("CLICKGUARD HIGH-THROUGHPUT INGESTION LOAD TEST")
	fmt.Println("================================================================================")
	fmt.Printf("Hardware Specs   : %s (%s, %d CPUs)\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	fmt.Printf("Target Endpoint  : %s\n", endpoint)
	fmt.Printf("Concurrency      : %d workers\n", *concurrency)
	fmt.Printf("Total Requests   : %d\n", *totalRequests)
	fmt.Printf("Batch Size       : %d event(s) / request\n", *batchSize)
	fmt.Println("--------------------------------------------------------------------------------")

	// Pre-generate sample event payloads to eliminate JSON serialization overhead from measurement
	gen := generator.NewSyntheticGenerator(generator.DefaultConfig())
	numTemplates := 1000
	payloads := make([][]byte, numTemplates)
	for i := 0; i < numTemplates; i++ {
		pair := gen.GenerateNextPair()
		var body []byte
		if *batchSize <= 1 {
			body, _ = json.Marshal(pair.Impression)
		} else {
			batch := make([]domain.Event, *batchSize)
			for b := 0; b < *batchSize; b++ {
				p := gen.GenerateNextPair()
				batch[b] = p.Impression
			}
			body, _ = json.Marshal(map[string]interface{}{"events": batch})
		}
		payloads[i] = body
	}

	var completed atomic.Int64
	var accepted atomic.Int64
	var failed atomic.Int64

	latencies := make([][]float64, *concurrency)
	for i := range latencies {
		latencies[i] = make([]float64, 0, *totalRequests / *concurrency + 100)
	}

	reqsPerWorker := *totalRequests / *concurrency
	var wg sync.WaitGroup

	startTime := time.Now()

	for workerID := 0; workerID < *concurrency; workerID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			workerLatencies := make([]float64, 0, reqsPerWorker)

			for j := 0; j < reqsPerWorker; j++ {
				payload := payloads[(id*reqsPerWorker+j)%numTemplates]

				t0 := time.Now()
				req, err := http.NewRequestWithContext(context.Background(), "POST", endpoint, bytes.NewReader(payload))
				if err != nil {
					failed.Add(1)
					continue
				}
				req.Header.Set("Content-Type", "application/json")

				resp, err := client.Do(req)
				durMs := float64(time.Since(t0).Microseconds()) / 1000.0 // milliseconds

				if err != nil {
					failed.Add(1)
					continue
				}

				if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusAccepted {
					accepted.Add(1)
				} else {
					failed.Add(1)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()

				workerLatencies = append(workerLatencies, durMs)
				completed.Add(1)
			}
			latencies[id] = workerLatencies
		}(workerID)
	}

	wg.Wait()
	totalDuration := time.Since(startTime)

	// Aggregate and sort latencies
	allLatencies := make([]float64, 0, *totalRequests)
	for _, wl := range latencies {
		allLatencies = append(allLatencies, wl...)
	}
	sort.Float64s(allLatencies)

	count := len(allLatencies)
	p50 := allLatencies[int(float64(count)*0.50)]
	p90 := allLatencies[int(float64(count)*0.90)]
	p95 := allLatencies[int(float64(count)*0.95)]
	p99 := allLatencies[int(float64(count)*0.99)]
	minLat := allLatencies[0]
	maxLat := allLatencies[count-1]

	eventsPerSec := float64(completed.Load() * int64(*batchSize)) / totalDuration.Seconds()
	reqsPerSec := float64(completed.Load()) / totalDuration.Seconds()

	fmt.Println("BENCHMARK RESULTS")
	fmt.Println("--------------------------------------------------------------------------------")
	fmt.Printf("Total Elapsed Time : %.3f s\n", totalDuration.Seconds())
	fmt.Printf("Successful Requests: %d / %d (%.2f%%)\n", accepted.Load(), *totalRequests, float64(accepted.Load())/float64(*totalRequests)*100.0)
	fmt.Printf("Failed Requests    : %d\n", failed.Load())
	fmt.Printf("Throughput (Req/s) : %.1f req/s\n", reqsPerSec)
	fmt.Printf("Throughput (Evt/s) : %.1f events/s\n", eventsPerSec)
	fmt.Println("--------------------------------------------------------------------------------")
	fmt.Println("LATENCY PERCENTILES (ms):")
	fmt.Printf("  Min    : %8.3f ms\n", minLat)
	fmt.Printf("  p50    : %8.3f ms\n", p50)
	fmt.Printf("  p90    : %8.3f ms\n", p90)
	fmt.Printf("  p95    : %8.3f ms\n", p95)
	fmt.Printf("  p99    : %8.3f ms\n", p99)
	fmt.Printf("  Max    : %8.3f ms\n", maxLat)
	fmt.Println("================================================================================")
}
