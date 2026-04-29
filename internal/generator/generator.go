package generator

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	mathrand "math/rand"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
)

// TrafficConfig defines parameters for synthetic traffic generation.
type TrafficConfig struct {
	Campaigns        []string
	Placements       []string
	FraudRate        float64 // 0.0 to 1.0 (e.g. 0.15 for 15% fraud)
	Bursty           bool
	Seed             int64
}

// DefaultConfig returns realistic ad-tech simulation parameters.
func DefaultConfig() TrafficConfig {
	return TrafficConfig{
		Campaigns: []string{"camp-finance-us", "camp-gaming-eu", "camp-ecommerce-global", "camp-travel-sea"},
		Placements: []string{"banner_top", "interstitial_native", "rewarded_video", "sidebar_300x250"},
		FraudRate:  0.15,
		Bursty:     false,
		Seed:       42,
	}
}

// SyntheticGenerator produces realistic ad-tech telemetry.
type SyntheticGenerator struct {
	cfg  TrafficConfig
	rng  *mathrand.Rand
	now  time.Time

	residentialIPs []string
	datacenterIPs  []string
	userAgents     []string
	botUserAgents  []string
	devices        []string
}

// NewSyntheticGenerator creates an initialized generator.
func NewSyntheticGenerator(cfg TrafficConfig) *SyntheticGenerator {
	if cfg.Seed == 0 {
		cfg.Seed = time.Now().UnixNano()
	}
	r := mathrand.New(mathrand.NewSource(cfg.Seed))

	gen := &SyntheticGenerator{
		cfg: cfg,
		rng: r,
		now: time.Now().UTC().Add(-2 * time.Hour), // Start in recent past
		residentialIPs: []string{
			"73.189.201.44", "24.12.89.102", "98.210.45.67", "67.180.12.3",
			"82.165.197.1", "178.62.19.45", "92.204.61.12", "151.80.32.90",
			"109.175.201.33", "84.115.22.8", "68.4.112.55", "71.198.88.9",
			"194.126.177.5", "185.220.101.5", "213.127.81.99", "143.176.44.12",
		},
		datacenterIPs: []string{
			"3.80.11.23",    // AWS us-east-1
			"35.192.40.11",  // GCP us-central1
			"159.65.120.4",  // DigitalOcean
			"168.119.50.21", // Hetzner Germany
			"51.68.10.150",  // OVH France
		},
		userAgents: []string{
			"Mozilla/5.0 (iPhone; CPU iPhone OS 17_4_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1",
			"Mozilla/5.0 (Linux; Android 14; SM-S918B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.6312.80 Mobile Safari/537.36",
			"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
			"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
		},
		botUserAgents: []string{
			"HeadlessChrome/124.0.6367.60",
			"Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
			"python-requests/2.31.0",
			"Puppeteer/22.6.4 (Node.js 20.12.0)",
			"curl/8.4.0",
			"Scrapy/2.11.1 (+https://scrapy.org)",
		},
		devices: make([]string, 0, 500),
	}

	for i := 0; i < 500; i++ {
		gen.devices = append(gen.devices, fmt.Sprintf("dev_%s", randomHex(6)))
	}

	return gen
}

func randomHex(bytes int) string {
	b := make([]byte, bytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Pair represents an impression and its corresponding click (if a click occurred).
type GeneratedPair struct {
	Impression domain.Event
	Click      *domain.Event
}

// GenerateNextPair generates the next synthetic impression and optional click.
func (g *SyntheticGenerator) GenerateNextPair() GeneratedPair {
	// Advance simulated clock with realistic inter-arrival jitter
	jitterMs := g.rng.Intn(40) + 10
	if g.cfg.Bursty && g.rng.Float64() < 0.2 {
		jitterMs = g.rng.Intn(5) + 1 // Burst
	}
	g.now = g.now.Add(time.Duration(jitterMs) * time.Millisecond)

	campaignID := g.cfg.Campaigns[g.rng.Intn(len(g.cfg.Campaigns))]
	placementID := g.cfg.Placements[g.rng.Intn(len(g.cfg.Placements))]
	deviceID := g.devices[g.rng.Intn(len(g.devices))]
	ip := g.residentialIPs[g.rng.Intn(len(g.residentialIPs))]
	ua := g.userAgents[g.rng.Intn(len(g.userAgents))]

	impID := fmt.Sprintf("imp_%s", randomHex(8))
	impression := domain.Event{
		EventID:     impID,
		EventType:   domain.EventTypeImpression,
		CampaignID:  campaignID,
		PlacementID: placementID,
		PublisherID: "pub_network_alpha",
		DeviceID:    deviceID,
		IP:          ip,
		UserAgent:   ua,
		Timestamp:   g.now,
	}

	// Determine if this impression leads to a click
	// In digital advertising, typical CTR is ~2-5%. During burst or high activity, CTR can be slightly higher.
	baseCTR := 0.04
	if g.cfg.Bursty {
		baseCTR = 0.08
	}

	// Check if a click was triggered
	clickTriggered := g.rng.Float64() < baseCTR
	if !clickTriggered {
		return GeneratedPair{Impression: impression, Click: nil}
	}

	// Now that a click exists, determine if it is fraudulent or legitimate
	isFraudClick := g.rng.Float64() < g.cfg.FraudRate

	clickID := fmt.Sprintf("clk_%s", randomHex(8))
	var clickEvent domain.Event

	if !isFraudClick {
		// Normal human click
		// Human response delay: log-normal distribution between 1.2s and 20s
		delaySec := math.Exp(g.rng.NormFloat64()*0.45 + 1.6) // Median ~5.0 seconds
		if delaySec < 1.2 {
			delaySec = 1.2
		} else if delaySec > 35.0 {
			delaySec = 35.0
		}
		clickTime := g.now.Add(time.Duration(delaySec * 1000) * time.Millisecond)

		clickEvent = domain.Event{
			EventID:              clickID,
			EventType:            domain.EventTypeClick,
			CampaignID:           campaignID,
			PlacementID:          placementID,
			PublisherID:          "pub_network_alpha",
			DeviceID:             deviceID,
			IP:                   ip,
			UserAgent:            ua,
			ImpressionID:         impID,
			ClickCost:            0.45 + g.rng.Float64()*1.2,
			Timestamp:            clickTime,
			Biometrics: &domain.Biometrics{
				TouchPressure:       0.35 + g.rng.Float64()*0.40,
				TouchMajorRadius:    14.0 + g.rng.Float64()*10.0,
				SwipeDurationMs:     80 + int64(g.rng.Intn(120)),
				TrajectoryPoints:    10 + g.rng.Intn(15),
				TrajectoryCurvature: 0.10 + g.rng.Float64()*0.20,
				GyroVariance:        0.015 + g.rng.Float64()*0.025,
				IsEmulator:          false,
			},
			IsFraudGroundTruth:   false,
			FraudTypeGroundTruth: "valid",
		}
	} else {
		// Fraudulent click: choose one of 7 distinct fraud patterns
		patternRoll := g.rng.Intn(7)
		switch patternRoll {
		case 0:
			// Click Injection / Fast Click (sub-50ms)
			fastDelayMs := g.rng.Intn(45) + 10 // 10ms - 55ms
			clickEvent = domain.Event{
				EventID:              clickID,
				EventType:            domain.EventTypeClick,
				CampaignID:           campaignID,
				PlacementID:          placementID,
				DeviceID:             deviceID,
				IP:                   ip,
				UserAgent:            ua,
				ImpressionID:         impID,
				ClickCost:            0.95,
				Timestamp:            g.now.Add(time.Duration(fastDelayMs) * time.Millisecond),
				Biometrics: &domain.Biometrics{
					TouchPressure:       0.80,
					TouchMajorRadius:    10.0,
					SwipeDurationMs:     20,
					TrajectoryPoints:    2,
					TrajectoryCurvature: 0.001,
					GyroVariance:        0.002,
					IsEmulator:          false,
				},
				IsFraudGroundTruth:   true,
				FraudTypeGroundTruth: "click_injection",
			}

		case 1:
			// Orphan Click (missing or fake impression)
			clickEvent = domain.Event{
				EventID:              clickID,
				EventType:            domain.EventTypeClick,
				CampaignID:           campaignID,
				PlacementID:          placementID,
				DeviceID:             deviceID,
				IP:                   ip,
				UserAgent:            ua,
				ImpressionID:         fmt.Sprintf("imp_fake_%s", randomHex(6)), // Not in cache
				ClickCost:            0.75,
				Timestamp:            g.now.Add(2 * time.Second),
				Biometrics: &domain.Biometrics{
					TouchPressure:       0.45,
					TouchMajorRadius:    15.0,
					SwipeDurationMs:     90,
					TrajectoryPoints:    8,
					TrajectoryCurvature: 0.12,
					GyroVariance:        0.018,
					IsEmulator:          false,
				},
				IsFraudGroundTruth:   true,
				FraudTypeGroundTruth: "orphan_click",
			}

		case 2:
			// Device / IP Click Spamming Velocity
			// Rapid clicks on the same campaign within seconds
			fixedDevice := "dev_fraud_bot_01"
			fixedIP := "198.51.100.88"
			clickEvent = domain.Event{
				EventID:              clickID,
				EventType:            domain.EventTypeClick,
				CampaignID:           campaignID,
				PlacementID:          placementID,
				DeviceID:             fixedDevice,
				IP:                   fixedIP,
				UserAgent:            ua,
				ImpressionID:         impID,
				ClickCost:            1.20,
				Timestamp:            g.now.Add(150 * time.Millisecond),
				Biometrics: &domain.Biometrics{
					TouchPressure:       0.90,
					TouchMajorRadius:    8.0,
					SwipeDurationMs:     30,
					TrajectoryPoints:    3,
					TrajectoryCurvature: 0.005,
					GyroVariance:        0.001,
					IsEmulator:          false,
				},
				IsFraudGroundTruth:   true,
				FraudTypeGroundTruth: "device_velocity",
			}

		case 3:
			// Datacenter IP Proxy Click
			dcIP := g.datacenterIPs[g.rng.Intn(len(g.datacenterIPs))]
			clickEvent = domain.Event{
				EventID:              clickID,
				EventType:            domain.EventTypeClick,
				CampaignID:           campaignID,
				PlacementID:          placementID,
				DeviceID:             deviceID,
				IP:                   dcIP,
				UserAgent:            ua,
				ImpressionID:         impID,
				ClickCost:            0.60,
				Timestamp:            g.now.Add(2500 * time.Millisecond),
				Biometrics: &domain.Biometrics{
					TouchPressure:       0.50,
					TouchMajorRadius:    12.0,
					SwipeDurationMs:     70,
					TrajectoryPoints:    6,
					TrajectoryCurvature: 0.04,
					GyroVariance:        0.004,
					IsEmulator:          false,
				},
				IsFraudGroundTruth:   true,
				FraudTypeGroundTruth: "datacenter_ip",
			}

		case 4:
			// Bot Crawler User Agent
			botUA := g.botUserAgents[g.rng.Intn(len(g.botUserAgents))]
			clickEvent = domain.Event{
				EventID:              clickID,
				EventType:            domain.EventTypeClick,
				CampaignID:           campaignID,
				PlacementID:          placementID,
				DeviceID:             deviceID,
				IP:                   ip,
				UserAgent:            botUA,
				ImpressionID:         impID,
				ClickCost:            0.50,
				Timestamp:            g.now.Add(1800 * time.Millisecond),
				Biometrics: &domain.Biometrics{
					TouchPressure:       1.0,
					TouchMajorRadius:    0.0,
					SwipeDurationMs:     0,
					TrajectoryPoints:    1,
					TrajectoryCurvature: 0.0,
					GyroVariance:        0.0,
					IsEmulator:          false,
				},
				IsFraudGroundTruth:   true,
				FraudTypeGroundTruth: "bot_user_agent",
			}

		case 5:
			// Android Emulator Farm (QEMU / Genymotion / Nox with zero gyro sensor)
			clickEvent = domain.Event{
				EventID:              clickID,
				EventType:            domain.EventTypeClick,
				CampaignID:           campaignID,
				PlacementID:          placementID,
				DeviceID:             fmt.Sprintf("emu_bot_%s", randomHex(4)),
				IP:                   ip,
				UserAgent:            "Mozilla/5.0 (Linux; U; Android 12; generic_x86_64 Build/MASTER) AppleWebKit/537.36 Mobile Safari/537.36",
				ImpressionID:         impID,
				ClickCost:            0.85,
				Timestamp:            g.now.Add(1200 * time.Millisecond),
				Biometrics: &domain.Biometrics{
					TouchPressure:       0.50,
					TouchMajorRadius:    15.0,
					SwipeDurationMs:     110,
					TrajectoryPoints:    12,
					TrajectoryCurvature: 0.02,
					GyroVariance:        0.0, // Zero gyroscope tremor on emulators
					IsEmulator:          true,
				},
				IsFraudGroundTruth:   true,
				FraudTypeGroundTruth: "emulator",
			}

		default:
			// Automated Bot Swarm: Linear trajectory swipe via scripted adb shell
			clickEvent = domain.Event{
				EventID:              clickID,
				EventType:            domain.EventTypeClick,
				CampaignID:           campaignID,
				PlacementID:          placementID,
				DeviceID:             deviceID,
				IP:                   ip,
				UserAgent:            ua,
				ImpressionID:         impID,
				ClickCost:            1.10,
				Timestamp:            g.now.Add(800 * time.Millisecond),
				Biometrics: &domain.Biometrics{
					TouchPressure:       1.0,    // Constant binary touch pressure
					TouchMajorRadius:    5.0,    // Pinpoint touch area
					SwipeDurationMs:     150,
					TrajectoryPoints:    15,
					TrajectoryCurvature: 0.0001, // Perfectly straight mathematical trajectory
					GyroVariance:        0.0001, // Stationary desktop host
					IsEmulator:          false,
				},
				IsFraudGroundTruth:   true,
				FraudTypeGroundTruth: "biometric_bot",
			}
		}
	}

	return GeneratedPair{Impression: impression, Click: &clickEvent}
}
