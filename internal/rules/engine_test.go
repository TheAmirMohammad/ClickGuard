package rules_test

import (
	"testing"
	"time"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/rules"
)

func TestRuleEngine(t *testing.T) {
	cfg := rules.DefaultRuleConfig()
	engine := rules.NewEngine(cfg)

	baseClick := domain.Event{
		EventID:      "clk_1",
		EventType:    domain.EventTypeClick,
		CampaignID:   "camp_1",
		PlacementID:  "plc_1",
		DeviceID:     "dev_normal",
		IP:           "73.189.201.44", // Residential IP
		UserAgent:    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4_1 like Mac OS X)",
		ImpressionID: "imp_1",
		Timestamp:    time.Now(),
	}

	// 1. Valid click
	ctxValid := rules.Context{
		ClickToImpressionMs: 4500, // 4.5 seconds
		HasImpression:       true,
		DeviceVelocity10s:   1,
		DeviceVelocity60s:   1,
		IPVelocity10s:       1,
	}
	res := engine.Evaluate(baseClick, ctxValid)
	if res.IsFraud {
		t.Errorf("expected clean click, got fraud: %v", res.FraudReason)
	}

	// 2. Click injection (40ms)
	ctxInjection := ctxValid
	ctxInjection.ClickToImpressionMs = 40
	res = engine.Evaluate(baseClick, ctxInjection)
	if !res.IsFraud || res.FraudReason != domain.ReasonClickInjection {
		t.Errorf("expected click_injection, got %v", res.FraudReason)
	}

	// 3. Orphan click (no impression in cache)
	ctxOrphan := ctxValid
	ctxOrphan.HasImpression = false
	res = engine.Evaluate(baseClick, ctxOrphan)
	if !res.IsFraud || res.FraudReason != domain.ReasonOrphanClick {
		t.Errorf("expected orphan_click, got %v", res.FraudReason)
	}

	// 4. Device velocity flood
	ctxDeviceVel := ctxValid
	ctxDeviceVel.DeviceVelocity10s = 8
	res = engine.Evaluate(baseClick, ctxDeviceVel)
	if !res.IsFraud || res.FraudReason != domain.ReasonDeviceVelocity {
		t.Errorf("expected device_velocity, got %v", res.FraudReason)
	}

	// 5. IP velocity flood
	ctxIPVel := ctxValid
	ctxIPVel.IPVelocity10s = 22
	res = engine.Evaluate(baseClick, ctxIPVel)
	if !res.IsFraud || res.FraudReason != domain.ReasonIPVelocity {
		t.Errorf("expected ip_velocity, got %v", res.FraudReason)
	}

	// 6. Known bot user-agent
	botClick := baseClick
	botClick.UserAgent = "HeadlessChrome/124.0.6367.60"
	res = engine.Evaluate(botClick, ctxValid)
	if !res.IsFraud || res.FraudReason != domain.ReasonBotUserAgent {
		t.Errorf("expected bot_user_agent, got %v", res.FraudReason)
	}

	// 7. Datacenter IP (AWS IP: 3.80.11.23)
	dcClick := baseClick
	dcClick.IP = "3.80.11.23"
	res = engine.Evaluate(dcClick, ctxValid)
	if !res.IsFraud || res.FraudReason != domain.ReasonDatacenterIP {
		t.Errorf("expected datacenter_ip, got %v", res.FraudReason)
	}

	// 8. Hardware emulator detection (zero gyroscope variance)
	emuClick := baseClick
	emuClick.Biometrics = &domain.Biometrics{
		TouchPressure:       0.5,
		TouchMajorRadius:    14.0,
		SwipeDurationMs:     100,
		TrajectoryPoints:    10,
		TrajectoryCurvature: 0.15,
		GyroVariance:        0.0, // Zero gyro sensor
		IsEmulator:          true,
	}
	res = engine.Evaluate(emuClick, ctxValid)
	if !res.IsFraud || res.FraudReason != domain.ReasonEmulator {
		t.Errorf("expected emulator, got %v", res.FraudReason)
	}

	// 9. Scripted linear bot swipe
	botSwipeClick := baseClick
	botSwipeClick.Biometrics = &domain.Biometrics{
		TouchPressure:       1.0,
		TouchMajorRadius:    5.0,
		SwipeDurationMs:     150,
		TrajectoryPoints:    12,
		TrajectoryCurvature: 0.0001, // Perfectly straight mathematical trajectory
		GyroVariance:        0.0001,
		IsEmulator:          false,
	}
	res = engine.Evaluate(botSwipeClick, ctxValid)
	if !res.IsFraud || res.FraudReason != domain.ReasonBiometricBot {
		t.Errorf("expected biometric_bot, got %v", res.FraudReason)
	}
}
