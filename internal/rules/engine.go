package rules

import (
	"net"
	"regexp"
	"strings"

	"github.com/clickguard/clickguard/internal/domain"
	"github.com/clickguard/clickguard/internal/telemetry"
)

// RuleConfig holds adjustable thresholds for deterministic fraud detection.
type RuleConfig struct {
	MinClickToImpressionMs int64
	DeviceVelocity10sLimit int64
	DeviceVelocity60sLimit int64
	IPVelocity10sLimit     int64
}

// DefaultRuleConfig returns recommended ad-tech production thresholds.
func DefaultRuleConfig() RuleConfig {
	return RuleConfig{
		MinClickToImpressionMs: 80,
		DeviceVelocity10sLimit: 5,
		DeviceVelocity60sLimit: 20,
		IPVelocity10sLimit:     15,
	}
}

// EvaluationResult contains the outcome of deterministic rule evaluation.
type EvaluationResult struct {
	IsFraud       bool
	FraudReason   domain.FraudReason
	RuleTriggered string
	Score         float64 // 1.0 if hard fraud rule hit, 0.0 if clean
	MatchedRules  []string
}

// Engine evaluates incoming clicks against deterministic fraud heuristics.
type Engine struct {
	cfg             RuleConfig
	botUARegex      *regexp.Regexp
	datacenterCIDRs []*net.IPNet
}

// NewEngine initializes the rule engine with compiled patterns and CIDR blocks.
func NewEngine(cfg RuleConfig) *Engine {
	// Compile bot UA patterns
	botPattern := `(?i)(headless|puppeteer|playwright|selenium|phantomjs|curl\/|python-requests|scrapy|wget|urllib|aiohttp|httpclient|apachebench|googlebot|bingbot|yandexbot)`
	re := regexp.MustCompile(botPattern)

	// Datacenter CIDRs (AWS, GCP, DigitalOcean, Hetzner, OVH)
	cidrStrings := []string{
		"3.0.0.0/8", "18.0.0.0/8", "52.0.0.0/8", "54.0.0.0/8", // AWS
		"34.0.0.0/8", "35.0.0.0/8",                            // GCP
		"159.65.0.0/16", "167.99.0.0/16", "138.68.0.0/16", "134.209.0.0/16", "104.131.0.0/16", // DigitalOcean
		"168.119.0.0/16", "95.216.0.0/16", "136.243.0.0/16", // Hetzner
		"51.68.0.0/16", "145.239.0.0/16", "54.36.0.0/16",     // OVH
	}

	cidrs := make([]*net.IPNet, 0, len(cidrStrings))
	for _, s := range cidrStrings {
		_, ipNet, err := net.ParseCIDR(s)
		if err == nil {
			cidrs = append(cidrs, ipNet)
		}
	}

	return &Engine{
		cfg:             cfg,
		botUARegex:      re,
		datacenterCIDRs: cidrs,
	}
}

// Context carries telemetry and feature cache values needed for evaluation.
type Context struct {
	ClickToImpressionMs int64
	HasImpression       bool
	DeviceVelocity10s   int64
	DeviceVelocity60s   int64
	IPVelocity10s       int64
}

// Evaluate evaluates a click against all deterministic fraud rules.
func (e *Engine) Evaluate(click domain.Event, ctx Context) EvaluationResult {
	var matchedRules []string

	// Rule 1: Orphan Click (Click without preceding impression in window)
	if !ctx.HasImpression {
		matchedRules = append(matchedRules, "RULE_ORPHAN_CLICK")
		telemetry.RulesTriggeredTotal.WithLabelValues("orphan_click").Inc()
		return EvaluationResult{
			IsFraud:       true,
			FraudReason:   domain.ReasonOrphanClick,
			RuleTriggered: "RULE_ORPHAN_CLICK",
			Score:         1.0,
			MatchedRules:  matchedRules,
		}
	}

	// Rule 2: Click Injection (sub-human reaction time)
	if ctx.ClickToImpressionMs < e.cfg.MinClickToImpressionMs {
		matchedRules = append(matchedRules, "RULE_CLICK_INJECTION")
		telemetry.RulesTriggeredTotal.WithLabelValues("click_injection").Inc()
		return EvaluationResult{
			IsFraud:       true,
			FraudReason:   domain.ReasonClickInjection,
			RuleTriggered: "RULE_CLICK_INJECTION",
			Score:         1.0,
			MatchedRules:  matchedRules,
		}
	}

	// Rule 3: Known Bot User-Agent
	if e.isBotUserAgent(click.UserAgent) {
		matchedRules = append(matchedRules, "RULE_KNOWN_BOT_UA")
		telemetry.RulesTriggeredTotal.WithLabelValues("bot_user_agent").Inc()
		return EvaluationResult{
			IsFraud:       true,
			FraudReason:   domain.ReasonBotUserAgent,
			RuleTriggered: "RULE_KNOWN_BOT_UA",
			Score:         1.0,
			MatchedRules:  matchedRules,
		}
	}

	// Rule 4: Datacenter IP Address
	if e.isDatacenterIP(click.IP) {
		matchedRules = append(matchedRules, "RULE_DATACENTER_IP")
		telemetry.RulesTriggeredTotal.WithLabelValues("datacenter_ip").Inc()
		return EvaluationResult{
			IsFraud:       true,
			FraudReason:   domain.ReasonDatacenterIP,
			RuleTriggered: "RULE_DATACENTER_IP",
			Score:         1.0,
			MatchedRules:  matchedRules,
		}
	}

	// Rule 5: Device Click Velocity Flood
	if ctx.DeviceVelocity10s > e.cfg.DeviceVelocity10sLimit || ctx.DeviceVelocity60s > e.cfg.DeviceVelocity60sLimit {
		matchedRules = append(matchedRules, "RULE_DEVICE_CLICK_VELOCITY")
		telemetry.RulesTriggeredTotal.WithLabelValues("device_velocity").Inc()
		return EvaluationResult{
			IsFraud:       true,
			FraudReason:   domain.ReasonDeviceVelocity,
			RuleTriggered: "RULE_DEVICE_CLICK_VELOCITY",
			Score:         1.0,
			MatchedRules:  matchedRules,
		}
	}

	// Rule 6: IP Click Velocity Flood
	if ctx.IPVelocity10s > e.cfg.IPVelocity10sLimit {
		matchedRules = append(matchedRules, "RULE_IP_CLICK_VELOCITY")
		telemetry.RulesTriggeredTotal.WithLabelValues("ip_velocity").Inc()
		return EvaluationResult{
			IsFraud:       true,
			FraudReason:   domain.ReasonIPVelocity,
			RuleTriggered: "RULE_IP_CLICK_VELOCITY",
			Score:         1.0,
			MatchedRules:  matchedRules,
		}
	}

	// Rule 7: Hardware Emulator Detection (Zero Gyro Variance or Hardware Build Flag)
	if click.Biometrics != nil {
		if click.Biometrics.IsEmulator || (click.Biometrics.GyroVariance == 0.0 && click.Biometrics.TrajectoryPoints > 1) {
			matchedRules = append(matchedRules, "RULE_EMULATOR_HARDWARE")
			telemetry.RulesTriggeredTotal.WithLabelValues("emulator").Inc()
			return EvaluationResult{
				IsFraud:       true,
				FraudReason:   domain.ReasonEmulator,
				RuleTriggered: "RULE_EMULATOR_HARDWARE",
				Score:         1.0,
				MatchedRules:  matchedRules,
			}
		}

		// Rule 8: Linear Bot Swipe / Synthetic Touch Injection (Straight Lines or Scripted Binary Pressure)
		if (click.Biometrics.TrajectoryCurvature < 0.005 && click.Biometrics.TrajectoryPoints >= 3) ||
			(click.Biometrics.TouchPressure >= 1.0 && click.Biometrics.TrajectoryCurvature < 0.01) {
			matchedRules = append(matchedRules, "RULE_LINEAR_BOT_SWIPE")
			telemetry.RulesTriggeredTotal.WithLabelValues("biometric_bot").Inc()
			return EvaluationResult{
				IsFraud:       true,
				FraudReason:   domain.ReasonBiometricBot,
				RuleTriggered: "RULE_LINEAR_BOT_SWIPE",
				Score:         1.0,
				MatchedRules:  matchedRules,
			}
		}
	}

	// Clean under deterministic rules
	return EvaluationResult{
		IsFraud:       false,
		FraudReason:   domain.ReasonValid,
		RuleTriggered: "",
		Score:         0.0,
		MatchedRules:  nil,
	}
}

func (e *Engine) isBotUserAgent(ua string) bool {
	if strings.TrimSpace(ua) == "" {
		return true
	}
	return e.botUARegex.MatchString(ua)
}

func (e *Engine) isDatacenterIP(ipStr string) bool {
	parsedIP := net.ParseIP(strings.TrimSpace(ipStr))
	if parsedIP == nil {
		return false
	}
	for _, cidr := range e.datacenterCIDRs {
		if cidr.Contains(parsedIP) {
			return true
		}
	}
	return false
}
