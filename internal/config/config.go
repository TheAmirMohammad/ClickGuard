package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration for ClickGuard services.
type Config struct {
	Env                        string
	LogLevel                   string
	HTTPPort                   string
	MetricsPort                string

	// Stream Buffer Tiering (redis or kafka)
	StreamDriver               string
	KafkaBrokers               []string
	KafkaTopic                 string
	KafkaConsumerGroup         string

	// Redis
	RedisAddr                  string
	RedisPassword              string
	RedisDB                    int
	RedisStreamName            string
	RedisConsumerGroup         string
	RedisConsumerName          string
	RedisMaxQueueDepth         int64
	RedisDedupeTTL             time.Duration

	// ClickHouse
	ClickHouseAddr             string
	ClickHouseDB               string
	ClickHouseUser             string
	ClickHousePassword         string
	ClickHouseBatchSize        int
	ClickHouseFlushInterval    time.Duration

	// ML Service
	MLServiceURL               string
	MLTimeout                  time.Duration
	MLAnomalyThreshold         float64
	MLCircuitBreakerThreshold  int

	// Rule Engine
	RuleMinClickToImpressionMs int64
	RuleDeviceVelocity10sLimit int64
	RuleDeviceVelocity60sLimit int64
	RuleIPVelocity10sLimit     int64
}

// Load reads configuration from environment variables with safe defaults.
func Load() *Config {
	return &Config{
		Env:                        getEnv("ENV", "development"),
		LogLevel:                   getEnv("LOG_LEVEL", "info"),
		HTTPPort:                   getEnv("HTTP_PORT", "8080"),
		MetricsPort:                getEnv("METRICS_PORT", "9090"),

		StreamDriver:               getEnv("STREAM_DRIVER", "redis"),
		KafkaBrokers:               strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ","),
		KafkaTopic:                 getEnv("KAFKA_TOPIC", "clickguard.events.stream"),
		KafkaConsumerGroup:         getEnv("KAFKA_CONSUMER_GROUP", "clickguard-consumers"),

		RedisAddr:                  getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:              getEnv("REDIS_PASSWORD", ""),
		RedisDB:                    getEnvInt("REDIS_DB", 0),
		RedisStreamName:            getEnv("REDIS_STREAM_NAME", "clickguard:events:stream"),
		RedisConsumerGroup:         getEnv("REDIS_CONSUMER_GROUP", "clickguard-consumers"),
		RedisConsumerName:          getEnv("REDIS_CONSUMER_NAME", "consumer-1"),
		RedisMaxQueueDepth:         int64(getEnvInt("REDIS_MAX_QUEUE_DEPTH", 250000)),
		RedisDedupeTTL:             time.Duration(getEnvInt("REDIS_DEDUPE_TTL_SECONDS", 86400)) * time.Second,

		ClickHouseAddr:             getEnv("CLICKHOUSE_ADDR", "localhost:9000"),
		ClickHouseDB:               getEnv("CLICKHOUSE_DB", "clickguard"),
		ClickHouseUser:             getEnv("CLICKHOUSE_USER", "default"),
		ClickHousePassword:         getEnv("CLICKHOUSE_PASSWORD", "clickguard123"),
		ClickHouseBatchSize:        getEnvInt("CLICKHOUSE_BATCH_SIZE", 5000),
		ClickHouseFlushInterval:    time.Duration(getEnvInt("CLICKHOUSE_FLUSH_INTERVAL_MS", 1000)) * time.Millisecond,

		MLServiceURL:               getEnv("ML_SERVICE_URL", "http://localhost:8000"),
		MLTimeout:                  time.Duration(getEnvInt("ML_TIMEOUT_MS", 150)) * time.Millisecond,
		MLAnomalyThreshold:         getEnvFloat("ML_ANOMALY_THRESHOLD", 0.65),
		MLCircuitBreakerThreshold:  getEnvInt("ML_CIRCUIT_BREAKER_FAILURES", 5),

		RuleMinClickToImpressionMs: int64(getEnvInt("RULE_MIN_CLICK_TO_IMPRESSION_MS", 80)),
		RuleDeviceVelocity10sLimit: int64(getEnvInt("RULE_DEVICE_VELOCITY_10S_LIMIT", 5)),
		RuleDeviceVelocity60sLimit: int64(getEnvInt("RULE_DEVICE_VELOCITY_60S_LIMIT", 20)),
		RuleIPVelocity10sLimit:     int64(getEnvInt("RULE_IP_VELOCITY_10S_LIMIT", 15)),
	}
}

func getEnv(key, defaultVal string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if val, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(val); err == nil {
			return n
		}
	}
	return defaultVal
}

func getEnvFloat(key string, defaultVal float64) float64 {
	if val, ok := os.LookupEnv(key); ok {
		if f, err := strconv.ParseFloat(val, 64); err == nil {
			return f
		}
	}
	return defaultVal
}
