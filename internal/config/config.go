package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration for mcp-go.
type Config struct {
	Port          string
	TransportMode string
	Environment   string
	AdminSecret   string

	ReconDBDSN        string
	SysDBDSN          string
	ReconMaxOpenConns int
	SysMaxOpenConns   int
	DBMaxIdleConns    int
	DBConnMaxLifetime time.Duration

	ForwardURL         string
	FlipAPIBase        string
	FlipPageSize       int
	LookbackDays       int
	SettlementLateDays int
	MaxPagesPerRun     int

	EnableCron           bool
	CronDailySpec        string
	DisableNotifications bool

	FlipAPIKey      string
	ForwardSecret   string
	EasyWAEmail     string
	EasyWASecretKey string
	EasyWAGroupID   string
}

// Load reads configuration from environment variables with safe defaults and bounds.
func Load() (Config, error) {
	cfg := Config{
		Port:                 getEnvOrDefault("PORT", "8080"),
		TransportMode:        strings.ToLower(getEnvOrDefault("TRANSPORT_MODE", "http")),
		Environment:          getEnvOrDefault("ENVIRONMENT", "production"),
		AdminSecret:          strings.TrimSpace(os.Getenv("ADMIN_SECRET")),
		ReconDBDSN:           strings.TrimSpace(os.Getenv("RECON_DB_DSN")),
		SysDBDSN:             strings.TrimSpace(os.Getenv("SYS_DB_DSN")),
		ReconMaxOpenConns:    parseBoundedInt("RECON_DB_MAX_OPEN_CONNS", parseBoundedInt("DB_MAX_OPEN_CONNS", 15, 1, 200), 1, 200),
		SysMaxOpenConns:      parseBoundedInt("SYS_DB_MAX_OPEN_CONNS", parseBoundedInt("DB_MAX_OPEN_CONNS", 10, 1, 200), 1, 200),
		DBMaxIdleConns:       parseBoundedInt("DB_MAX_IDLE_CONNS", 5, 0, 100),
		DBConnMaxLifetime:    parseDuration("DB_CONN_MAX_LIFETIME", 5*time.Minute),
		ForwardURL:           getEnvOrDefault("FORWARD_URL", "https://flip.ezmeterai.id/forward"),
		FlipAPIBase:          getEnvOrDefault("FLIP_API_BASE", "https://bigflip.id/api/v3"),
		FlipPageSize:         parseBoundedInt("FLIP_PAGE_SIZE", 200, 1, 500),
		LookbackDays:         parseBoundedInt("LOOKBACK_DAYS", 2, 1, 30),
		SettlementLateDays:   parseBoundedInt("SETTLEMENT_LATE_DAYS", 3, 1, 90),
		MaxPagesPerRun:       parseBoundedInt("MAX_PAGES_PER_RUN", 0, 0, 10000),
		EnableCron:           parseBool("ENABLE_CRON", true),
		CronDailySpec:        getEnvOrDefault("CRON_DAILY_SPEC", "0 1 * * *"),
		DisableNotifications: parseBool("DISABLE_NOTIFICATIONS", false),
		FlipAPIKey:           strings.TrimSpace(os.Getenv("FLIP_API_KEY")),
		ForwardSecret:        strings.TrimSpace(os.Getenv("FORWARD_SECRET")),
		EasyWAEmail:          strings.TrimSpace(os.Getenv("EASYWA_EMAIL")),
		EasyWASecretKey:      strings.TrimSpace(os.Getenv("EASYWA_SECRET_KEY")),
		EasyWAGroupID:        strings.TrimSpace(os.Getenv("EASYWA_GROUP_ID")),
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks required runtime configuration values.
// AdminSecret is intentionally not required here so HTTP auth middleware can fail closed with 503.
func (c Config) Validate() error {
	var errs []error
	if c.ReconDBDSN == "" {
		errs = append(errs, errors.New("RECON_DB_DSN is required"))
	}
	if c.SysDBDSN == "" {
		errs = append(errs, errors.New("SYS_DB_DSN is required"))
	}
	if c.ForwardURL == "" {
		errs = append(errs, errors.New("FORWARD_URL is required"))
	}
	if c.TransportMode != "http" && c.TransportMode != "stdio" {
		errs = append(errs, fmt.Errorf("TRANSPORT_MODE must be 'http' or 'stdio', got %q", c.TransportMode))
	}
	if c.DBMaxIdleConns > c.ReconMaxOpenConns {
		errs = append(errs, errors.New("DB_MAX_IDLE_CONNS cannot exceed RECON_DB_MAX_OPEN_CONNS"))
	}
	return errors.Join(errs...)
}

func getEnvOrDefault(key, def string) string {
	if val := strings.TrimSpace(os.Getenv(key)); val != "" {
		return val
	}
	return def
}

func parseBoundedInt(key string, fallback, minVal, maxVal int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	if v < minVal {
		return minVal
	}
	if v > maxVal {
		return maxVal
	}
	return v
}

func parseBool(key string, fallback bool) bool {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch raw {
	case "true", "1", "yes":
		return true
	case "false", "0", "no":
		return false
	default:
		return fallback
	}
}

func parseDuration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}
