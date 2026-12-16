package mysql

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

// PoolConfig configures a single MySQL *sqlx.DB connection pool.
type PoolConfig struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	PingTimeout     time.Duration
}

// DualPools holds the Read/Write recon database pool and Read-Only system database pool.
type DualPools struct {
	Recon *sqlx.DB
	Sys   *sqlx.DB
}

// NormalizeDSN parses a MySQL DSN and enforces parseTime=false, utf8mb4 charset,
// and WIB +07:00 session time_zone so DATETIME/TIMESTAMP strings are read literally without shifting.
func NormalizeDSN(rawDSN string) (string, error) {
	cfg, err := mysql.ParseDSN(rawDSN)
	if err != nil {
		return "", fmt.Errorf("parse mysql dsn: %w", err)
	}
	cfg.ParseTime = false
	if cfg.Params == nil {
		cfg.Params = make(map[string]string)
	}
	if _, exists := cfg.Params["time_zone"]; !exists {
		cfg.Params["time_zone"] = "'+07:00'"
	}
	if cfg.Collation == "" {
		cfg.Collation = "utf8mb4_unicode_ci"
	}
	return cfg.FormatDSN(), nil
}

// OpenPool opens a *sqlx.DB pool, sets pool limits, and verifies connectivity via PingContext.
func OpenPool(ctx context.Context, cfg PoolConfig) (*sqlx.DB, error) {
	normalized, err := NormalizeDSN(cfg.DSN)
	if err != nil {
		return nil, err
	}
	db, err := sqlx.Open("mysql", normalized)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	if cfg.MaxOpenConns > 0 {
		db.SetMaxOpenConns(cfg.MaxOpenConns)
	}
	if cfg.MaxIdleConns >= 0 {
		db.SetMaxIdleConns(cfg.MaxIdleConns)
	}
	if cfg.ConnMaxLifetime > 0 {
		db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	}

	pingTimeout := cfg.PingTimeout
	if pingTimeout <= 0 {
		pingTimeout = 10 * time.Second
	}
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return db, nil
}

// OpenDualPools opens and pings both Recon (R/W) and Sys (R/O) MySQL pools.
func OpenDualPools(ctx context.Context, cfg config.Config) (*DualPools, error) {
	reconDB, err := OpenPool(ctx, PoolConfig{
		DSN:             cfg.ReconDBDSN,
		MaxOpenConns:    cfg.ReconMaxOpenConns,
		MaxIdleConns:    cfg.DBMaxIdleConns,
		ConnMaxLifetime: cfg.DBConnMaxLifetime,
		PingTimeout:     10 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("open recon pool: %w", err)
	}

	sysDB, err := OpenPool(ctx, PoolConfig{
		DSN:             cfg.SysDBDSN,
		MaxOpenConns:    cfg.SysMaxOpenConns,
		MaxIdleConns:    cfg.DBMaxIdleConns,
		ConnMaxLifetime: cfg.DBConnMaxLifetime,
		PingTimeout:     10 * time.Second,
	})
	if err != nil {
		_ = reconDB.Close()
		return nil, fmt.Errorf("open sys pool: %w", err)
	}

	return &DualPools{Recon: reconDB, Sys: sysDB}, nil
}

// Ping verifies both pools are reachable.
func (p *DualPools) Ping(ctx context.Context) error {
	if p == nil {
		return errors.New("pools not initialized")
	}
	var errs []error
	if p.Recon != nil {
		if err := p.Recon.PingContext(ctx); err != nil {
			errs = append(errs, fmt.Errorf("recon db: %w", err))
		}
	}
	if p.Sys != nil {
		if err := p.Sys.PingContext(ctx); err != nil {
			errs = append(errs, fmt.Errorf("sys db: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Close closes both MySQL connection pools.
func (p *DualPools) Close() error {
	if p == nil {
		return nil
	}
	var errs []error
	if p.Recon != nil {
		if err := p.Recon.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if p.Sys != nil {
		if err := p.Sys.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
