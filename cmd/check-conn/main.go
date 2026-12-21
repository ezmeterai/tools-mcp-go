package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/ezmeterai/mcp-go/internal/integration/flip"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/ezmeterai/mcp-go/internal/platform/mysql"
	"github.com/ezmeterai/mcp-go/internal/repository/sys"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

type checkResult struct {
	name    string
	ok      bool
	elapsed time.Duration
	details string
	err     error
}

func main() {
	envPath := flag.String("env", ".env", "path to .env file")
	timeout := flag.Duration("timeout", 20*time.Second, "per-check timeout")
	flag.Parse()

	if err := loadDotEnv(*envPath); err != nil {
		fmt.Fprintf(os.Stderr, "failed to load %s: %v\n", *envPath, err)
		os.Exit(1)
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	rootCtx := context.Background()

	reconRes, reconDB := checkReconDB(rootCtx, cfg.ReconDBDSN, *timeout)
	if reconDB != nil {
		defer func() { _ = reconDB.Close() }()
	}

	sysRes, sysDB := checkSysDB(rootCtx, cfg.SysDBDSN, *timeout)
	if sysDB != nil {
		defer func() { _ = sysDB.Close() }()
	}

	flipRes := checkFlipForwarder(rootCtx, cfg, sysDB, *timeout)

	results := []checkResult{reconRes, sysRes, flipRes}
	allOK := true
	for _, r := range results {
		status := "PASS"
		if !r.ok {
			status = "FAIL"
			allOK = false
		}
		fmt.Printf("[%s] %s (%d ms)\n", status, r.name, r.elapsed.Milliseconds())
		if r.details != "" {
			fmt.Printf("  details: %s\n", r.details)
		}
		if r.err != nil {
			fmt.Printf("  error: %v\n", r.err)
		}
	}

	if !allOK {
		os.Exit(1)
	}
}

func loadDotEnv(path string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		idx := strings.IndexByte(line, '=')
		if idx <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}
		if _, exists := os.LookupEnv(key); !exists {
			if err := os.Setenv(key, val); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

func describeDSN(raw string) string {
	parsed, err := gomysql.ParseDSN(raw)
	if err != nil {
		return "<invalid-dsn>"
	}
	return fmt.Sprintf("%s@%s/%s", parsed.User, parsed.Addr, parsed.DBName)
}

func checkReconDB(parent context.Context, dsn string, timeout time.Duration) (checkResult, *sqlx.DB) {
	start := time.Now()
	target := describeDSN(dsn)
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	db, err := mysql.OpenPool(ctx, mysql.PoolConfig{
		DSN:          dsn,
		MaxOpenConns: 2,
		MaxIdleConns: 1,
		PingTimeout:  timeout,
	})
	if err != nil {
		return checkResult{
			name:    "Local MySQL (flip_recon)",
			ok:      false,
			elapsed: time.Since(start),
			details: fmt.Sprintf("target=%s", target),
			err:     err,
		}, nil
	}

	var version, dbName, tz string
	if err := db.QueryRowContext(ctx, `SELECT VERSION(), DATABASE(), @@session.time_zone`).Scan(&version, &dbName, &tz); err != nil {
		return checkResult{
			name:    "Local MySQL (flip_recon)",
			ok:      false,
			elapsed: time.Since(start),
			details: fmt.Sprintf("target=%s", target),
			err:     fmt.Errorf("query version/timezone: %w", err),
		}, db
	}

	var tables []string
	if err := db.SelectContext(ctx, &tables, `SHOW TABLES`); err != nil {
		return checkResult{
			name:    "Local MySQL (flip_recon)",
			ok:      false,
			elapsed: time.Since(start),
			details: fmt.Sprintf("target=%s version=%s db=%s tz=%s", target, version, dbName, tz),
			err:     fmt.Errorf("show tables: %w", err),
		}, db
	}

	var paymentCount int64
	if err := db.GetContext(ctx, &paymentCount, `SELECT COUNT(*) FROM pg_flip_payments`); err != nil {
		return checkResult{
			name:    "Local MySQL (flip_recon)",
			ok:      false,
			elapsed: time.Since(start),
			details: fmt.Sprintf("target=%s version=%s db=%s tz=%s tables=%v", target, version, dbName, tz, tables),
			err:     fmt.Errorf("count pg_flip_payments: %w", err),
		}, db
	}

	return checkResult{
		name:    "Local MySQL (flip_recon)",
		ok:      true,
		elapsed: time.Since(start),
		details: fmt.Sprintf("target=%s version=%s db=%s tz=%s tables=%v pg_flip_payments=%d", target, version, dbName, tz, tables, paymentCount),
	}, db
}

func checkSysDB(parent context.Context, dsn string, timeout time.Duration) (checkResult, *sqlx.DB) {
	start := time.Now()
	target := describeDSN(dsn)
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	db, err := mysql.OpenPool(ctx, mysql.PoolConfig{
		DSN:          dsn,
		MaxOpenConns: 2,
		MaxIdleConns: 1,
		PingTimeout:  timeout,
	})
	if err != nil {
		return checkResult{
			name:    "RDS MySQL (ezmeterai_production)",
			ok:      false,
			elapsed: time.Since(start),
			details: fmt.Sprintf("target=%s", target),
			err:     err,
		}, nil
	}

	var version, dbName, tz string
	if err := db.QueryRowContext(ctx, `SELECT VERSION(), DATABASE(), @@session.time_zone`).Scan(&version, &dbName, &tz); err != nil {
		return checkResult{
			name:    "RDS MySQL (ezmeterai_production)",
			ok:      false,
			elapsed: time.Since(start),
			details: fmt.Sprintf("target=%s", target),
			err:     fmt.Errorf("query version/timezone: %w", err),
		}, db
	}

	var flipChannelCount int64
	if err := db.GetContext(ctx, &flipChannelCount, `SELECT COUNT(*) FROM payment_channels WHERE provider = 'flip'`); err != nil {
		return checkResult{
			name:    "RDS MySQL (ezmeterai_production)",
			ok:      false,
			elapsed: time.Since(start),
			details: fmt.Sprintf("target=%s version=%s db=%s tz=%s", target, version, dbName, tz),
			err:     fmt.Errorf("count payment_channels: %w", err),
		}, db
	}

	var maxOrderID int64
	if err := db.GetContext(ctx, &maxOrderID, `SELECT COALESCE(MAX(id), 0) FROM orders`); err != nil {
		return checkResult{
			name:    "RDS MySQL (ezmeterai_production)",
			ok:      false,
			elapsed: time.Since(start),
			details: fmt.Sprintf("target=%s version=%s db=%s tz=%s flip_channels=%d", target, version, dbName, tz, flipChannelCount),
			err:     fmt.Errorf("max orders.id: %w", err),
		}, db
	}

	return checkResult{
		name:    "RDS MySQL (ezmeterai_production)",
		ok:      true,
		elapsed: time.Since(start),
		details: fmt.Sprintf("target=%s version=%s db=%s tz=%s flip_channels=%d max_order_id=%d", target, version, dbName, tz, flipChannelCount, maxOrderID),
	}, db
}

func checkFlipForwarder(parent context.Context, cfg config.Config, sysDB *sqlx.DB, timeout time.Duration) checkResult {
	start := time.Now()
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	settingsRepo := sys.NewSettingsRepository(sysDB, cfg)
	flipClient := flip.NewClient(cfg, settingsRepo)

	todayWIB := clock.TodayWIB()
	yesterdayWIB := clock.MustAddDaysWIB(todayWIB, -1)

	resp, err := flipClient.FetchPaymentsPage(ctx, flip.FetchPageParams{
		StartDate:  yesterdayWIB,
		EndDate:    todayWIB,
		Page:       1,
		Pagination: 1,
		SortType:   "sort_desc",
	})
	mode := "forwarder"
	if strings.TrimSpace(cfg.ForwardURL) == "" || cfg.FlipDirect {
		mode = "direct"
	}
	baseDetails := fmt.Sprintf("mode=%s flip_api_base=%s window=%s..%s", mode, cfg.FlipAPIBase, yesterdayWIB, todayWIB)
	if mode == "forwarder" {
		baseDetails = fmt.Sprintf("mode=%s forward_url=%s flip_api_base=%s window=%s..%s", mode, cfg.ForwardURL, cfg.FlipAPIBase, yesterdayWIB, todayWIB)
	}
	checkName := fmt.Sprintf("Flip API (%s)", mode)
	if err != nil {
		return checkResult{
			name:    checkName,
			ok:      false,
			elapsed: time.Since(start),
			details: baseDetails,
			err:     err,
		}
	}

	return checkResult{
		name:    checkName,
		ok:      true,
		elapsed: time.Since(start),
		details: fmt.Sprintf("%s total_data=%d total_page=%d page=%d items=%d", baseDetails, resp.TotalData, resp.TotalPage, resp.Page, len(resp.Data)),
	}
}
