package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/ezmeterai/mcp-go/internal/integration/easywa"
	"github.com/ezmeterai/mcp-go/internal/integration/flip"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/ezmeterai/mcp-go/internal/platform/mysql"
	"github.com/ezmeterai/mcp-go/internal/repository/recon"
	"github.com/ezmeterai/mcp-go/internal/repository/sys"
	"github.com/ezmeterai/mcp-go/internal/service"
	httptransport "github.com/ezmeterai/mcp-go/internal/transport/http"
	"github.com/ezmeterai/mcp-go/internal/transport/mcp"
)

func main() {
	envPath := flag.String("env", ".env", "path to optional .env file")
	transportFlag := flag.String("transport", "", "override TRANSPORT_MODE (http or stdio)")
	portFlag := flag.String("port", "", "override PORT for HTTP transport")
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
	if v := strings.TrimSpace(*transportFlag); v != "" {
		cfg.TransportMode = strings.ToLower(v)
	}
	if v := strings.TrimSpace(*portFlag); v != "" {
		cfg.Port = v
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "invalid config: %v\n", err)
		os.Exit(1)
	}

	logOut := os.Stdout
	if cfg.TransportMode == "stdio" {
		logOut = os.Stderr
	}
	logger := slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pools, err := mysql.OpenDualPools(rootCtx, cfg)
	if err != nil {
		logger.Error("failed to open mysql dual pools", "err", err)
		os.Exit(1)
	}
	defer func() {
		if cErr := pools.Close(); cErr != nil {
			logger.Error("failed to close mysql pools", "err", cErr)
		}
	}()

	// Repositories
	flipPaymentRepo := recon.NewFlipPaymentRepository(pools.Recon)
	reconRepo := recon.NewReconciliationRepository(pools.Recon)
	syncRunRepo := recon.NewSyncRunRepository(pools.Recon)
	backfillRepo := recon.NewBackfillRepository(pools.Recon)
	sysOrdersRepo := sys.NewOrdersRepository(pools.Sys)
	settingsRepo := sys.NewSettingsRepository(pools.Sys, cfg)

	// Integrations
	flipClient := flip.NewForwarderClient(cfg.ForwardURL, cfg.FlipAPIBase, settingsRepo)
	notifier := easywa.NewClient(cfg.DisableNotifications, settingsRepo, logger)

	// Services
	clk := clock.RealClock{}
	settlementSvc := service.NewSettlementService(flipPaymentRepo, cfg.SettlementLateDays, clk)
	searchSvc := service.NewSearchService(flipPaymentRepo, sysOrdersRepo, flipClient)
	reconcileSvc := service.NewReconcileService(flipPaymentRepo, reconRepo, sysOrdersRepo, flipClient, notifier, clk)
	syncSvc := service.NewSyncService(flipPaymentRepo, syncRunRepo, backfillRepo, flipClient, cfg, clk)

	// MCP Tool Registry & JSON-RPC 2.0 Dispatcher
	registry := mcp.NewToolRegistry(mcp.ToolDeps{
		Settlement: settlementSvc,
		Search:     searchSvc,
		Reconcile:  reconcileSvc,
		Sync:       syncSvc,
		ReconRepo:  reconRepo,
		Clock:      clk,
	})
	dispatcher := mcp.NewDispatcher(registry)

	if cfg.TransportMode == "stdio" {
		logger.Info("mcp-go starting in stdio transport mode", "tools", len(registry.ToolNames()))
		if err := mcp.ServeStdio(rootCtx, os.Stdin, os.Stdout, dispatcher); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("stdio transport error", "err", err)
			os.Exit(1)
		}
		logger.Info("mcp-go stdio shutdown complete")
		return
	}

	handler := httptransport.NewHandler(cfg, dispatcher, registry.ToolNames(), pools.Ping, logger)
	srv := httptransport.NewServer(cfg, handler)

	errCh := make(chan error, 1)
	go func() {
		logger.Info("mcp-go server starting",
			"port", cfg.Port,
			"environment", cfg.Environment,
			"tools", len(registry.ToolNames()),
		)
		if sErr := srv.ListenAndServe(); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
			errCh <- sErr
		}
		close(errCh)
	}()

	select {
	case <-rootCtx.Done():
		logger.Info("shutdown signal received")
	case sErr := <-errCh:
		if sErr != nil {
			logger.Error("http server error", "err", sErr)
			os.Exit(1)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if sErr := srv.Shutdown(shutdownCtx); sErr != nil {
		logger.Error("graceful shutdown failed", "err", sErr)
		os.Exit(1)
	}
	logger.Info("mcp-go shutdown complete")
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
