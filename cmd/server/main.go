package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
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
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "err", err)
		os.Exit(1)
	}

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

	// Core services (ready for Fase 4 MCP transport & cron wiring)
	clk := clock.RealClock{}
	_ = service.NewSettlementService(flipPaymentRepo, cfg.SettlementLateDays, clk)
	_ = service.NewSearchService(flipPaymentRepo, sysOrdersRepo, flipClient)
	_ = service.NewReconcileService(flipPaymentRepo, reconRepo, sysOrdersRepo, flipClient, notifier, clk)
	_ = service.NewSyncService(flipPaymentRepo, syncRunRepo, backfillRepo, flipClient, cfg, clk)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		pingCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		dbErr := pools.Ping(pingCtx)
		status := http.StatusOK
		ok := dbErr == nil
		if !ok {
			status = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          ok,
			"service":     "flip-recon",
			"mode":        cfg.TransportMode,
			"environment": cfg.Environment,
			"timestamp":   time.Now().UTC().Format(time.RFC3339),
		})
	})

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("mcp-go server starting", "port", cfg.Port, "environment", cfg.Environment)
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
