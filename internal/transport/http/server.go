package http

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/ezmeterai/mcp-go/internal/transport/mcp"
)

const maxMCPBodyBytes = 2 * 1024 * 1024 // 2 MiB

// NewHandler constructs the HTTP ServeMux handling GET /health, GET /mcp, and POST /mcp.
func NewHandler(
	cfg config.Config,
	dispatcher *mcp.Dispatcher,
	toolNames []string,
	healthCheck func(context.Context) error,
	logger *slog.Logger,
) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		var dbErr error
		if healthCheck != nil {
			pingCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			dbErr = healthCheck(pingCtx)
		}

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

	mcpMux := http.NewServeMux()

	mcpMux.HandleFunc("GET /mcp", func(w http.ResponseWriter, _ *http.Request) {
		names := toolNames
		if names == nil {
			names = []string{}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":              true,
			"service":         mcp.ServerName,
			"version":         mcp.ServerVersion,
			"protocolVersion": mcp.ProtocolVersion,
			"transport":       "streamable-http",
			"tools":           names,
		})
	})

	mcpMux.HandleFunc("POST /mcp", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxMCPBodyBytes)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds 2 MiB limit")
				return
			}
			logger.Warn("failed to read mcp request body", "err", err)
			writeJSONError(w, http.StatusBadRequest, "failed to read request body")
			return
		}

		resp, isNotificationOnly := dispatcher.HandlePayload(r.Context(), body)
		if isNotificationOnly {
			w.WriteHeader(http.StatusAccepted)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(resp); err != nil {
			logger.Warn("failed to write mcp response", "err", err)
		}
	})

	mux.Handle("/mcp", AuthMiddleware(cfg.AdminSecret, mcpMux))
	return mux
}

// NewServer constructs an *http.Server with safe timeouts for mcp-go.
func NewServer(cfg config.Config, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
}
