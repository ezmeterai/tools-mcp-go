package http

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/ezmeterai/mcp-go/internal/transport/mcp"
)

func newTestHTTPHandler(adminSecret string, healthErr error) http.Handler {
	reg := mcp.NewToolRegistry(mcp.ToolDeps{})
	disp := mcp.NewDispatcher(reg)
	cfg := config.Config{
		Port:          "8080",
		TransportMode: "http",
		Environment:   "test",
		AdminSecret:   adminSecret,
	}
	return NewHandler(cfg, disp, reg.ToolNames(), func(context.Context) error {
		return healthErr
	}, nil)
}

func TestHealthEndpoint(t *testing.T) {
	t.Run("healthy returns 200 without auth", func(t *testing.T) {
		h := newTestHTTPHandler("super-secret", nil)
		req := httptest.NewRequest(http.MethodGet, "/health", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body["ok"] != true || body["service"] != "flip-recon" {
			t.Fatalf("unexpected health body: %+v", body)
		}
	})

	t.Run("unhealthy db returns 503", func(t *testing.T) {
		h := newTestHTTPHandler("super-secret", errors.New("mysql ping timeout"))
		req := httptest.NewRequest(http.MethodGet, "/health", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
	})
}

func TestAuthMiddlewareFailClosed(t *testing.T) {
	t.Run("empty ADMIN_SECRET fails closed with 503", func(t *testing.T) {
		h := newTestHTTPHandler("", nil)
		req := httptest.NewRequest(http.MethodGet, "/mcp", nil)
		req.Header.Set("Authorization", "Bearer anything")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
	})

	t.Run("missing or wrong token returns 401", func(t *testing.T) {
		h := newTestHTTPHandler("correct-secret", nil)

		reqNoAuth := httptest.NewRequest(http.MethodGet, "/mcp", nil)
		recNoAuth := httptest.NewRecorder()
		h.ServeHTTP(recNoAuth, reqNoAuth)
		if recNoAuth.Code != http.StatusUnauthorized {
			t.Fatalf("no auth status = %d, want 401", recNoAuth.Code)
		}

		reqWrong := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		reqWrong.Header.Set("Authorization", "Bearer wrong-secret")
		recWrong := httptest.NewRecorder()
		h.ServeHTTP(recWrong, reqWrong)
		if recWrong.Code != http.StatusUnauthorized {
			t.Fatalf("wrong auth status = %d, want 401", recWrong.Code)
		}
	})

	t.Run("valid x-admin-secret and bearer tokens succeed", func(t *testing.T) {
		h := newTestHTTPHandler("correct-secret", nil)

		req1 := httptest.NewRequest(http.MethodGet, "/mcp", nil)
		req1.Header.Set("x-admin-secret", "correct-secret")
		rec1 := httptest.NewRecorder()
		h.ServeHTTP(rec1, req1)
		if rec1.Code != http.StatusOK {
			t.Fatalf("x-admin-secret status = %d, want 200", rec1.Code)
		}

		var info struct {
			OK              bool     `json:"ok"`
			ProtocolVersion string   `json:"protocolVersion"`
			Tools           []string `json:"tools"`
		}
		if err := json.Unmarshal(rec1.Body.Bytes(), &info); err != nil {
			t.Fatal(err)
		}
		if !info.OK || info.ProtocolVersion != mcp.ProtocolVersion || len(info.Tools) != 6 {
			t.Fatalf("unexpected GET /mcp payload: %+v", info)
		}

		req2 := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		req2.Header.Set("Authorization", "bearer correct-secret")
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusOK {
			t.Fatalf("bearer POST /mcp status = %d, want 200", rec2.Code)
		}
	})
}

func TestMCPEndpointSingleBatchAndNotification(t *testing.T) {
	h := newTestHTTPHandler("secret-123", nil)

	t.Run("notification returns 202 empty body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
		req.Header.Set("Authorization", "Bearer secret-123")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202", rec.Code)
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("expected empty body for 202, got %q", rec.Body.String())
		}
	})

	t.Run("batch request returns 200 JSON array", func(t *testing.T) {
		body := `[{"jsonrpc":"2.0","id":1,"method":"initialize"},{"jsonrpc":"2.0","id":2,"method":"tools/list"}]`
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer secret-123")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var arr []map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &arr); err != nil {
			t.Fatal(err)
		}
		if len(arr) != 2 {
			t.Fatalf("batch len = %d, want 2", len(arr))
		}
	})
}
