package easywa

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/ezmeterai/mcp-go/internal/repository/sys"
)

const defaultEndpoint = "https://api.easywa.id/v2/send-group-async"

// Notifier sends group alerts via EasyWA.
type Notifier interface {
	SendGroupMessage(ctx context.Context, message string) (bool, error)
}

// Client implements Notifier using EasyWA v2 HTTP API.
type Client struct {
	endpoint             string
	disableNotifications bool
	settings             sys.SettingsProvider
	httpClient           *http.Client
	logger               *slog.Logger
}

// NewClient creates an EasyWA client.
func NewClient(disableNotifications bool, settings sys.SettingsProvider, logger *slog.Logger) *Client {
	if logger == nil {
		logger = slog.Default()
	}
	return &Client{
		endpoint:             defaultEndpoint,
		disableNotifications: disableNotifications,
		settings:             settings,
		httpClient:           &http.Client{Timeout: 15 * time.Second},
		logger:               logger,
	}
}

// SendGroupMessage sends a WhatsApp group message if enabled and settings are complete.
func (c *Client) SendGroupMessage(ctx context.Context, message string) (bool, error) {
	if c.disableNotifications {
		c.logger.Info("easywa suppressed (DISABLE_NOTIFICATIONS=true)", "message_len", len(message))
		return false, nil
	}
	cfg, err := c.settings.GetEasyWASetting(ctx)
	if err != nil || cfg == nil || cfg.Email == "" || cfg.SecretKey == "" || cfg.GroupID == "" {
		c.logger.Warn("easywa skipping notification: settings unavailable or incomplete", "err", err)
		return false, nil
	}

	bodyBytes, err := json.Marshal(map[string]string{
		"group_id": cfg.GroupID,
		"message":  message,
	})
	if err != nil {
		return false, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("email", cfg.Email)
	req.Header.Set("secret-key", cfg.SecretKey)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.logger.Error("easywa request error", "err", err)
		return false, nil
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		c.logger.Error("easywa failed", "status", resp.StatusCode, "body", string(b))
		return false, nil
	}
	return true, nil
}
