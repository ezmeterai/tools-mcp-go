package sys

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/cache"
	"github.com/jmoiron/sqlx"
)

const settingsCacheTTL = 300 * time.Second

// SettingsProvider loads Flip and EasyWA credentials from env overrides or app_settings.
type SettingsProvider interface {
	GetFlipSetting(ctx context.Context) (domain.FlipSetting, error)
	GetEasyWASetting(ctx context.Context) (*domain.EasyWASetting, error)
}

// SettingsRepository reads app_settings from SYS_DB_DSN with a 300s TTL cache + singleflight.
type SettingsRepository struct {
	db    *sqlx.DB
	cache *cache.TTLCache[json.RawMessage]
	cfg   config.Config
}

// NewSettingsRepository creates a SettingsRepository backed by sysDB and config env overrides.
func NewSettingsRepository(db *sqlx.DB, cfg config.Config) *SettingsRepository {
	return &SettingsRepository{
		db:    db,
		cache: cache.NewTTLCache[json.RawMessage](),
		cfg:   cfg,
	}
}

func (r *SettingsRepository) getRawSetting(ctx context.Context, key string) (json.RawMessage, error) {
	return r.cache.GetOrLoad(ctx, "setting:"+key, settingsCacheTTL, func(ctx context.Context) (json.RawMessage, error) {
		var raw string
		err := r.db.GetContext(ctx, &raw, `SELECT value FROM app_settings WHERE `+"`key`"+` = ? LIMIT 1`, key)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("AppSetting %q not found in MySQL", key)
		}
		if err != nil {
			return nil, fmt.Errorf("read app_settings %q: %w", key, err)
		}
		// Unwrap double-encoded JSON string if stored as string inside JSON column.
		var unwrapped string
		if len(raw) > 0 && raw[0] == '"' {
			if uErr := json.Unmarshal([]byte(raw), &unwrapped); uErr == nil {
				return json.RawMessage(unwrapped), nil
			}
		}
		return json.RawMessage(raw), nil
	})
}

// GetFlipSetting returns Flip API credentials, honoring env overrides first.
func (r *SettingsRepository) GetFlipSetting(ctx context.Context) (domain.FlipSetting, error) {
	if r.cfg.FlipAPIKey != "" && r.cfg.ForwardSecret != "" {
		return domain.FlipSetting{
			APIKey:        r.cfg.FlipAPIKey,
			ForwardSecret: r.cfg.ForwardSecret,
		}, nil
	}

	raw, err := r.getRawSetting(ctx, "flip")
	if err != nil {
		return domain.FlipSetting{}, err
	}
	var fromDB domain.FlipSetting
	if err := json.Unmarshal(raw, &fromDB); err != nil {
		return domain.FlipSetting{}, fmt.Errorf("decode flip setting: %w", err)
	}
	res := domain.FlipSetting{
		APIKey:        r.cfg.FlipAPIKey,
		ForwardSecret: r.cfg.ForwardSecret,
	}
	if res.APIKey == "" {
		res.APIKey = fromDB.APIKey
	}
	if res.ForwardSecret == "" {
		res.ForwardSecret = fromDB.ForwardSecret
	}
	return res, nil
}

// GetEasyWASetting returns EasyWA credentials or nil if unavailable.
func (r *SettingsRepository) GetEasyWASetting(ctx context.Context) (*domain.EasyWASetting, error) {
	if r.cfg.EasyWAEmail != "" && r.cfg.EasyWASecretKey != "" && r.cfg.EasyWAGroupID != "" {
		return &domain.EasyWASetting{
			Email:     r.cfg.EasyWAEmail,
			SecretKey: r.cfg.EasyWASecretKey,
			GroupID:   r.cfg.EasyWAGroupID,
		}, nil
	}

	raw, err := r.getRawSetting(ctx, "easywa")
	if err != nil {
		return nil, err
	}
	var fromDB domain.EasyWASetting
	if err := json.Unmarshal(raw, &fromDB); err != nil {
		return nil, fmt.Errorf("decode easywa setting: %w", err)
	}
	res := &domain.EasyWASetting{
		Email:     r.cfg.EasyWAEmail,
		SecretKey: r.cfg.EasyWASecretKey,
		GroupID:   r.cfg.EasyWAGroupID,
	}
	if res.Email == "" {
		res.Email = fromDB.Email
	}
	if res.SecretKey == "" {
		res.SecretKey = fromDB.SecretKey
	}
	if res.GroupID == "" {
		res.GroupID = fromDB.GroupID
	}
	return res, nil
}
