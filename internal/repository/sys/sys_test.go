package sys

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/jmoiron/sqlx"
)

func newMockSysDB(t *testing.T) (*sqlx.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return sqlx.NewDb(db, "mysql"), mock
}

func TestSearchOrdersByKeys_ExecutesSeparateIndexedQueries(t *testing.T) {
	db, mock := newMockSysDB(t)
	repo := NewOrdersRepository(db)

	cols := []string{
		"order_id", "invoice_id", "order_status", "amount", "payment_fee", "total",
		"order_created_at", "link_id_reference", "payment_details", "paid_at",
		"channel_name", "channel_provider",
	}

	// Query 1: WHERE o.invoice_id IN (?)
	mock.ExpectQuery(`WHERE o\.invoice_id IN \(\?\)`).
		WithArgs("INV100").
		WillReturnRows(sqlmock.NewRows(cols).AddRow(
			int64(1), "INV100", "paid", int64(10000), int64(500), int64(10500),
			"2026-12-15 10:00:00", "987654321012345678", `{"link_id":987654321012345678}`, "2026-12-15 10:02:00",
			"Flip QRIS", "flip",
		))

	// Query 2: WHERE op.reference IN (?)
	mock.ExpectQuery(`WHERE op\.reference IN \(\?\)`).
		WithArgs("987654321012345678").
		WillReturnRows(sqlmock.NewRows(cols))

	rows, err := repo.SearchOrdersByKeys(context.Background(), []string{"INV100", "987654321012345678"})
	if err != nil {
		t.Fatalf("SearchOrdersByKeys error: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 order, got %d", len(rows))
	}
	if rows[0].LinkID == nil || *rows[0].LinkID != "987654321012345678" {
		t.Fatalf("expected big int link_id preserved, got %v", rows[0].LinkID)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSettingsRepository_CacheAndEnvOverride(t *testing.T) {
	db, mock := newMockSysDB(t)
	repo := NewSettingsRepository(db, config.Config{
		FlipAPIKey: "env-api-key",
	})

	// Expect DB query only once across multiple calls due to 300s TTL cache.
	mock.ExpectQuery("SELECT value FROM app_settings WHERE `key` = \\? LIMIT 1").
		WithArgs("flip").
		WillReturnRows(sqlmock.NewRows([]string{"value"}).
			AddRow(`{"api_key":"db-key","forward_secret":"db-secret"}`))

	s1, err := repo.GetFlipSetting(context.Background())
	if err != nil {
		t.Fatalf("GetFlipSetting 1 error: %v", err)
	}
	if s1.APIKey != "env-api-key" || s1.ForwardSecret != "db-secret" {
		t.Fatalf("unexpected flip setting: %+v", s1)
	}

	s2, err := repo.GetFlipSetting(context.Background())
	if err != nil {
		t.Fatalf("GetFlipSetting 2 error: %v", err)
	}
	if s2 != s1 {
		t.Fatalf("expected cached setting %+v, got %+v", s1, s2)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
