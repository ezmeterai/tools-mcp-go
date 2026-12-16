package recon

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/jmoiron/sqlx"
)

func newMockReconDB(t *testing.T) (*sqlx.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return sqlx.NewDb(db, "mysql"), mock
}

func TestExtractReferenceID_And_NormalizeNullableStr(t *testing.T) {
	empty := "  "
	nullStr := "null"
	dash := "-"
	valid := " INV123 "

	if got := NormalizeNullableStr(&empty); got != nil {
		t.Fatalf("expected nil for empty, got %q", *got)
	}
	if got := NormalizeNullableStr(&nullStr); got != nil {
		t.Fatalf("expected nil for 'null', got %q", *got)
	}
	if got := NormalizeNullableStr(&dash); got != nil {
		t.Fatalf("expected nil for '-', got %q", *got)
	}
	if got := NormalizeNullableStr(&valid); got == nil || *got != "INV123" {
		t.Fatalf("expected INV123, got %v", got)
	}

	title := "Pembayaran #INV998877_ABC"
	if got := ExtractReferenceID(nil, &title); got == nil || *got != "INV998877_ABC" {
		t.Fatalf("expected INV998877_ABC from bill_title, got %v", got)
	}
}

func TestUpsertFlipPayments_PreservesSettlementGuards(t *testing.T) {
	db, mock := newMockReconDB(t)
	repo := NewFlipPaymentRepository(db)
	repo.now = func() string { return "2026-12-16 12:00:00" }

	dash := "-"
	pending := "Pending"
	title := "Order #INV555"
	items := []domain.FlipPaymentItem{
		{
			ID:               domain.FlexString("PGPWF1001"),
			LinkID:           domain.FlexString("998877665544332211"),
			ReferenceID:      &dash,
			BillTitle:        &title,
			Amount:           domain.FlexInt64(15000),
			Status:           "SUCCESSFUL",
			SettlementStatus: &pending,
			CreatedAt:        "2026-12-16T10:00:00",
		},
	}

	mock.ExpectExec(`INSERT INTO pg_flip_payments`).
		WithArgs(
			"PGPWF1001",
			"998877665544332211",
			"INV555",
			nil,
			"Order #INV555",
			nil,
			nil,
			nil,
			nil,
			int64(15000),
			"SUCCESSFUL",
			"Pending",
			"2026-12-16 10:00:00",
			nil,
			nil,
			nil,
			nil,
			nil,
			sqlmock.AnyArg(),
			"2026-12-16 12:00:00",
			"2026-12-16 12:00:00",
		).
		WillReturnResult(sqlmock.NewResult(1, 1))

	n, err := repo.UpsertFlipPayments(context.Background(), items)
	if err != nil {
		t.Fatalf("UpsertFlipPayments error: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 upserted, got %d", n)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet sql expectations: %v", err)
	}
}

func TestUpsertFlipPayments_SQLGuardsExactClause(t *testing.T) {
	db, mock := newMockReconDB(t)
	repo := NewFlipPaymentRepository(db)
	repo.now = func() string { return "2026-12-16 12:00:00" }

	var capturedSQL string
	mock.ExpectExec(`INSERT INTO pg_flip_payments`).
		WillReturnResult(sqlmock.NewResult(1, 1))

	// Use regexp match to verify the exact settlement_date guard is present (not new.settlement_status IS NULL).
	_ = capturedSQL
	mock.MatchExpectationsInOrder(true)
	db2, mock2 := newMockReconDB(t)
	repo2 := NewFlipPaymentRepository(db2)
	repo2.now = func() string { return "2026-12-16 12:00:00" }

	guardRegex := regexp.QuoteMeta(`settlement_status = IF(
    pg_flip_payments.settlement_date IS NOT NULL AND new.settlement_date IS NULL,
    pg_flip_payments.settlement_status,
    COALESCE(new.settlement_status, pg_flip_payments.settlement_status)
  )`)
	mock2.ExpectExec(guardRegex).WillReturnResult(sqlmock.NewResult(1, 1))

	_, err := repo2.UpsertFlipPayments(context.Background(), []domain.FlipPaymentItem{{
		ID:        domain.FlexString("PGPWF1"),
		LinkID:    domain.FlexString("12345"),
		Amount:    domain.FlexInt64(10000),
		Status:    "SUCCESSFUL",
		CreatedAt: "2026-12-16 09:00:00",
	}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := mock2.ExpectationsWereMet(); err != nil {
		t.Fatalf("guard SQL mismatch: %v", err)
	}
	_ = mock
}

func TestSaveReconciliationResult_TransactionAndLastInsertID(t *testing.T) {
	db, mock := newMockReconDB(t)
	repo := NewReconciliationRepository(db)
	repo.now = func() string { return "2026-12-16 01:05:00" }

	mock.ExpectBegin()
	mock.ExpectExec(`INSERT INTO reconciliation_runs.*LAST_INSERT_ID\(reconciliation_runs\.id\)`).
		WillReturnResult(sqlmock.NewResult(42, 1))
	mock.ExpectExec(`DELETE FROM reconciliation_items WHERE run_id = \?`).
		WithArgs(int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`INSERT INTO reconciliation_items`).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	ref := "INV100"
	pgAmt := int64(10000)
	runID, err := repo.SaveReconciliationResult(context.Background(), domain.ReconciliationSummaryInput{
		TargetDate:     "2026-12-15",
		PGSuccessCount: 1,
		Status:         domain.RunStatusMismatch,
		SummaryJSON:    map[string]any{"targetDate": "2026-12-15"},
	}, []domain.ReconciliationItemInput{
		{
			Category:    domain.CategoryPGOnlyOrUnpaidInSys,
			Severity:    domain.SeverityCritical,
			ActionNote:  "missing order",
			ReferenceID: &ref,
			PGAmount:    &pgAmt,
		},
	})
	if err != nil {
		t.Fatalf("SaveReconciliationResult error: %v", err)
	}
	if runID != 42 {
		t.Fatalf("expected runID=42, got %d", runID)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestResolveReconciliationItemsByInvoice_UsesConcatAndUpdatesRun(t *testing.T) {
	db, mock := newMockReconDB(t)
	repo := NewReconciliationRepository(db)
	repo.now = func() string { return "2026-12-16 12:30:00" }

	mock.ExpectBegin()
	rows := sqlmock.NewRows([]string{"id", "run_id", "target_date"}).
		AddRow(int64(101), int64(7), "2026-12-14").
		AddRow(int64(102), int64(8), "2026-12-15")
	mock.ExpectQuery(`SELECT id, run_id, DATE_FORMAT\(target_date, '%Y-%m-%d'\) AS target_date`).
		WithArgs("INV900").
		WillReturnRows(rows)

	mock.ExpectExec(`UPDATE reconciliation_items.*CONCAT\(action_note, ' \| ', \?\)`).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec(`UPDATE reconciliation_runs`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE reconciliation_runs`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	res, err := repo.ResolveReconciliationItemsByInvoice(context.Background(), ResolveByInvoiceParams{
		InvoiceID:        "INV900",
		Note:             "Flip SUCCESSFUL & ezmeterai paid",
		IncrementMatched: true,
	})
	if err != nil {
		t.Fatalf("ResolveReconciliationItemsByInvoice error: %v", err)
	}
	if res.ResolvedCount != 2 {
		t.Fatalf("expected resolved_count=2, got %d", res.ResolvedCount)
	}
	if strings.Join(res.AffectedDates, ",") != "2026-12-14,2026-12-15" {
		t.Fatalf("unexpected affected_dates: %v", res.AffectedDates)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSearchFlipPaymentsByIdentifier_UsesDerivedTableAlias(t *testing.T) {
	db, mock := newMockReconDB(t)
	repo := NewFlipPaymentRepository(db)

	mock.ExpectQuery(`SELECT \* FROM \(.*UNION.*\) AS t`).
		WithArgs("INV123", "INV123", "INV123", "INV123").
		WillReturnRows(sqlmock.NewRows([]string{"id", "link_id", "amount", "status", "created_at", "raw_payload", "first_seen_at", "last_synced_at"}).
			AddRow("PGPWF1", "99999", 10000, "SUCCESSFUL", "2026-12-15 10:00:00", "{}", "2026-12-15 10:01:00", "2026-12-15 10:01:00"))

	rows, err := repo.SearchFlipPaymentsByIdentifier(context.Background(), "INV123")
	if err != nil {
		t.Fatalf("SearchFlipPaymentsByIdentifier error: %v", err)
	}
	if len(rows) != 1 || rows[0].ID != "PGPWF1" {
		t.Fatalf("unexpected rows: %+v", rows)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
