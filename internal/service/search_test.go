package service

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/ezmeterai/mcp-go/internal/domain"
)

func TestSearchTransactions_AllDiagnosisBranchesAndLiveDedup(t *testing.T) {
	pgRepo := &mockFlipPaymentRepo{
		searchIdentifiersFn: func(queries []string) ([]domain.PgFlipPayment, error) {
			return []domain.PgFlipPayment{
				{ID: "PG_MATCH", LinkID: "100001", ReferenceID: strPtr("INV_MATCH"), Status: "SUCCESSFUL", Amount: 10000, CreatedAt: "2026-12-15 10:00:00"},
				{ID: "PG_MISMATCH", LinkID: "100002", ReferenceID: strPtr("INV_MISMATCH"), Status: "SUCCESSFUL", Amount: 10500, CreatedAt: "2026-12-15 10:00:00"},
				{ID: "PG_UNPAID_SYS", LinkID: "100003", ReferenceID: strPtr("INV_UNPAID_SYS"), Status: "SUCCESSFUL", Amount: 10000, CreatedAt: "2026-12-15 10:00:00"},
				{ID: "PG_PENDING", LinkID: "100004", ReferenceID: strPtr("INV_SYS_PAID_PG_PEND"), Status: "PENDING", CreatedAt: "2026-12-15 10:00:00"},
				{ID: "PG_WARN_NONFLIP", LinkID: "100005", ReferenceID: strPtr("INV_WARN_NONFLIP"), Status: "SUCCESSFUL", Amount: 10000, CreatedAt: "2026-12-15 10:00:00"},
				{ID: "PG_ONLY_SUCCESS", LinkID: "100006", ReferenceID: strPtr("INV_PG_ONLY_SUCCESS"), Status: "SUCCESSFUL", Amount: 10000, CreatedAt: "2026-12-15 10:00:00"},
				{ID: "PG_ONLY_FAIL", LinkID: "100007", ReferenceID: strPtr("INV_PG_ONLY_FAIL"), Status: "CANCELLED", Amount: 10000, CreatedAt: "2026-12-15 10:00:00"},
				{ID: "PG_BOTH_UNPAID", LinkID: "100008", ReferenceID: strPtr("INV_BOTH_UNPAID"), Status: "PENDING", Amount: 10000, CreatedAt: "2026-12-15 10:00:00"},
			}, nil
		},
	}

	sysRepo := &mockOrdersRepo{
		searchOrdersFn: func(keys []string) ([]domain.SysSearchOrder, error) {
			return []domain.SysSearchOrder{
				{OrderID: 1, InvoiceID: "INV_MATCH", Status: "paid", Total: 10000, Provider: strPtr("flip"), LinkID: strPtr("100001")},
				{OrderID: 2, InvoiceID: "INV_MISMATCH", Status: "paid", Total: 10000, Provider: strPtr("flip"), LinkID: strPtr("100002")},
				{OrderID: 3, InvoiceID: "INV_UNPAID_SYS", Status: "pending", Total: 10000, Provider: strPtr("flip"), LinkID: strPtr("100003")},
				{OrderID: 4, InvoiceID: "INV_SYS_PAID_PG_PEND", Status: "paid", Total: 10000, Provider: strPtr("flip"), LinkID: strPtr("100004")},
				{OrderID: 5, InvoiceID: "INV_WARN_NONFLIP", Status: "paid", Total: 10000, Provider: strPtr("xendit")},
				{OrderID: 8, InvoiceID: "INV_BOTH_UNPAID", Status: "pending", Total: 10000, Provider: strPtr("flip"), LinkID: strPtr("100008")},
				{OrderID: 9, InvoiceID: "INV_NON_FLIP", Status: "paid", Total: 10000, Provider: strPtr("xendit")},
				{OrderID: 10, InvoiceID: "INV_SYS_PAID_MISS", Status: "paid", Total: 10000, Provider: strPtr("flip"), LinkID: strPtr("100010")},
				{OrderID: 11, InvoiceID: "INV_SYS_PEND_ONLY", Status: "pending", Total: 10000, Provider: strPtr("flip")},
			}, nil
		},
	}

	var liveCalls atomic.Int32
	flipClient := &mockFlipClient{
		fetchSingleLinkFn: func(linkID string) (domain.FlipPaymentListResponse, error) {
			liveCalls.Add(1)
			return domain.FlipPaymentListResponse{
				Data: []domain.FlipPaymentItem{
					{ID: domain.FlexString("LIVE1"), LinkID: domain.FlexString(linkID), Status: "SUCCESSFUL", Amount: domain.FlexInt64(10000)},
				},
			}, nil
		},
	}

	svc := NewSearchService(pgRepo, sysRepo, flipClient)
	queries := []string{
		"INV_MATCH",
		"INV_MISMATCH",
		"INV_UNPAID_SYS",
		"INV_SYS_PAID_PG_PEND",
		"INV_WARN_NONFLIP",
		"INV_PG_ONLY_SUCCESS",
		"INV_PG_ONLY_FAIL",
		"INV_BOTH_UNPAID",
		"INV_NON_FLIP",
		"INV_SYS_PAID_MISS",
		"INV_SYS_PEND_ONLY",
		"INV_NOT_FOUND",
	}

	results, err := svc.SearchTransactions(context.Background(), queries, false)
	if err != nil {
		t.Fatalf("SearchTransactions error: %v", err)
	}

	want := map[string]string{
		"INV_MATCH":            "MATCHED",
		"INV_MISMATCH":         "AMOUNT_MISMATCH",
		"INV_UNPAID_SYS":       "CRITICAL_PG_SUCCESS_SYS_NOT_PAID",
		"INV_SYS_PAID_PG_PEND": "CRITICAL_SYS_PAID_PG_NOT_SUCCESS",
		"INV_WARN_NONFLIP":     "WARNING_FLIP_SUCCESS_NON_FLIP_SYS (provider=xendit)",
		"INV_PG_ONLY_SUCCESS":  "CRITICAL_PG_SUCCESS_SYS_MISSING",
		"INV_PG_ONLY_FAIL":     "PG_ONLY (CANCELLED)",
		"INV_BOTH_UNPAID":      "BOTH_NOT_PAID (PG=PENDING, SYS=pending)",
		"INV_NON_FLIP":         "NON_FLIP_PROVIDER (provider=xendit, status=paid)",
		"INV_SYS_PAID_MISS":    "CRITICAL_SYS_PAID_PG_MISSING",
		"INV_SYS_PEND_ONLY":    "SYS_ONLY (pending)",
		"INV_NOT_FOUND":        "NOT_FOUND_IN_BOTH",
	}

	for _, r := range results {
		if r.Diagnosis != want[r.Query] {
			t.Errorf("query %s: got diagnosis %q, want %q", r.Query, r.Diagnosis, want[r.Query])
		}
	}

	// Verify live_check singleflight deduplication when querying same transaction by invoice_id and link_id concurrently.
	liveRes, err := svc.SearchTransactions(context.Background(), []string{"INV_MATCH", "100001"}, true)
	if err != nil {
		t.Fatalf("SearchTransactions live_check error: %v", err)
	}
	if len(liveRes) != 2 {
		t.Fatalf("expected 2 results, got %d", len(liveRes))
	}
	if liveCalls.Load() != 1 {
		t.Fatalf("expected singleflight to deduplicate live_check for link_id 100001 to 1 call, got %d", liveCalls.Load())
	}
}
