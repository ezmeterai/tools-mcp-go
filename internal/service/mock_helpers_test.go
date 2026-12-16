package service

import (
	"context"
	"sync"
	"time"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/integration/flip"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/ezmeterai/mcp-go/internal/repository/recon"
)

type fixedClock struct {
	t time.Time
}

func (f fixedClock) Now() time.Time {
	return f.t
}

type mockFlipPaymentRepo struct {
	mu                     sync.Mutex
	upsertedBatches        [][]domain.FlipPaymentItem
	successfulForDate      []domain.PgFlipPayment
	byKeysResult           []domain.PgFlipPayment
	byKeysFn               func(referenceIDs, linkIDs []string) ([]domain.PgFlipPayment, error)
	unsettledBreakdown     domain.UnsettledBreakdown
	lastLateCutoffDate     string
	lastMinPaidDate        *string
	lastSampleLimit        int
	dailySettlementTotals  domain.DailySettlementTotals
	searchIdentifiersFn    func(queries []string) ([]domain.PgFlipPayment, error)
}

func (m *mockFlipPaymentRepo) UpsertFlipPayments(_ context.Context, items []domain.FlipPaymentItem) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	copied := make([]domain.FlipPaymentItem, len(items))
	copy(copied, items)
	m.upsertedBatches = append(m.upsertedBatches, copied)
	return len(items), nil
}

func (m *mockFlipPaymentRepo) GetFlipSuccessfulForDate(_ context.Context, _ string) ([]domain.PgFlipPayment, error) {
	return m.successfulForDate, nil
}

func (m *mockFlipPaymentRepo) FindFlipPaymentsByKeys(_ context.Context, refIDs, linkIDs []string) ([]domain.PgFlipPayment, error) {
	if m.byKeysFn != nil {
		return m.byKeysFn(refIDs, linkIDs)
	}
	return m.byKeysResult, nil
}

func (m *mockFlipPaymentRepo) GetPendingSettlementGroups(_ context.Context, _ *string) ([]domain.PendingSettlementGroup, error) {
	return nil, nil
}

func (m *mockFlipPaymentRepo) GetUnsettledFundsBreakdown(_ context.Context, lateCutoffDate string, minPaidDate *string, sampleLimit int) (domain.UnsettledBreakdown, error) {
	m.lastLateCutoffDate = lateCutoffDate
	m.lastMinPaidDate = minPaidDate
	m.lastSampleLimit = sampleLimit
	return m.unsettledBreakdown, nil
}

func (m *mockFlipPaymentRepo) GetDailySettlementTotals(_ context.Context, _, _ string) (domain.DailySettlementTotals, error) {
	return m.dailySettlementTotals, nil
}

func (m *mockFlipPaymentRepo) SearchFlipPaymentsByIdentifier(_ context.Context, q string) ([]domain.PgFlipPayment, error) {
	if m.searchIdentifiersFn != nil {
		return m.searchIdentifiersFn([]string{q})
	}
	return nil, nil
}

func (m *mockFlipPaymentRepo) SearchFlipPaymentsByIdentifiers(_ context.Context, queries []string) ([]domain.PgFlipPayment, error) {
	if m.searchIdentifiersFn != nil {
		return m.searchIdentifiersFn(queries)
	}
	return nil, nil
}

type mockReconciliationRepo struct {
	mu               sync.Mutex
	savedSummary     domain.ReconciliationSummaryInput
	savedItems       []domain.ReconciliationItemInput
	resolvedCalls    []recon.ResolveByInvoiceParams
	updatedOpenCalls []recon.UpdateOpenItemsParams
}

func (m *mockReconciliationRepo) SaveReconciliationResult(_ context.Context, summary domain.ReconciliationSummaryInput, items []domain.ReconciliationItemInput) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.savedSummary = summary
	m.savedItems = items
	return 101, nil
}

func (m *mockReconciliationRepo) ResolveReconciliationItemsByInvoice(_ context.Context, params recon.ResolveByInvoiceParams) (domain.ResolveResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.resolvedCalls = append(m.resolvedCalls, params)
	return domain.ResolveResult{ResolvedCount: 1, AffectedDates: []string{"2026-12-15"}}, nil
}

func (m *mockReconciliationRepo) UpdateOpenReconciliationItemsByInvoice(_ context.Context, params recon.UpdateOpenItemsParams) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.updatedOpenCalls = append(m.updatedOpenCalls, params)
	return 1, nil
}

func (m *mockReconciliationRepo) GetRecentSummaryReport(_ context.Context, _ domain.ReconciliationReportFilter) (domain.RecentSummaryReport, error) {
	return domain.RecentSummaryReport{}, nil
}

func (m *mockReconciliationRepo) GetSingleDateReport(_ context.Context, _, _ string, _ bool, _ int) (domain.SingleDateReport, error) {
	return domain.SingleDateReport{}, nil
}

type mockOrdersRepo struct {
	paidOnDate     []domain.SysOrder
	lookupByInv    []domain.SysOrder
	lookupByRef    []domain.SysOrder
	orderDetails   []domain.SysOrderWithPayment
	searchOrdersFn func(keys []string) ([]domain.SysSearchOrder, error)
}

func (m *mockOrdersRepo) GetPaidFlipOrdersForDate(_ context.Context, _, _ string) ([]domain.SysOrder, error) {
	return m.paidOnDate, nil
}

func (m *mockOrdersRepo) LookupOrdersByInvoiceIDs(_ context.Context, _ []string) ([]domain.SysOrder, error) {
	return m.lookupByInv, nil
}

func (m *mockOrdersRepo) LookupOrdersByReferences(_ context.Context, _ []string) ([]domain.SysOrder, error) {
	return m.lookupByRef, nil
}

func (m *mockOrdersRepo) GetOrderDetailsByInvoiceIDs(_ context.Context, _ []string) ([]domain.SysOrderWithPayment, error) {
	return m.orderDetails, nil
}

func (m *mockOrdersRepo) SearchOrdersByKeys(_ context.Context, keys []string) ([]domain.SysSearchOrder, error) {
	if m.searchOrdersFn != nil {
		return m.searchOrdersFn(keys)
	}
	return nil, nil
}

type mockFlipClient struct {
	fetchPageFn       func(params flip.FetchPageParams) (domain.FlipPaymentListResponse, error)
	fetchSingleLinkFn func(linkID string) (domain.FlipPaymentListResponse, error)
}

func (m *mockFlipClient) FetchPaymentsPage(_ context.Context, params flip.FetchPageParams) (domain.FlipPaymentListResponse, error) {
	if m.fetchPageFn != nil {
		return m.fetchPageFn(params)
	}
	return domain.FlipPaymentListResponse{}, nil
}

func (m *mockFlipClient) FetchSingleLinkPayments(_ context.Context, linkID string) (domain.FlipPaymentListResponse, error) {
	if m.fetchSingleLinkFn != nil {
		return m.fetchSingleLinkFn(linkID)
	}
	return domain.FlipPaymentListResponse{}, nil
}

type mockNotifier struct {
	messages []string
	returnOK bool
}

func (m *mockNotifier) SendGroupMessage(_ context.Context, msg string) (bool, error) {
	m.messages = append(m.messages, msg)
	return m.returnOK, nil
}

type mockSyncRunRepo struct {
	mu             sync.Mutex
	nextID         int64
	partialRun     *domain.PartialSyncRun
	finishedStatus string
	finishedPages  int
	finishedRows   int
}

func (m *mockSyncRunRepo) CreateSyncRun(_ context.Context, _ string, _, _ *string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	return m.nextID, nil
}

func (m *mockSyncRunRepo) UpdateSyncRunProgress(_ context.Context, _ int64, _, _ int, _ map[string]any) error {
	return nil
}

func (m *mockSyncRunRepo) GetLatestPartialDailySync(_ context.Context, _, _ string) (*domain.PartialSyncRun, error) {
	return m.partialRun, nil
}

func (m *mockSyncRunRepo) MarkSyncRunRunning(_ context.Context, _ int64) error {
	return nil
}

func (m *mockSyncRunRepo) FinishSyncRun(_ context.Context, _ int64, status string, pages, rows int, _ map[string]any, _ *string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.finishedStatus = status
	m.finishedPages = pages
	m.finishedRows = rows
	return nil
}

type mockBackfillRepo struct {
	activeCount  int
	nextJob      *domain.BackfillJob
	claimed      bool
	finishStatus string
}

func (m *mockBackfillRepo) CountActiveBackfillJobs(_ context.Context, _ string) (int, error) {
	return m.activeCount, nil
}

func (m *mockBackfillRepo) FindNextBackfillJob(_ context.Context, _ string) (*domain.BackfillJob, error) {
	return m.nextJob, nil
}

func (m *mockBackfillRepo) ClaimBackfillJob(_ context.Context, _ int64, _ string, _ int) (bool, error) {
	return m.claimed, nil
}

func (m *mockBackfillRepo) UpdateBackfillProgress(_ context.Context, _ int64, _, _, _, _ int) error {
	return nil
}

func (m *mockBackfillRepo) FinishBackfillJob(_ context.Context, _ int64, status string, _, _, _, _ int, _ *string) error {
	m.finishStatus = status
	return nil
}

func (m *mockBackfillRepo) FailBackfillJob(_ context.Context, _ int64, _ string) error {
	return nil
}

func strPtr(s string) *string { return &s }

func wibTime(year, month, day, hour, min int) time.Time {
	return time.Date(year, time.Month(month), day, hour, min, 0, 0, clock.WIBLoc)
}
