package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/ezmeterai/mcp-go/internal/service"
)

type fixedClock struct {
	now time.Time
}

func (f fixedClock) Now() time.Time { return f.now }

type mockSettlement struct {
	lastUnsettledIn  service.UnsettledFundsInput
	lastSettlementIn service.DailySettlementsInput
	unsettledOut     service.UnsettledFundsOutput
	settlementOut    service.DailySettlementsOutput
	err              error
}

func (m *mockSettlement) GetUnsettledFunds(_ context.Context, input service.UnsettledFundsInput) (service.UnsettledFundsOutput, error) {
	m.lastUnsettledIn = input
	if m.err != nil {
		return service.UnsettledFundsOutput{}, m.err
	}
	return m.unsettledOut, nil
}

func (m *mockSettlement) GetDailySettlements(_ context.Context, input service.DailySettlementsInput) (service.DailySettlementsOutput, error) {
	m.lastSettlementIn = input
	if m.err != nil {
		return service.DailySettlementsOutput{}, m.err
	}
	return m.settlementOut, nil
}

type mockSearch struct {
	lastQueries   []string
	lastLiveCheck bool
	items         []service.SearchTransactionItem
	err           error
}

func (m *mockSearch) SearchTransactions(_ context.Context, queriesArg []string, liveCheck bool) ([]service.SearchTransactionItem, error) {
	m.lastQueries = append([]string(nil), queriesArg...)
	m.lastLiveCheck = liveCheck
	if m.err != nil {
		return nil, m.err
	}
	return m.items, nil
}

type mockReconcile struct {
	mu          sync.Mutex
	dailyCalls  []string
	dailyNotify []bool
	invoiceArgs []string
	dailyErr    error
	invoiceErr  error
}

func (m *mockReconcile) RunDailyReconciliation(_ context.Context, targetDateArg string, notify bool) (domain.DailyReconciliationResult, error) {
	m.mu.Lock()
	m.dailyCalls = append(m.dailyCalls, targetDateArg)
	m.dailyNotify = append(m.dailyNotify, notify)
	m.mu.Unlock()
	if m.dailyErr != nil {
		return domain.DailyReconciliationResult{}, m.dailyErr
	}
	return domain.DailyReconciliationResult{
		RunID:      101,
		TargetDate: targetDateArg,
		Status:     domain.RunStatusMatched,
	}, nil
}

func (m *mockReconcile) ReconcileByInvoices(_ context.Context, invoiceIDsArg []string) ([]domain.InvoiceReconciliationResult, error) {
	m.mu.Lock()
	m.invoiceArgs = append([]string(nil), invoiceIDsArg...)
	m.mu.Unlock()
	if m.invoiceErr != nil {
		return nil, m.invoiceErr
	}
	out := make([]domain.InvoiceReconciliationResult, 0, len(invoiceIDsArg))
	for _, inv := range invoiceIDsArg {
		out = append(out, domain.InvoiceReconciliationResult{
			InvoiceID: inv,
			Status:    "MATCHED",
		})
	}
	return out, nil
}

type mockSync struct {
	lastOpts domain.SyncOptions
	res      domain.SyncResult
	err      error
}

func (m *mockSync) RunRollingSync(_ context.Context, opts domain.SyncOptions) (domain.SyncResult, error) {
	m.lastOpts = opts
	if m.err != nil {
		return domain.SyncResult{}, m.err
	}
	return m.res, nil
}

type mockReconReport struct {
	lastFilter       domain.ReconciliationReportFilter
	lastSingleDate   string
	lastSingleCat    string
	lastSingleOnlyUn bool
	lastSingleLimit  int
	recentOut        domain.RecentSummaryReport
	singleOut        domain.SingleDateReport
	err              error
}

func (m *mockReconReport) GetRecentSummaryReport(_ context.Context, filter domain.ReconciliationReportFilter) (domain.RecentSummaryReport, error) {
	m.lastFilter = filter
	if m.err != nil {
		return domain.RecentSummaryReport{}, m.err
	}
	return m.recentOut, nil
}

func (m *mockReconReport) GetSingleDateReport(_ context.Context, date, category string, onlyUnresolved bool, limit int) (domain.SingleDateReport, error) {
	m.lastSingleDate = date
	m.lastSingleCat = category
	m.lastSingleOnlyUn = onlyUnresolved
	m.lastSingleLimit = limit
	if m.err != nil {
		return domain.SingleDateReport{}, m.err
	}
	return m.singleOut, nil
}

func newTestDispatcher() (*Dispatcher, *mockSettlement, *mockSearch, *mockReconcile, *mockSync, *mockReconReport) {
	settlement := &mockSettlement{
		unsettledOut:  service.UnsettledFundsOutput{AsOfWIB: "2026-12-16"},
		settlementOut: service.DailySettlementsOutput{StartDate: "2026-12-10", EndDate: "2026-12-16", TotalDays: 7},
	}
	search := &mockSearch{}
	reconcile := &mockReconcile{}
	syncSvc := &mockSync{
		res: domain.SyncResult{
			RunID:           77,
			StartDate:       "2026-12-15",
			EndDate:         "2026-12-16",
			PagesFetched:    2,
			RecordsUpserted: 350,
			LastPage:        2,
			Done:            false,
		},
	}
	reconReport := &mockReconReport{
		recentOut: domain.RecentSummaryReport{Mode: "recent_summary"},
		singleOut: domain.SingleDateReport{Mode: "single_date", TargetDate: "2026-12-15"},
	}

	nowWIB := time.Date(2026, 12, 16, 10, 0, 0, 0, clock.WIBLoc)
	reg := NewToolRegistry(ToolDeps{
		Settlement: settlement,
		Search:     search,
		Reconcile:  reconcile,
		Sync:       syncSvc,
		ReconRepo:  reconReport,
		Clock:      fixedClock{now: nowWIB},
	})
	return NewDispatcher(reg), settlement, search, reconcile, syncSvc, reconReport
}

func TestDispatcherProtocolMethodsAndBatch(t *testing.T) {
	d, _, _, _, _, _ := newTestDispatcher()
	ctx := context.Background()

	t.Run("initialize", func(t *testing.T) {
		raw, notif := d.HandlePayload(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`))
		if notif {
			t.Fatal("expected non-notification response")
		}
		var resp struct {
			JSONRPC string         `json:"jsonrpc"`
			ID      int            `json:"id"`
			Result  map[string]any `json:"result"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if resp.Result["protocolVersion"] != ProtocolVersion {
			t.Fatalf("protocolVersion = %v, want %s", resp.Result["protocolVersion"], ProtocolVersion)
		}
		info := resp.Result["serverInfo"].(map[string]any)
		if info["name"] != ServerName || info["version"] != ServerVersion {
			t.Fatalf("unexpected serverInfo: %+v", info)
		}
	})

	t.Run("ping", func(t *testing.T) {
		raw, notif := d.HandlePayload(ctx, []byte(`{"jsonrpc":"2.0","id":"abc","method":"ping"}`))
		if notif {
			t.Fatal("expected non-notification response")
		}
		var resp map[string]any
		if err := json.Unmarshal(raw, &resp); err != nil {
			t.Fatal(err)
		}
		if resp["id"] != "abc" {
			t.Fatalf("id = %v, want abc", resp["id"])
		}
	})

	t.Run("notification only returns 202 semantics", func(t *testing.T) {
		raw, notif := d.HandlePayload(ctx, []byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
		if !notif || raw != nil {
			t.Fatalf("expected notification-only nil response, got notif=%v raw=%s", notif, string(raw))
		}
	})

	t.Run("tools/list registers all 6 tools", func(t *testing.T) {
		raw, notif := d.HandlePayload(ctx, []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`))
		if notif {
			t.Fatal("expected response")
		}
		var resp struct {
			Result struct {
				Tools []ToolDefinition `json:"tools"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			t.Fatal(err)
		}
		if len(resp.Result.Tools) != 6 {
			t.Fatalf("tools len = %d, want 6", len(resp.Result.Tools))
		}
		wantNames := []string{
			"get_daily_settlements",
			"get_reconciliation_report",
			"get_unsettled_funds",
			"run_reconciliation",
			"search_transaction",
			"sync_transactions",
		}
		for i, want := range wantNames {
			if resp.Result.Tools[i].Name != want {
				t.Fatalf("tool[%d].Name = %s, want %s", i, resp.Result.Tools[i].Name, want)
			}
		}
	})

	t.Run("batch mixes notification and requests", func(t *testing.T) {
		payload := `[
			{"jsonrpc":"2.0","method":"notifications/initialized"},
			{"jsonrpc":"2.0","id":10,"method":"ping"},
			{"jsonrpc":"2.0","id":11,"method":"unknown/method"}
		]`
		raw, notif := d.HandlePayload(ctx, []byte(payload))
		if notif {
			t.Fatal("expected batch response array")
		}
		var batch []rpcResponse
		if err := json.Unmarshal(raw, &batch); err != nil {
			t.Fatal(err)
		}
		if len(batch) != 2 {
			t.Fatalf("batch len = %d, want 2", len(batch))
		}
		if batch[1].Error == nil || batch[1].Error.Code != codeMethodNotFound {
			t.Fatalf("expected -32601, got %+v", batch[1].Error)
		}
	})

	t.Run("parse error and empty batch and unknown tool", func(t *testing.T) {
		raw, _ := d.HandlePayload(ctx, []byte(`{invalid`))
		var r1 rpcResponse
		_ = json.Unmarshal(raw, &r1)
		if r1.Error == nil || r1.Error.Code != codeParseError {
			t.Fatalf("expected -32700, got %+v", r1.Error)
		}

		raw, _ = d.HandlePayload(ctx, []byte(`[]`))
		var r2 rpcResponse
		_ = json.Unmarshal(raw, &r2)
		if r2.Error == nil || r2.Error.Code != codeInvalidRequest {
			t.Fatalf("expected -32600, got %+v", r2.Error)
		}

		raw, _ = d.HandlePayload(ctx, []byte(`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"does_not_exist","arguments":{}}}`))
		var r3 rpcResponse
		_ = json.Unmarshal(raw, &r3)
		if r3.Error == nil || r3.Error.Code != codeInvalidParams {
			t.Fatalf("expected -32602, got %+v", r3.Error)
		}
	})
}

func TestToolsCallAllSixToolsAndValidation(t *testing.T) {
	d, settlement, search, reconcile, syncSvc, reconReport := newTestDispatcher()
	ctx := context.Background()

	call := func(name string, args map[string]any) ToolCallResult {
		t.Helper()
		payload, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      name,
				"arguments": args,
			},
		})
		raw, _ := d.HandlePayload(ctx, payload)
		var resp struct {
			Result ToolCallResult `json:"result"`
			Error  *rpcError      `json:"error"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			t.Fatalf("unmarshal %s: %v", name, err)
		}
		if resp.Error != nil {
			t.Fatalf("unexpected rpc error for %s: %+v", name, resp.Error)
		}
		return resp.Result
	}

	// 1. get_daily_settlements
	res := call("get_daily_settlements", map[string]any{"days": 14})
	if res.IsError || settlement.lastSettlementIn.Days != 14 {
		t.Fatalf("get_daily_settlements failed: isErr=%v days=%d", res.IsError, settlement.lastSettlementIn.Days)
	}
	res = call("get_daily_settlements", map[string]any{"days": 1.5})
	if !res.IsError || !strings.Contains(res.Content[0].Text, "integer") {
		t.Fatalf("expected float rejection, got %+v", res)
	}

	// 2. get_unsettled_funds
	res = call("get_unsettled_funds", map[string]any{"min_age_business_days": 3, "sample_limit": 5})
	if res.IsError || settlement.lastUnsettledIn.SampleLimit != 5 || !settlement.lastUnsettledIn.IncludeSamples {
		t.Fatalf("get_unsettled_funds unexpected: %+v / %+v", res, settlement.lastUnsettledIn)
	}

	// 3. get_reconciliation_report (recent_summary default only_unresolved=true, single_date default only_unresolved=false)
	res = call("get_reconciliation_report", map[string]any{"days": 5, "category": "CRITICAL"})
	if res.IsError || !reconReport.lastFilter.OnlyUnresolved || reconReport.lastFilter.Category != "CRITICAL" {
		t.Fatalf("recent_summary unexpected: %+v / %+v", res, reconReport.lastFilter)
	}
	res = call("get_reconciliation_report", map[string]any{"date": "2026-12-15"})
	if res.IsError || reconReport.lastSingleOnlyUn || reconReport.lastSingleDate != "2026-12-15" {
		t.Fatalf("single_date unexpected: %+v / onlyUnresolved=%v", res, reconReport.lastSingleOnlyUn)
	}
	res = call("get_reconciliation_report", map[string]any{"date": "2026-02-30"})
	if !res.IsError {
		t.Fatal("expected error for invalid calendar date 2026-02-30")
	}

	// 4. search_transaction (single query returns direct object, queries returns {total, results})
	search.items = []service.SearchTransactionItem{{Query: "INV001", Diagnosis: "MATCHED"}}
	res = call("search_transaction", map[string]any{"query": "INV001", "live_check": true})
	if res.IsError || !search.lastLiveCheck {
		t.Fatalf("search_transaction single failed: %+v", res)
	}
	scSingle := res.StructuredContent.(map[string]any)
	if scSingle["diagnosis"] != "MATCHED" {
		t.Fatalf("expected direct item object for single query, got %+v", scSingle)
	}

	search.items = []service.SearchTransactionItem{
		{Query: "INV001", Diagnosis: "MATCHED"},
		{Query: "INV002", Diagnosis: "NOT_FOUND_IN_BOTH"},
	}
	res = call("search_transaction", map[string]any{"queries": []string{"INV001", "INV002"}})
	scBatch := res.StructuredContent.(map[string]any)
	if int(scBatch["total"].(float64)) != 2 {
		t.Fatalf("expected batch wrapper total=2, got %+v", scBatch)
	}
	res = call("search_transaction", map[string]any{"query": "ab"})
	if !res.IsError {
		t.Fatal("expected error for short query < 3 chars")
	}

	// 5. run_reconciliation (mutual exclusivity, by_invoice, date_range with notify=false)
	res = call("run_reconciliation", map[string]any{"invoice_id": "INV001", "date": "2026-12-15"})
	if !res.IsError {
		t.Fatal("expected error when mixing invoice_id and date")
	}
	res = call("run_reconciliation", map[string]any{"invoice_id": "INV001"})
	if res.IsError || len(reconcile.invoiceArgs) != 1 {
		t.Fatalf("run_reconciliation invoice_id failed: %+v", res)
	}
	res = call("run_reconciliation", map[string]any{"days": 3})
	if res.IsError || len(reconcile.dailyCalls) != 3 {
		t.Fatalf("run_reconciliation days=3 failed: %+v calls=%v", res, reconcile.dailyCalls)
	}
	for _, n := range reconcile.dailyNotify {
		if n {
			t.Fatal("expected notify=false for MCP run_reconciliation")
		}
	}

	// 6. sync_transactions
	res = call("sync_transactions", map[string]any{"days": 2, "start_page": 3, "max_pages": 10})
	if res.IsError {
		t.Fatalf("sync_transactions failed: %+v", res)
	}
	if syncSvc.lastOpts.StartFromPage == nil || *syncSvc.lastOpts.StartFromPage != 3 {
		t.Fatalf("expected StartFromPage=3, got %v", syncSvc.lastOpts.StartFromPage)
	}
	scSync := res.StructuredContent.(map[string]any)
	if scSync["ok"] != true || int(scSync["next_page"].(float64)) != 3 || int(scSync["runId"].(float64)) != 77 {
		t.Fatalf("unexpected sync structuredContent: %+v", scSync)
	}
	res = call("sync_transactions", map[string]any{"days": 9})
	if !res.IsError {
		t.Fatal("expected error when days > 7")
	}

	// Service error surfaces as IsError: true
	settlement.err = errors.New("db down")
	res = call("get_unsettled_funds", map[string]any{})
	if !res.IsError || !strings.Contains(res.Content[0].Text, "db down") {
		t.Fatalf("expected service error envelope, got %+v", res)
	}
}

func TestServeStdioRoundTrip(t *testing.T) {
	d, _, _, _, _, _ := newTestDispatcher()
	in := strings.NewReader(
		"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n" +
			"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n",
	)
	var out bytes.Buffer
	if err := ServeStdio(context.Background(), in, &out, d); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 response line (notification skipped), got %d: %q", len(lines), out.String())
	}
	if !strings.Contains(lines[0], `"id":1`) {
		t.Fatalf("unexpected stdio output line: %s", lines[0])
	}
}
