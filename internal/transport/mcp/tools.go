package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/ezmeterai/mcp-go/internal/service"
	"golang.org/x/sync/errgroup"
)

// ErrUnknownTool indicates a requested MCP tool name is not registered.
var ErrUnknownTool = errors.New("unknown tool")

// SettlementService defines the settlement operations used by MCP tools.
type SettlementService interface {
	GetUnsettledFunds(ctx context.Context, input service.UnsettledFundsInput) (service.UnsettledFundsOutput, error)
	GetDailySettlements(ctx context.Context, input service.DailySettlementsInput) (service.DailySettlementsOutput, error)
}

// SearchService defines the search operations used by MCP tools.
type SearchService interface {
	SearchTransactions(ctx context.Context, queriesArg []string, liveCheck bool) ([]service.SearchTransactionItem, error)
}

// ReconcileService defines the reconciliation operations used by MCP tools.
type ReconcileService interface {
	RunDailyReconciliation(ctx context.Context, targetDateArg string, notify bool) (domain.DailyReconciliationResult, error)
	ReconcileByInvoices(ctx context.Context, invoiceIDsArg []string) ([]domain.InvoiceReconciliationResult, error)
}

// SyncService defines the transaction sync operations used by MCP tools.
type SyncService interface {
	RunRollingSync(ctx context.Context, opts domain.SyncOptions) (domain.SyncResult, error)
}

// ReconReportReader defines the report query operations used by get_reconciliation_report.
type ReconReportReader interface {
	GetRecentSummaryReport(ctx context.Context, filter domain.ReconciliationReportFilter) (domain.RecentSummaryReport, error)
	GetSingleDateReport(ctx context.Context, date, category string, onlyUnresolved bool, limit int) (domain.SingleDateReport, error)
}

// ToolDeps bundles dependencies required by the 6 MCP tools.
type ToolDeps struct {
	Settlement SettlementService
	Search     SearchService
	Reconcile  ReconcileService
	Sync       SyncService
	ReconRepo  ReconReportReader
	Clock      clock.Clock
}

// ToolAnnotations communicates tool behavior hints per MCP 2025-03-26.
type ToolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

// ToolDefinition describes an MCP tool exposed by tools/list.
type ToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations ToolAnnotations `json:"annotations"`
}

// ContentBlock represents a single MCP content item.
type ContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// ToolCallResult matches the MCP tools/call result envelope.
type ToolCallResult struct {
	Content           []ContentBlock `json:"content"`
	StructuredContent any            `json:"structuredContent,omitempty"`
	IsError           bool           `json:"isError"`
}

type registeredTool struct {
	definition ToolDefinition
	handler    func(ctx context.Context, args map[string]any) (any, error)
}

// ToolRegistry holds the registered MCP tools in deterministic order.
type ToolRegistry struct {
	deps  ToolDeps
	order []string
	tools map[string]registeredTool
}

// NewToolRegistry creates a ToolRegistry wired with the 6 ezmeterai Flip reconciliation tools.
func NewToolRegistry(deps ToolDeps) *ToolRegistry {
	if deps.Clock == nil {
		deps.Clock = clock.RealClock{}
	}
	r := &ToolRegistry{
		deps:  deps,
		tools: make(map[string]registeredTool, 6),
	}

	r.register(ToolDefinition{
		Name:        "get_daily_settlements",
		Description: "Ringkasan harian dana yang SUDAH cair/settled dari Flip ke rekening ezmeterai (total transaksi, nominal transaksi, settlement_amount, settlement_fee, disbursement_count, dan breakdown per bank/channel) dalam rentang tanggal WIB.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"days": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"maximum":     90,
					"description": "Jumlah hari kalender ke belakang dari end_date (default 7, maks 90).",
				},
				"start_date": map[string]any{
					"type":        "string",
					"description": "Tanggal awal settlement WIB format YYYY-MM-DD.",
				},
				"end_date": map[string]any{
					"type":        "string",
					"description": "Tanggal akhir settlement WIB format YYYY-MM-DD (default hari ini WIB).",
				},
			},
			"additionalProperties": false,
		},
		Annotations: ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: false,
			IdempotentHint:  true,
			OpenWorldHint:   false,
		},
	}, r.handleGetDailySettlements)

	r.register(ToolDefinition{
		Name:        "get_reconciliation_report",
		Description: "Membaca hasil rekonsiliasi Flip vs ezmeterai dari database lokal. Tanpa 'date', mengembalikan mode recent_summary (ringkasan run terbaru + item selisih yang belum resolved). Dengan 'date' (YYYY-MM-DD WIB), mengembalikan mode single_date terpisah antara critical_items dan warning_items.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"date": map[string]any{
					"type":        "string",
					"description": "Tanggal rekonsiliasi WIB spesifik (YYYY-MM-DD) untuk mode single_date.",
				},
				"start_date": map[string]any{
					"type":        "string",
					"description": "Tanggal awal filter (YYYY-MM-DD) untuk mode recent_summary.",
				},
				"end_date": map[string]any{
					"type":        "string",
					"description": "Tanggal akhir filter (YYYY-MM-DD) untuk mode recent_summary.",
				},
				"days": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"maximum":     90,
					"description": "Jumlah run harian terbaru yang ditampilkan pada mode recent_summary (default 7, maks 90).",
				},
				"category": map[string]any{
					"type":        "string",
					"enum":        []string{"ALL", "CRITICAL", "SYS_ONLY_OR_NOT_SUCCESS_IN_PG", "PG_ONLY_OR_UNPAID_IN_SYS", "AMOUNT_MISMATCH"},
					"description": "Filter kategori/severity discrepancy (default ALL).",
				},
				"only_unresolved": map[string]any{
					"type":        "boolean",
					"description": "Tampilkan hanya item yang belum resolved (default true di recent_summary, false di single_date).",
				},
				"limit": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"maximum":     200,
					"description": "Maksimal item selisih yang dikembalikan (default 50, maks 200).",
				},
			},
			"additionalProperties": false,
		},
		Annotations: ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: false,
			IdempotentHint:  true,
			OpenWorldHint:   false,
		},
	}, r.handleGetReconciliationReport)

	r.register(ToolDefinition{
		Name:        "get_unsettled_funds",
		Description: "Menghitung total dana transaksi Flip yang sudah SUCCESSFUL tetapi belum settled (settlement_date IS NULL), beserta pemecahan per paid_date (dengan penanda is_late berdasarkan hari kerja Sen-Jum), per channel/bank, dan sampel transaksi tertua.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"min_age_days": map[string]any{
					"type":        "integer",
					"minimum":     0,
					"description": "Filter transaksi minimal berusia N hari kalender WIB (default 0).",
				},
				"min_age_business_days": map[string]any{
					"type":        "integer",
					"minimum":     0,
					"description": "Filter transaksi minimal berusia N hari kerja (Sen-Jum, skip Sabtu-Minggu).",
				},
				"include_samples": map[string]any{
					"type":        "boolean",
					"description": "Sertakan daftar sampel transaksi unsettled tertua (default true).",
				},
				"sample_limit": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"maximum":     100,
					"description": "Jumlah sampel transaksi unsettled yang dikembalikan (default 10, maks 100).",
				},
			},
			"additionalProperties": false,
		},
		Annotations: ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: false,
			IdempotentHint:  true,
			OpenWorldHint:   false,
		},
	}, r.handleGetUnsettledFunds)

	r.register(ToolDefinition{
		Name:        "run_reconciliation",
		Description: "Menjalankan rekonsiliasi Flip vs ezmeterai. Mode 1 (invoice_id / invoice_ids): memeriksa invoice spesifik ke DB + live Flip API dan otomatis me-resolve item terbuka bila sudah match/non-Flip/no-active-payment. Mode 2 (date / start_date+end_date / days): rekonsiliasi harian ulang (tanpa kirim notif WA). Mode 1 dan Mode 2 saling eksklusif.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"invoice_id": map[string]any{
					"type":        "string",
					"description": "Invoice ID tunggal (mis. INV...) untuk rekonsiliasi per invoice.",
				},
				"invoice_ids": map[string]any{
					"type":        "array",
					"items":       map[string]any{"type": "string"},
					"minItems":    1,
					"maxItems":    100,
					"description": "Daftar 1-100 Invoice ID untuk batch rekonsiliasi per invoice.",
				},
				"date": map[string]any{
					"type":        "string",
					"description": "Tanggal tunggal WIB (YYYY-MM-DD) untuk rekonsiliasi harian.",
				},
				"start_date": map[string]any{
					"type":        "string",
					"description": "Tanggal awal WIB (YYYY-MM-DD) untuk rentang rekonsiliasi harian (maks 14 hari).",
				},
				"end_date": map[string]any{
					"type":        "string",
					"description": "Tanggal akhir WIB (YYYY-MM-DD) untuk rentang rekonsiliasi harian (default kemarin WIB).",
				},
				"days": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"maximum":     14,
					"description": "Jumlah hari mundur berakhir kemarin WIB (default 7, maks 14).",
				},
			},
			"additionalProperties": false,
		},
		Annotations: ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: false,
			IdempotentHint:  true,
			OpenWorldHint:   true,
		},
	}, r.handleRunReconciliation)

	r.register(ToolDefinition{
		Name:        "search_transaction",
		Description: "Mencari 1 sampai 25 transaksi sekaligus berdasarkan invoice_id, Flip payment id (PGPWF...), link_id, atau transaction_reference_number di mirror Flip & database ezmeterai dengan cross-fill 2 arah, evaluasi 12 status diagnosis, dan opsional live_check langsung ke Flip API.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"query": map[string]any{
					"type":        "string",
					"minLength":   3,
					"description": "Identifier transaksi tunggal (min 3 karakter).",
				},
				"queries": map[string]any{
					"type":        "array",
					"items":       map[string]any{"type": "string", "minLength": 3},
					"minItems":    1,
					"maxItems":    25,
					"description": "Daftar 1-25 identifier transaksi untuk batch search.",
				},
				"live_check": map[string]any{
					"type":        "boolean",
					"description": "Jika true, lakukan pengecekan langsung ke Flip API per link_id (default false).",
				},
			},
			"additionalProperties": false,
		},
		Annotations: ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: false,
			IdempotentHint:  true,
			OpenWorldHint:   true,
		},
	}, r.handleSearchTransaction)

	r.register(ToolDefinition{
		Name:        "sync_transactions",
		Description: "Menarik data transaksi terbaru dari Flip API (/v3/pwf/payment) ke mirror database flip_recon. Mendukung rentang hari (maks 7 hari), resume otomatis dari run partial, atau paginasi manual via start_page & max_pages.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"days": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"maximum":     7,
					"description": "Jumlah hari kalender ke belakang dari end_date (default 2, maks 7).",
				},
				"start_date": map[string]any{
					"type":        "string",
					"description": "Tanggal awal sinkronisasi WIB (YYYY-MM-DD).",
				},
				"end_date": map[string]any{
					"type":        "string",
					"description": "Tanggal akhir sinkronisasi WIB (YYYY-MM-DD, default hari ini WIB).",
				},
				"start_page": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"description": "Mulai sinkronisasi dari halaman tertentu (>= 1).",
				},
				"max_pages": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"maximum":     100,
					"description": "Batas maksimum halaman yang ditarik per pemanggilan (default 40, maks 100).",
				},
			},
			"additionalProperties": false,
		},
		Annotations: ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: false,
			IdempotentHint:  true,
			OpenWorldHint:   true,
		},
	}, r.handleSyncTransactions)

	return r
}

func (r *ToolRegistry) register(def ToolDefinition, fn func(ctx context.Context, args map[string]any) (any, error)) {
	r.order = append(r.order, def.Name)
	r.tools[def.Name] = registeredTool{
		definition: def,
		handler:    fn,
	}
}

// Definitions returns the ordered list of all MCP tool definitions.
func (r *ToolRegistry) Definitions() []ToolDefinition {
	defs := make([]ToolDefinition, 0, len(r.order))
	for _, name := range r.order {
		defs = append(defs, r.tools[name].definition)
	}
	return defs
}

// ToolNames returns the ordered list of registered tool names.
func (r *ToolRegistry) ToolNames() []string {
	names := make([]string, len(r.order))
	copy(names, r.order)
	return names
}

// Call executes the named MCP tool and formats its ToolCallResult envelope.
func (r *ToolRegistry) Call(ctx context.Context, name string, args map[string]any) (ToolCallResult, error) {
	tool, ok := r.tools[name]
	if !ok {
		return ToolCallResult{}, fmt.Errorf("%w: %s", ErrUnknownTool, name)
	}

	out, err := tool.handler(ctx, args)
	if err != nil {
		return ToolCallResult{
			Content: []ContentBlock{{Type: "text", Text: err.Error()}},
			IsError: true,
		}, nil
	}

	encoded, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return ToolCallResult{
			Content: []ContentBlock{{Type: "text", Text: fmt.Sprintf("marshal tool result: %v", err)}},
			IsError: true,
		}, nil
	}

	return ToolCallResult{
		Content:           []ContentBlock{{Type: "text", Text: string(encoded)}},
		StructuredContent: out,
		IsError:           false,
	}, nil
}

func (r *ToolRegistry) handleGetDailySettlements(ctx context.Context, args map[string]any) (any, error) {
	days, err := parseOptionalInt(args, "days", 7, 1, 90)
	if err != nil {
		return nil, err
	}
	startDate, err := parseOptionalYMDDate(args, "start_date")
	if err != nil {
		return nil, err
	}
	endDate, err := parseOptionalYMDDate(args, "end_date")
	if err != nil {
		return nil, err
	}
	return r.deps.Settlement.GetDailySettlements(ctx, service.DailySettlementsInput{
		Days:      days,
		StartDate: startDate,
		EndDate:   endDate,
	})
}

func (r *ToolRegistry) handleGetReconciliationReport(ctx context.Context, args map[string]any) (any, error) {
	date, err := parseOptionalYMDDate(args, "date")
	if err != nil {
		return nil, err
	}
	startDate, err := parseOptionalYMDDate(args, "start_date")
	if err != nil {
		return nil, err
	}
	endDate, err := parseOptionalYMDDate(args, "end_date")
	if err != nil {
		return nil, err
	}
	days, err := parseOptionalInt(args, "days", 7, 1, 90)
	if err != nil {
		return nil, err
	}
	category, err := parseCategory(args)
	if err != nil {
		return nil, err
	}
	onlyUnresolvedPtr, err := parseOptionalBoolPtr(args, "only_unresolved")
	if err != nil {
		return nil, err
	}
	limit, err := parseOptionalInt(args, "limit", 50, 1, 200)
	if err != nil {
		return nil, err
	}

	if date != nil {
		onlyUnresolved := false
		if onlyUnresolvedPtr != nil {
			onlyUnresolved = *onlyUnresolvedPtr
		}
		return r.deps.ReconRepo.GetSingleDateReport(ctx, *date, category, onlyUnresolved, limit)
	}

	if startDate != nil && endDate != nil && *startDate > *endDate {
		return nil, fmt.Errorf("start_date (%s) cannot be greater than end_date (%s)", *startDate, *endDate)
	}
	onlyUnresolved := true
	if onlyUnresolvedPtr != nil {
		onlyUnresolved = *onlyUnresolvedPtr
	}
	return r.deps.ReconRepo.GetRecentSummaryReport(ctx, domain.ReconciliationReportFilter{
		StartDate:      startDate,
		EndDate:        endDate,
		Days:           days,
		Category:       category,
		OnlyUnresolved: onlyUnresolved,
		Limit:          limit,
	})
}

func (r *ToolRegistry) handleGetUnsettledFunds(ctx context.Context, args map[string]any) (any, error) {
	minAgeDays, err := parseOptionalInt(args, "min_age_days", 0, 0, 0)
	if err != nil {
		return nil, err
	}
	minAgeBizDays, err := parseOptionalIntPtr(args, "min_age_business_days", 0, 0)
	if err != nil {
		return nil, err
	}
	includeSamples, err := parseOptionalBool(args, "include_samples", true)
	if err != nil {
		return nil, err
	}
	sampleLimit, err := parseOptionalInt(args, "sample_limit", 10, 1, 100)
	if err != nil {
		return nil, err
	}
	return r.deps.Settlement.GetUnsettledFunds(ctx, service.UnsettledFundsInput{
		MinAgeDays:         minAgeDays,
		MinAgeBusinessDays: minAgeBizDays,
		IncludeSamples:     includeSamples,
		SampleLimit:        sampleLimit,
	})
}

func (r *ToolRegistry) handleRunReconciliation(ctx context.Context, args map[string]any) (any, error) {
	invoiceID, err := parseOptionalString(args, "invoice_id")
	if err != nil {
		return nil, err
	}
	invoiceIDsRaw, hasInvoiceIDsArray, err := parseOptionalStringSlice(args, "invoice_ids")
	if err != nil {
		return nil, err
	}
	date, err := parseOptionalYMDDate(args, "date")
	if err != nil {
		return nil, err
	}
	startDate, err := parseOptionalYMDDate(args, "start_date")
	if err != nil {
		return nil, err
	}
	endDate, err := parseOptionalYMDDate(args, "end_date")
	if err != nil {
		return nil, err
	}
	daysPtr, err := parseOptionalIntPtr(args, "days", 1, 14)
	if err != nil {
		return nil, err
	}

	hasInvoiceMode := invoiceID != "" || hasInvoiceIDsArray
	hasDateMode := date != nil || startDate != nil || endDate != nil || daysPtr != nil
	if hasInvoiceMode && hasDateMode {
		return nil, errors.New("Parameter invoice_id/invoice_ids tidak dapat digabung dengan date/start_date/end_date/days.")
	}

	if hasInvoiceMode {
		var combined []string
		seen := make(map[string]struct{})
		addInv := func(s string) {
			s = strings.TrimSpace(s)
			if s == "" {
				return
			}
			if _, ok := seen[s]; !ok {
				seen[s] = struct{}{}
				combined = append(combined, s)
			}
		}
		if invoiceID != "" {
			addInv(invoiceID)
		}
		for _, item := range invoiceIDsRaw {
			addInv(item)
		}
		if len(combined) == 0 {
			return nil, errors.New("invoice_id atau invoice_ids tidak boleh kosong.")
		}
		if len(combined) > 100 {
			return nil, errors.New("Maksimal 100 invoice per panggilan run_reconciliation.")
		}

		results, err := r.deps.Reconcile.ReconcileByInvoices(ctx, combined)
		if err != nil {
			return nil, err
		}
		if invoiceID != "" && !hasInvoiceIDsArray && len(results) == 1 {
			return results[0], nil
		}
		return map[string]any{
			"mode":    "by_invoice",
			"total":   len(results),
			"results": results,
		}, nil
	}

	// Mode 2: date or date range / days (notify is ALWAYS false via MCP).
	todayWIB := clock.TodayWIBFrom(r.deps.Clock.Now())
	yesterdayWIB, err := clock.AddDaysWIB(todayWIB, -1)
	if err != nil {
		return nil, err
	}

	var targetDates []string
	var rangeStart, rangeEnd string

	if date != nil {
		if startDate != nil || endDate != nil || daysPtr != nil {
			return nil, errors.New("Parameter 'date' tidak dapat digabung dengan 'start_date', 'end_date', atau 'days'.")
		}
		targetDates = []string{*date}
		rangeStart = *date
		rangeEnd = *date
	} else if startDate != nil || endDate != nil {
		if daysPtr != nil {
			return nil, errors.New("Parameter 'days' tidak dapat digabung dengan 'start_date' atau 'end_date'.")
		}
		if endDate != nil {
			rangeEnd = *endDate
		} else {
			rangeEnd = yesterdayWIB
		}
		if startDate != nil {
			rangeStart = *startDate
		} else {
			rangeStart = rangeEnd
		}
		if rangeStart > rangeEnd {
			return nil, fmt.Errorf("start_date (%s) cannot be greater than end_date (%s)", rangeStart, rangeEnd)
		}
		spanDays, err := clock.DaysBetweenWIB(rangeStart, rangeEnd)
		if err != nil {
			return nil, err
		}
		if spanDays+1 > 14 {
			return nil, errors.New("Rentang maksimal run_reconciliation adalah 14 hari.")
		}
		targetDates, err = buildDateRangeWIB(rangeStart, rangeEnd)
		if err != nil {
			return nil, err
		}
	} else {
		days := 7
		if daysPtr != nil {
			days = *daysPtr
		}
		rangeEnd = yesterdayWIB
		rangeStart, err = clock.AddDaysWIB(rangeEnd, -(days - 1))
		if err != nil {
			return nil, err
		}
		targetDates, err = buildDateRangeWIB(rangeStart, rangeEnd)
		if err != nil {
			return nil, err
		}
	}

	results := make([]domain.DailyReconciliationResult, len(targetDates))
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(2)
	for i, d := range targetDates {
		i, d := i, d
		g.Go(func() error {
			res, rErr := r.deps.Reconcile.RunDailyReconciliation(gCtx, d, false)
			if rErr != nil {
				return rErr
			}
			results[i] = res
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	if date != nil && len(results) == 1 {
		return results[0], nil
	}
	return map[string]any{
		"mode":       "date_range",
		"start_date": rangeStart,
		"end_date":   rangeEnd,
		"total_days": len(results),
		"results":    results,
	}, nil
}

func (r *ToolRegistry) handleSearchTransaction(ctx context.Context, args map[string]any) (any, error) {
	singleQuery, err := parseOptionalString(args, "query")
	if err != nil {
		return nil, err
	}
	queriesArray, hasQueriesArray, err := parseOptionalStringSlice(args, "queries")
	if err != nil {
		return nil, err
	}
	liveCheck, err := parseOptionalBool(args, "live_check", false)
	if err != nil {
		return nil, err
	}

	var combined []string
	seen := make(map[string]struct{})
	addQuery := func(q string) error {
		q = strings.TrimSpace(q)
		if q == "" {
			return nil
		}
		if len(q) < 3 {
			return fmt.Errorf("Query %q terlalu pendek (minimal 3 karakter).", q)
		}
		if _, ok := seen[q]; !ok {
			seen[q] = struct{}{}
			combined = append(combined, q)
		}
		return nil
	}

	if singleQuery != "" {
		if err := addQuery(singleQuery); err != nil {
			return nil, err
		}
	}
	for _, q := range queriesArray {
		if err := addQuery(q); err != nil {
			return nil, err
		}
	}

	if len(combined) == 0 {
		return nil, errors.New("Isi parameter 'query' atau 'queries' (min 1, min 3 karakter).")
	}
	if len(combined) > 25 {
		return nil, errors.New("Maksimal 25 transaksi per panggilan search_transaction.")
	}

	items, err := r.deps.Search.SearchTransactions(ctx, combined, liveCheck)
	if err != nil {
		return nil, err
	}
	if singleQuery != "" && !hasQueriesArray && len(items) == 1 {
		return items[0], nil
	}
	return map[string]any{
		"total":   len(items),
		"results": items,
	}, nil
}

func (r *ToolRegistry) handleSyncTransactions(ctx context.Context, args map[string]any) (any, error) {
	days, err := parseOptionalInt(args, "days", 2, 1, 7)
	if err != nil {
		return nil, err
	}
	startDatePtr, err := parseOptionalYMDDate(args, "start_date")
	if err != nil {
		return nil, err
	}
	endDatePtr, err := parseOptionalYMDDate(args, "end_date")
	if err != nil {
		return nil, err
	}
	startPagePtr, err := parseOptionalIntPtr(args, "start_page", 1, 0)
	if err != nil {
		return nil, err
	}
	maxPages, err := parseOptionalInt(args, "max_pages", 40, 1, 100)
	if err != nil {
		return nil, err
	}

	todayWIB := clock.TodayWIBFrom(r.deps.Clock.Now())
	endDate := todayWIB
	if endDatePtr != nil {
		endDate = *endDatePtr
	}
	var startDate string
	if startDatePtr != nil {
		startDate = *startDatePtr
	} else {
		startDate, err = clock.AddDaysWIB(endDate, -(days - 1))
		if err != nil {
			return nil, err
		}
	}

	if startDate > endDate {
		return nil, fmt.Errorf("start_date (%s) cannot be greater than end_date (%s)", startDate, endDate)
	}
	spanDays, err := clock.DaysBetweenWIB(startDate, endDate)
	if err != nil {
		return nil, err
	}
	if spanDays+1 > 7 {
		return nil, errors.New("Rentang maksimal per panggilan sync_transactions adalah 7 hari.")
	}

	maxPagesCopy := maxPages
	res, err := r.deps.Sync.RunRollingSync(ctx, domain.SyncOptions{
		StartDate:     &startDate,
		EndDate:       &endDate,
		StartFromPage: startPagePtr,
		MaxPages:      &maxPagesCopy,
	})
	if err != nil {
		return nil, err
	}

	var nextPage *int
	if !res.Done {
		np := res.LastPage + 1
		if np < 1 {
			np = 1
		}
		nextPage = &np
	}

	return struct {
		OK       bool `json:"ok"`
		NextPage *int `json:"next_page"`
		domain.SyncResult
	}{
		OK:         true,
		NextPage:   nextPage,
		SyncResult: res,
	}, nil
}

func buildDateRangeWIB(startDate, endDate string) ([]string, error) {
	var dates []string
	cursor := startDate
	for guard := 0; cursor <= endDate && guard < 31; guard++ {
		dates = append(dates, cursor)
		next, err := clock.AddDaysWIB(cursor, 1)
		if err != nil {
			return nil, err
		}
		cursor = next
	}
	return dates, nil
}
