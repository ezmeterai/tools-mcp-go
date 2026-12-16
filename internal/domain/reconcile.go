package domain

// DiscrepancyCategory classifies reconciliation mismatches.
type DiscrepancyCategory string

const (
	CategoryPGOnlyOrUnpaidInSys    DiscrepancyCategory = "PG_ONLY_OR_UNPAID_IN_SYS"
	CategorySysOnlyOrNotSuccessPG  DiscrepancyCategory = "SYS_ONLY_OR_NOT_SUCCESS_IN_PG"
	CategoryAmountMismatch         DiscrepancyCategory = "AMOUNT_MISMATCH"
)

// DiscrepancySeverity classifies urgency of a reconciliation item.
type DiscrepancySeverity string

const (
	SeverityCritical DiscrepancySeverity = "CRITICAL"
	SeverityWarning  DiscrepancySeverity = "WARNING"
)

// RunStatus represents overall reconciliation run status.
type RunStatus string

const (
	RunStatusMatched  RunStatus = "MATCHED"
	RunStatusMismatch RunStatus = "MISMATCH"
	RunStatusError    RunStatus = "ERROR"
)

// ReconciliationRun maps to a row in reconciliation_runs.
type ReconciliationRun struct {
	ID                  int64   `db:"id" json:"id"`
	TargetDate          string  `db:"target_date" json:"target_date"`
	PGSuccessCount      int     `db:"pg_success_count" json:"pg_success_count"`
	PGSuccessAmount     int64   `db:"pg_success_amount" json:"pg_success_amount"`
	SysPaidCount        int     `db:"sys_paid_count" json:"sys_paid_count"`
	SysPaidAmount       int64   `db:"sys_paid_amount" json:"sys_paid_amount"`
	MatchedCount        int     `db:"matched_count" json:"matched_count"`
	PGOnlyCount         int     `db:"pg_only_count" json:"pg_only_count"`
	SysOnlyCount        int     `db:"sys_only_count" json:"sys_only_count"`
	AmountMismatchCount int     `db:"amount_mismatch_count" json:"amount_mismatch_count"`
	Status              string  `db:"status" json:"status"`
	SummaryJSON         *string `db:"summary_json" json:"summary_json,omitempty"`
	NotifiedAt          *string `db:"notified_at" json:"notified_at,omitempty"`
	CreatedAt           string  `db:"created_at" json:"created_at,omitempty"`
	UpdatedAt           string  `db:"updated_at" json:"updated_at"`
}

// ReconciliationItem maps to a row in reconciliation_items.
type ReconciliationItem struct {
	ID          int64   `db:"id" json:"id"`
	RunID       int64   `db:"run_id" json:"run_id,omitempty"`
	TargetDate  string  `db:"target_date" json:"target_date,omitempty"`
	Category    string  `db:"category" json:"category"`
	Severity    string  `db:"severity" json:"severity"`
	ActionNote  *string `db:"action_note" json:"action_note"`
	PGID        *string `db:"pg_id" json:"pg_id"`
	LinkID      *string `db:"link_id" json:"link_id"`
	ReferenceID *string `db:"reference_id" json:"reference_id"`
	OrderID     *int64  `db:"order_id" json:"order_id"`
	PGStatus    *string `db:"pg_status" json:"pg_status"`
	SysStatus   *string `db:"sys_status" json:"sys_status"`
	PGAmount    *int64  `db:"pg_amount" json:"pg_amount"`
	SysAmount   *int64  `db:"sys_amount" json:"sys_amount"`
	CompletedAt *string `db:"completed_at" json:"completed_at"`
	PaidAt      *string `db:"paid_at" json:"paid_at"`
	Resolved    bool    `db:"resolved" json:"resolved"`
	CreatedAt   string  `db:"created_at" json:"created_at,omitempty"`
}

// ReconciliationItemInput is the input payload for persisting a reconciliation discrepancy.
type ReconciliationItemInput struct {
	Category    DiscrepancyCategory
	Severity    DiscrepancySeverity
	ActionNote  string
	PGID        *string
	LinkID      *string
	ReferenceID *string
	OrderID     *int64
	PGStatus    *string
	SysStatus   *string
	PGAmount    *int64
	SysAmount   *int64
	CompletedAt *string
	PaidAt      *string
}

// ReconciliationSummaryInput holds daily summary totals to persist in reconciliation_runs.
type ReconciliationSummaryInput struct {
	TargetDate          string
	PGSuccessCount      int
	PGSuccessAmount     int64
	SysPaidCount        int
	SysPaidAmount       int64
	MatchedCount        int
	PGOnlyCount         int
	SysOnlyCount        int
	AmountMismatchCount int
	Status              RunStatus
	SummaryJSON         map[string]any
	NotifiedAt          *string
}

// ResolveResult reports how many open reconciliation items were resolved and for which dates.
type ResolveResult struct {
	ResolvedCount int      `json:"resolved_count"`
	AffectedDates []string `json:"affected_dates"`
}

// DailyReconciliationResult mirrors the return structure of runDailyReconciliation.
type DailyReconciliationResult struct {
	RunID               int64     `json:"runId"`
	Notified            bool      `json:"notified,omitempty"`
	TargetDate          string    `json:"targetDate"`
	PGSuccessCount      int       `json:"pgSuccessCount"`
	PGSuccessAmount     int64     `json:"pgSuccessAmount"`
	SysPaidCount        int       `json:"sysPaidCount"`
	SysPaidAmount       int64     `json:"sysPaidAmount"`
	MatchedCount        int       `json:"matchedCount"`
	PGOnlyCount         int       `json:"pgOnlyCount"`
	SysOnlyCount        int       `json:"sysOnlyCount"`
	AmountMismatchCount int       `json:"amountMismatchCount"`
	Status              RunStatus `json:"status"`
	DiscrepanciesCount  int       `json:"discrepanciesCount"`
}

// ReconFlipSummary is the compact Flip summary embedded inside InvoiceReconciliationResult.
type ReconFlipSummary struct {
	ID               string  `json:"id"`
	LinkID           string  `json:"link_id"`
	ReferenceID      *string `json:"reference_id"`
	Status           string  `json:"status"`
	Amount           int64   `json:"amount"`
	CompletedAt      *string `json:"completed_at"`
	SettlementStatus *string `json:"settlement_status"`
	SettlementDate   *string `json:"settlement_date"`
}

// ReconSysSummary is the compact system summary embedded inside InvoiceReconciliationResult.
type ReconSysSummary struct {
	OrderID     int64   `json:"order_id"`
	InvoiceID   string  `json:"invoice_id"`
	OrderStatus string  `json:"order_status"`
	Provider    *string `json:"provider"`
	Total       int64   `json:"total"`
	LinkID      *string `json:"link_id"`
	Reference   *string `json:"reference"`
	PaidAtWIB   *string `json:"paid_at_wib"`
}

// InvoiceReconciliationResult represents the per-invoice reconciliation output.
type InvoiceReconciliationResult struct {
	InvoiceID             string               `json:"invoice_id"`
	Status                string               `json:"status"`
	Provider              *string              `json:"provider,omitempty"`
	Note                  string               `json:"note,omitempty"`
	Category              *DiscrepancyCategory `json:"category,omitempty"`
	Severity              *DiscrepancySeverity `json:"severity,omitempty"`
	ActionNote            string               `json:"action_note,omitempty"`
	ResolvedItemsCount    *int                 `json:"resolved_items_count,omitempty"`
	AffectedDates         []string             `json:"affected_dates,omitempty"`
	UpdatedOpenItemsCount *int64               `json:"updated_open_items_count,omitempty"`
	LiveChecked           bool                 `json:"live_checked"`
	LiveError             string               `json:"live_error,omitempty"`
	Flip                  *ReconFlipSummary    `json:"flip"`
	System                *ReconSysSummary     `json:"system"`
}

// ReconciliationReportFilter specifies filters for get_reconciliation_report.
type ReconciliationReportFilter struct {
	Date           *string
	StartDate      *string
	EndDate        *string
	Days           int
	Category       string
	OnlyUnresolved bool
	Limit          int
}

// UnresolvedSummary aggregates open discrepancy counts and amounts.
type UnresolvedSummary struct {
	TotalCount       int64 `db:"total_count" json:"total_count"`
	CriticalCount    int64 `db:"critical_count" json:"critical_count"`
	WarningCount     int64 `db:"warning_count" json:"warning_count"`
	TotalPGAmount    int64 `db:"total_pg_amount_idr" json:"total_pg_amount_idr"`
	TotalSysAmount   int64 `db:"total_sys_amount_idr" json:"total_sys_amount_idr"`
}

// RecentSummaryReport is returned by get_reconciliation_report when date is omitted.
type RecentSummaryReport struct {
	Mode              string               `json:"mode"`
	Filter            map[string]any       `json:"filter"`
	UnresolvedSummary UnresolvedSummary    `json:"unresolved_summary"`
	Runs              []ReconciliationRun  `json:"runs"`
	UnresolvedItems   []ReconciliationItem `json:"unresolved_items"`
}

// SingleDateReport is returned by get_reconciliation_report when date is provided.
type SingleDateReport struct {
	Mode                  string               `json:"mode"`
	TargetDate            string               `json:"target_date"`
	Run                   *ReconciliationRun   `json:"run"`
	DiscrepanciesReturned int                  `json:"discrepancies_returned"`
	CriticalItems         []ReconciliationItem `json:"critical_items"`
	WarningItems          []ReconciliationItem `json:"warning_items"`
}
