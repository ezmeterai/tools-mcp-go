package recon

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/jmoiron/sqlx"
)

// ResolveByInvoiceParams configures ResolveReconciliationItemsByInvoice.
type ResolveByInvoiceParams struct {
	InvoiceID        string
	PGID             *string
	OrderID          *int64
	Note             string
	IncrementMatched bool
}

// UpdateOpenItemsParams configures UpdateOpenReconciliationItemsByInvoice.
type UpdateOpenItemsParams struct {
	InvoiceID  string
	PGID       *string
	OrderID    *int64
	PGStatus   *string
	SysStatus  *string
	ActionNote string
}

// ReconciliationRepository defines persistence operations for reconciliation_runs and reconciliation_items.
type ReconciliationRepository interface {
	SaveReconciliationResult(ctx context.Context, summary domain.ReconciliationSummaryInput, items []domain.ReconciliationItemInput) (int64, error)
	ResolveReconciliationItemsByInvoice(ctx context.Context, params ResolveByInvoiceParams) (domain.ResolveResult, error)
	UpdateOpenReconciliationItemsByInvoice(ctx context.Context, params UpdateOpenItemsParams) (int64, error)
	GetRecentSummaryReport(ctx context.Context, filter domain.ReconciliationReportFilter) (domain.RecentSummaryReport, error)
	GetSingleDateReport(ctx context.Context, date, category string, onlyUnresolved bool, limit int) (domain.SingleDateReport, error)
}

// MySQLReconciliationRepository implements ReconciliationRepository on MySQL 8.x.
type MySQLReconciliationRepository struct {
	db  *sqlx.DB
	now func() string
}

// NewReconciliationRepository creates a new MySQLReconciliationRepository.
func NewReconciliationRepository(db *sqlx.DB) *MySQLReconciliationRepository {
	return &MySQLReconciliationRepository{
		db:  db,
		now: clock.NowISOWIB,
	}
}

// SaveReconciliationResult atomically upserts reconciliation_runs and replaces all items for that run_id.
func (r *MySQLReconciliationRepository) SaveReconciliationResult(
	ctx context.Context,
	summary domain.ReconciliationSummaryInput,
	items []domain.ReconciliationItemInput,
) (int64, error) {
	now := r.now()
	summaryBytes, err := json.Marshal(summary.SummaryJSON)
	if err != nil {
		return 0, fmt.Errorf("marshal summary_json: %w", err)
	}

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin tx save reconciliation: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	upsertRunSQL := `INSERT INTO reconciliation_runs (
  target_date, pg_success_count, pg_success_amount,
  sys_paid_count, sys_paid_amount, matched_count,
  pg_only_count, sys_only_count, amount_mismatch_count,
  status, summary_json, notified_at, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) AS new
ON DUPLICATE KEY UPDATE
  id = LAST_INSERT_ID(reconciliation_runs.id),
  pg_success_count = new.pg_success_count,
  pg_success_amount = new.pg_success_amount,
  sys_paid_count = new.sys_paid_count,
  sys_paid_amount = new.sys_paid_amount,
  matched_count = new.matched_count,
  pg_only_count = new.pg_only_count,
  sys_only_count = new.sys_only_count,
  amount_mismatch_count = new.amount_mismatch_count,
  status = new.status,
  summary_json = new.summary_json,
  notified_at = COALESCE(new.notified_at, reconciliation_runs.notified_at),
  updated_at = new.updated_at`

	res, err := tx.ExecContext(ctx, upsertRunSQL,
		summary.TargetDate,
		summary.PGSuccessCount,
		summary.PGSuccessAmount,
		summary.SysPaidCount,
		summary.SysPaidAmount,
		summary.MatchedCount,
		summary.PGOnlyCount,
		summary.SysOnlyCount,
		summary.AmountMismatchCount,
		string(summary.Status),
		string(summaryBytes),
		clock.NormalizeMysqlDateTime(summary.NotifiedAt),
		now,
		now,
	)
	if err != nil {
		return 0, fmt.Errorf("upsert reconciliation_runs: %w", err)
	}

	runID, err := res.LastInsertId()
	if err != nil || runID <= 0 {
		if getErr := tx.GetContext(ctx, &runID, `SELECT id FROM reconciliation_runs WHERE target_date = ?`, summary.TargetDate); getErr != nil {
			return 0, fmt.Errorf("resolve reconciliation run id for %s: %w", summary.TargetDate, getErr)
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM reconciliation_items WHERE run_id = ?`, runID); err != nil {
		return 0, fmt.Errorf("delete old reconciliation_items: %w", err)
	}

	const chunkSize = 250
	for i := 0; i < len(items); i += chunkSize {
		end := i + chunkSize
		if end > len(items) {
			end = len(items)
		}
		chunk := items[i:end]

		var sb strings.Builder
		sb.WriteString(`INSERT INTO reconciliation_items (
  run_id, target_date, category, severity, action_note,
  pg_id, link_id, reference_id, order_id, pg_status, sys_status,
  pg_amount, sys_amount, completed_at, paid_at, resolved, created_at
) VALUES `)
		args := make([]any, 0, len(chunk)*17)
		for idx, it := range chunk {
			if idx > 0 {
				sb.WriteString(",")
			}
			sb.WriteString("(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")
			args = append(args,
				runID,
				summary.TargetDate,
				string(it.Category),
				string(it.Severity),
				it.ActionNote,
				it.PGID,
				it.LinkID,
				it.ReferenceID,
				it.OrderID,
				it.PGStatus,
				it.SysStatus,
				it.PGAmount,
				it.SysAmount,
				clock.NormalizeMysqlDateTime(it.CompletedAt),
				clock.NormalizeMysqlDateTime(it.PaidAt),
				0,
				now,
			)
		}
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return 0, fmt.Errorf("insert reconciliation_items chunk: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit save reconciliation: %w", err)
	}
	return runID, nil
}

// ResolveReconciliationItemsByInvoice resolves open items matching invoice/pg_id/order_id and recalculates run counters.
func (r *MySQLReconciliationRepository) ResolveReconciliationItemsByInvoice(
	ctx context.Context,
	params ResolveByInvoiceParams,
) (domain.ResolveResult, error) {
	orConds, bindVals := buildInvoiceMatchConds(params.InvoiceID, params.PGID, params.OrderID)

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return domain.ResolveResult{}, fmt.Errorf("begin tx resolve items: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	type openRow struct {
		ID         int64  `db:"id"`
		RunID      int64  `db:"run_id"`
		TargetDate string `db:"target_date"`
	}
	selectSQL := `SELECT id, run_id, DATE_FORMAT(target_date, '%Y-%m-%d') AS target_date
FROM reconciliation_items
WHERE resolved = 0 AND (` + strings.Join(orConds, " OR ") + `)`

	var openRows []openRow
	if err := tx.SelectContext(ctx, &openRows, selectSQL, bindVals...); err != nil {
		return domain.ResolveResult{}, fmt.Errorf("select open reconciliation_items: %w", err)
	}
	if len(openRows) == 0 {
		return domain.ResolveResult{ResolvedCount: 0, AffectedDates: []string{}}, nil
	}

	now := r.now()
	noteSuffix := ""
	if strings.TrimSpace(params.Note) != "" {
		noteSuffix = ": " + params.Note
	}
	tag := fmt.Sprintf("[RESOLVED via recon by invoice @ %s%s]", now, noteSuffix)

	ids := make([]int64, 0, len(openRows))
	type runInfo struct {
		targetDate string
		count      int
	}
	runCounts := make(map[int64]*runInfo)
	dateSet := make(map[string]struct{})

	for _, row := range openRows {
		ids = append(ids, row.ID)
		dateSet[row.TargetDate] = struct{}{}
		if info, ok := runCounts[row.RunID]; ok {
			info.count++
		} else {
			runCounts[row.RunID] = &runInfo{targetDate: row.TargetDate, count: 1}
		}
	}

	const chunkSize = 80
	for i := 0; i < len(ids); i += chunkSize {
		end := i + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		chunk := ids[i:end]
		updSQL, args, err := sqlx.In(
			`UPDATE reconciliation_items
SET resolved = 1,
    action_note = CASE
      WHEN action_note IS NULL OR action_note = '' THEN ?
      ELSE CONCAT(action_note, ' | ', ?)
    END
WHERE resolved = 0 AND id IN (?)`,
			tag, tag, chunk,
		)
		if err != nil {
			return domain.ResolveResult{}, err
		}
		updSQL = tx.Rebind(updSQL)
		if _, err := tx.ExecContext(ctx, updSQL, args...); err != nil {
			return domain.ResolveResult{}, fmt.Errorf("update resolved reconciliation_items: %w", err)
		}
	}

	updateRunSQL := `UPDATE reconciliation_runs
SET matched_count = matched_count + ?,
    pg_only_count = (
      SELECT COUNT(*) FROM reconciliation_items
      WHERE run_id = ? AND resolved = 0 AND category = 'PG_ONLY_OR_UNPAID_IN_SYS'
    ),
    sys_only_count = (
      SELECT COUNT(*) FROM reconciliation_items
      WHERE run_id = ? AND resolved = 0 AND category = 'SYS_ONLY_OR_NOT_SUCCESS_IN_PG'
    ),
    amount_mismatch_count = (
      SELECT COUNT(*) FROM reconciliation_items
      WHERE run_id = ? AND resolved = 0 AND category = 'AMOUNT_MISMATCH'
    ),
    status = CASE
      WHEN EXISTS (
        SELECT 1 FROM reconciliation_items
        WHERE run_id = ? AND resolved = 0
          AND category IN ('PG_ONLY_OR_UNPAID_IN_SYS', 'SYS_ONLY_OR_NOT_SUCCESS_IN_PG', 'AMOUNT_MISMATCH')
      ) THEN 'MISMATCH'
      ELSE 'MATCHED'
    END,
    updated_at = ?
WHERE id = ?`

	for runID, info := range runCounts {
		matchedDelta := 0
		if params.IncrementMatched {
			matchedDelta = info.count
		}
		if _, err := tx.ExecContext(ctx, updateRunSQL,
			matchedDelta, runID, runID, runID, runID, now, runID,
		); err != nil {
			return domain.ResolveResult{}, fmt.Errorf("update reconciliation_runs %d: %w", runID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return domain.ResolveResult{}, fmt.Errorf("commit resolve items: %w", err)
	}

	affectedDates := make([]string, 0, len(dateSet))
	for d := range dateSet {
		affectedDates = append(affectedDates, d)
	}
	sort.Strings(affectedDates)

	return domain.ResolveResult{
		ResolvedCount: len(openRows),
		AffectedDates: affectedDates,
	}, nil
}

// UpdateOpenReconciliationItemsByInvoice updates pg_status, sys_status, and action_note on open items.
func (r *MySQLReconciliationRepository) UpdateOpenReconciliationItemsByInvoice(
	ctx context.Context,
	params UpdateOpenItemsParams,
) (int64, error) {
	orConds, bindVals := buildInvoiceMatchConds(params.InvoiceID, params.PGID, params.OrderID)
	args := make([]any, 0, 3+len(bindVals))
	args = append(args, params.PGStatus, params.SysStatus, params.ActionNote)
	args = append(args, bindVals...)

	sqlStr := `UPDATE reconciliation_items
SET pg_status = ?,
    sys_status = ?,
    action_note = ?
WHERE resolved = 0 AND (` + strings.Join(orConds, " OR ") + `)`

	res, err := r.db.ExecContext(ctx, sqlStr, args...)
	if err != nil {
		return 0, fmt.Errorf("update open reconciliation_items: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, nil
	}
	return affected, nil
}

// GetRecentSummaryReport returns recent reconciliation_runs and unresolved items summary.
func (r *MySQLReconciliationRepository) GetRecentSummaryReport(
	ctx context.Context,
	filter domain.ReconciliationReportFilter,
) (domain.RecentSummaryReport, error) {
	var runWhere []string
	var runArgs []any
	if filter.StartDate != nil {
		runWhere = append(runWhere, "target_date >= ?")
		runArgs = append(runArgs, *filter.StartDate)
	}
	if filter.EndDate != nil {
		runWhere = append(runWhere, "target_date <= ?")
		runArgs = append(runArgs, *filter.EndDate)
	}
	runLimit := filter.Days
	if filter.StartDate != nil || filter.EndDate != nil {
		runLimit = 90
	}
	runSQL := `SELECT id, DATE_FORMAT(target_date, '%Y-%m-%d') AS target_date,
  pg_success_count, pg_success_amount, sys_paid_count, sys_paid_amount,
  matched_count, pg_only_count, sys_only_count, amount_mismatch_count,
  status, updated_at
FROM reconciliation_runs`
	if len(runWhere) > 0 {
		runSQL += " WHERE " + strings.Join(runWhere, " AND ")
	}
	runSQL += " ORDER BY target_date DESC LIMIT ?"
	runArgs = append(runArgs, runLimit)

	var runs []domain.ReconciliationRun
	if err := r.db.SelectContext(ctx, &runs, runSQL, runArgs...); err != nil {
		return domain.RecentSummaryReport{}, fmt.Errorf("get recent reconciliation_runs: %w", err)
	}
	if runs == nil {
		runs = []domain.ReconciliationRun{}
	}

	var itemWhere []string
	var itemArgs []any
	if filter.OnlyUnresolved {
		itemWhere = append(itemWhere, "resolved = 0")
	}
	if filter.StartDate != nil {
		itemWhere = append(itemWhere, "target_date >= ?")
		itemArgs = append(itemArgs, *filter.StartDate)
	}
	if filter.EndDate != nil {
		itemWhere = append(itemWhere, "target_date <= ?")
		itemArgs = append(itemArgs, *filter.EndDate)
	}
	switch filter.Category {
	case "CRITICAL":
		itemWhere = append(itemWhere, "severity = 'CRITICAL'")
	case "", "ALL":
	default:
		itemWhere = append(itemWhere, "category = ?")
		itemArgs = append(itemArgs, filter.Category)
	}

	whereClause := ""
	if len(itemWhere) > 0 {
		whereClause = " WHERE " + strings.Join(itemWhere, " AND ")
	}

	summarySQL := `SELECT COUNT(*) AS total_count,
  COALESCE(SUM(CASE WHEN severity = 'CRITICAL' THEN 1 ELSE 0 END), 0) AS critical_count,
  COALESCE(SUM(CASE WHEN severity <> 'CRITICAL' THEN 1 ELSE 0 END), 0) AS warning_count,
  COALESCE(SUM(pg_amount), 0) AS total_pg_amount_idr,
  COALESCE(SUM(sys_amount), 0) AS total_sys_amount_idr
FROM reconciliation_items` + whereClause

	var summary domain.UnresolvedSummary
	if err := r.db.GetContext(ctx, &summary, summarySQL, itemArgs...); err != nil {
		return domain.RecentSummaryReport{}, fmt.Errorf("get unresolved summary: %w", err)
	}

	itemsSQL := `SELECT id, DATE_FORMAT(target_date, '%Y-%m-%d') AS target_date,
  category, severity, action_note, pg_id, link_id, reference_id, order_id,
  pg_status, sys_status, pg_amount, sys_amount, completed_at, paid_at, resolved
FROM reconciliation_items` + whereClause + `
ORDER BY CASE WHEN severity = 'CRITICAL' THEN 0 ELSE 1 END, target_date DESC, id ASC
LIMIT ?`

	itemsArgs := append(append([]any{}, itemArgs...), filter.Limit)
	var items []domain.ReconciliationItem
	if err := r.db.SelectContext(ctx, &items, itemsSQL, itemsArgs...); err != nil {
		return domain.RecentSummaryReport{}, fmt.Errorf("get unresolved items: %w", err)
	}
	if items == nil {
		items = []domain.ReconciliationItem{}
	}

	return domain.RecentSummaryReport{
		Mode: "recent_summary",
		Filter: map[string]any{
			"start_date":      filter.StartDate,
			"end_date":        filter.EndDate,
			"category":        filter.Category,
			"only_unresolved": filter.OnlyUnresolved,
		},
		UnresolvedSummary: summary,
		Runs:              runs,
		UnresolvedItems:   items,
	}, nil
}

// GetSingleDateReport returns the reconciliation_run and items split into critical and warning for a single WIB date.
func (r *MySQLReconciliationRepository) GetSingleDateReport(
	ctx context.Context,
	date, category string,
	onlyUnresolved bool,
	limit int,
) (domain.SingleDateReport, error) {
	runSQL := `SELECT id, DATE_FORMAT(target_date, '%Y-%m-%d') AS target_date,
  pg_success_count, pg_success_amount, sys_paid_count, sys_paid_amount,
  matched_count, pg_only_count, sys_only_count, amount_mismatch_count,
  status, updated_at
FROM reconciliation_runs WHERE target_date = ?`

	var run domain.ReconciliationRun
	var runPtr *domain.ReconciliationRun
	if err := r.db.GetContext(ctx, &run, runSQL, date); err == nil {
		runPtr = &run
	}

	whereParts := []string{"target_date = ?"}
	args := []any{date}
	switch category {
	case "CRITICAL":
		whereParts = append(whereParts, "severity = 'CRITICAL'")
	case "", "ALL":
	default:
		whereParts = append(whereParts, "category = ?")
		args = append(args, category)
	}
	if onlyUnresolved {
		whereParts = append(whereParts, "resolved = 0")
	}

	itemsSQL := `SELECT id, category, severity, action_note, pg_id, link_id, reference_id,
  order_id, pg_status, sys_status, pg_amount, sys_amount,
  completed_at, paid_at, resolved
FROM reconciliation_items
WHERE ` + strings.Join(whereParts, " AND ") + `
ORDER BY CASE WHEN severity = 'CRITICAL' THEN 0 ELSE 1 END, id ASC
LIMIT ?`

	args = append(args, limit)
	var items []domain.ReconciliationItem
	if err := r.db.SelectContext(ctx, &items, itemsSQL, args...); err != nil {
		return domain.SingleDateReport{}, fmt.Errorf("get single date reconciliation_items: %w", err)
	}

	critical := make([]domain.ReconciliationItem, 0)
	warning := make([]domain.ReconciliationItem, 0)
	for _, it := range items {
		if it.Severity == string(domain.SeverityCritical) {
			critical = append(critical, it)
		} else {
			warning = append(warning, it)
		}
	}

	return domain.SingleDateReport{
		Mode:                  "single_date",
		TargetDate:            date,
		Run:                   runPtr,
		DiscrepanciesReturned: len(items),
		CriticalItems:         critical,
		WarningItems:          warning,
	}, nil
}

func buildInvoiceMatchConds(invoiceID string, pgID *string, orderID *int64) ([]string, []any) {
	orConds := []string{"reference_id = ?"}
	bindVals := []any{invoiceID}
	if pgID != nil && *pgID != "" {
		orConds = append(orConds, "pg_id = ?")
		bindVals = append(bindVals, *pgID)
	}
	if orderID != nil {
		orConds = append(orConds, "order_id = ?")
		bindVals = append(bindVals, *orderID)
	}
	return orConds, bindVals
}
