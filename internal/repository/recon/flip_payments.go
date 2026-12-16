package recon

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/jmoiron/sqlx"
	"golang.org/x/sync/errgroup"
)

var (
	invRefRegex = regexp.MustCompile(`#(INV[A-Za-z0-9_-]+)`)
	digitsRegex = regexp.MustCompile(`^\d+$`)
)

// FlipPaymentRepository defines persistence operations for pg_flip_payments.
type FlipPaymentRepository interface {
	UpsertFlipPayments(ctx context.Context, items []domain.FlipPaymentItem) (int, error)
	GetFlipSuccessfulForDate(ctx context.Context, targetDate string) ([]domain.PgFlipPayment, error)
	FindFlipPaymentsByKeys(ctx context.Context, referenceIDs, linkIDs []string) ([]domain.PgFlipPayment, error)
	GetPendingSettlementGroups(ctx context.Context, paidBeforeDate *string) ([]domain.PendingSettlementGroup, error)
	GetUnsettledFundsBreakdown(ctx context.Context, lateCutoffDate string, minPaidDate *string, sampleLimit int) (domain.UnsettledBreakdown, error)
	GetDailySettlementTotals(ctx context.Context, startDate, endDate string) (domain.DailySettlementTotals, error)
	SearchFlipPaymentsByIdentifier(ctx context.Context, query string) ([]domain.PgFlipPayment, error)
	SearchFlipPaymentsByIdentifiers(ctx context.Context, queries []string) ([]domain.PgFlipPayment, error)
}

// MySQLFlipPaymentRepository implements FlipPaymentRepository on MySQL 8.x.
type MySQLFlipPaymentRepository struct {
	db  *sqlx.DB
	now func() string
}

// NewFlipPaymentRepository creates a new MySQLFlipPaymentRepository.
func NewFlipPaymentRepository(db *sqlx.DB) *MySQLFlipPaymentRepository {
	return &MySQLFlipPaymentRepository{
		db:  db,
		now: clock.NowISOWIB,
	}
}

// NormalizeNullableStr trims s and returns nil for empty, "null", or "-".
func NormalizeNullableStr(val *string) *string {
	if val == nil {
		return nil
	}
	s := strings.TrimSpace(*val)
	if s == "" || s == "null" || s == "-" {
		return nil
	}
	return &s
}

// ExtractReferenceID extracts reference_id or falls back to #(INV...) inside bill_title.
func ExtractReferenceID(refID *string, billTitle *string) *string {
	if direct := NormalizeNullableStr(refID); direct != nil {
		return direct
	}
	title := NormalizeNullableStr(billTitle)
	if title == nil {
		return nil
	}
	m := invRefRegex.FindStringSubmatch(*title)
	if len(m) >= 2 && m[1] != "" {
		res := m[1]
		return &res
	}
	return nil
}

// UpsertFlipPayments batch-upserts Flip payments in chunks of 100 while protecting backfilled settlement fields.
func (r *MySQLFlipPaymentRepository) UpsertFlipPayments(ctx context.Context, items []domain.FlipPaymentItem) (int, error) {
	if len(items) == 0 {
		return 0, nil
	}

	now := r.now()
	const chunkSize = 100
	total := 0

	for i := 0; i < len(items); i += chunkSize {
		end := i + chunkSize
		if end > len(items) {
			end = len(items)
		}
		chunk := items[i:end]

		var sb strings.Builder
		sb.WriteString(`INSERT INTO pg_flip_payments (
  id, link_id, reference_id, bill_link, bill_title,
  sender_name, sender_bank, sender_bank_type, virtual_account_number,
  amount, status, settlement_status, created_at, completed_at,
  settlement_date, disbursement_id, transaction_reference_number,
  payment_url, raw_payload, first_seen_at, last_synced_at
) VALUES `)

		args := make([]any, 0, len(chunk)*21)
		for idx, item := range chunk {
			if idx > 0 {
				sb.WriteString(",")
			}
			sb.WriteString("(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")

			var disbPtr *string
			if item.DisbursementID != nil {
				s := item.DisbursementID.String()
				disbPtr = NormalizeNullableStr(&s)
			}

			createdRaw := item.CreatedAt
			createdNorm := clock.NormalizeMysqlDateTime(&createdRaw)
			createdVal := now
			if createdNorm != nil {
				createdVal = *createdNorm
			}

			rawPayload := string(item.RawPayload)
			if strings.TrimSpace(rawPayload) == "" {
				b, err := json.Marshal(item)
				if err != nil {
					return total, fmt.Errorf("marshal raw_payload for %s: %w", item.ID, err)
				}
				rawPayload = string(b)
			}

			args = append(args,
				item.ID.String(),
				item.LinkID.String(),
				ExtractReferenceID(item.ReferenceID, item.BillTitle),
				NormalizeNullableStr(item.BillLink),
				NormalizeNullableStr(item.BillTitle),
				NormalizeNullableStr(item.SenderName),
				NormalizeNullableStr(item.SenderBank),
				NormalizeNullableStr(item.SenderBankType),
				NormalizeNullableStr(item.VirtualAccountNumber),
				int64(item.Amount),
				item.Status,
				NormalizeNullableStr(item.SettlementStatus),
				createdVal,
				clock.NormalizeMysqlDateTime(item.CompletedAt),
				clock.NormalizeMysqlDateTime(item.SettlementDate),
				disbPtr,
				NormalizeNullableStr(item.TransactionReferenceNumber),
				NormalizeNullableStr(item.PaymentURL),
				rawPayload,
				now,
				now,
			)
		}

		sb.WriteString(` AS new
ON DUPLICATE KEY UPDATE
  link_id = new.link_id,
  reference_id = COALESCE(new.reference_id, pg_flip_payments.reference_id),
  bill_link = new.bill_link,
  bill_title = new.bill_title,
  sender_name = new.sender_name,
  sender_bank = new.sender_bank,
  sender_bank_type = new.sender_bank_type,
  virtual_account_number = new.virtual_account_number,
  amount = new.amount,
  status = new.status,
  settlement_status = IF(
    pg_flip_payments.settlement_date IS NOT NULL AND new.settlement_date IS NULL,
    pg_flip_payments.settlement_status,
    COALESCE(new.settlement_status, pg_flip_payments.settlement_status)
  ),
  created_at = new.created_at,
  completed_at = new.completed_at,
  settlement_date = COALESCE(new.settlement_date, pg_flip_payments.settlement_date),
  disbursement_id = IF(
    pg_flip_payments.disbursement_id LIKE 'TU%' AND new.disbursement_id IS NULL,
    pg_flip_payments.disbursement_id,
    COALESCE(new.disbursement_id, pg_flip_payments.disbursement_id)
  ),
  transaction_reference_number = COALESCE(new.transaction_reference_number, pg_flip_payments.transaction_reference_number),
  payment_url = new.payment_url,
  raw_payload = IF(
    pg_flip_payments.settlement_date IS NOT NULL AND new.settlement_date IS NULL,
    pg_flip_payments.raw_payload,
    new.raw_payload
  ),
  last_synced_at = new.last_synced_at`)

		if _, err := r.db.ExecContext(ctx, sb.String(), args...); err != nil {
			return total, fmt.Errorf("upsert pg_flip_payments chunk: %w", err)
		}
		total += len(chunk)
	}

	return total, nil
}

const pgFlipSelectCols = `id, link_id, reference_id, bill_link, bill_title,
  sender_name, sender_bank, sender_bank_type, virtual_account_number,
  amount, status, settlement_status, created_at, completed_at,
  settlement_date, disbursement_id, settlement_amount, settlement_fee,
  settlement_type, qris_issuer, transaction_reference_number,
  payment_url, raw_payload, first_seen_at, last_synced_at, late_alerted_at`

// GetFlipSuccessfulForDate returns SUCCESSFUL Flip transactions completed on targetDate (WIB).
func (r *MySQLFlipPaymentRepository) GetFlipSuccessfulForDate(ctx context.Context, targetDate string) ([]domain.PgFlipPayment, error) {
	nextDate, err := clock.AddDaysWIB(targetDate, 1)
	if err != nil {
		return nil, err
	}
	startBound := targetDate + " 00:00:00"
	endBound := nextDate + " 00:00:00"

	query := `SELECT ` + pgFlipSelectCols + `
FROM pg_flip_payments
WHERE status = 'SUCCESSFUL'
  AND (
    (completed_at >= ? AND completed_at < ?)
    OR (completed_at IS NULL AND created_at >= ? AND created_at < ?)
  )`

	var rows []domain.PgFlipPayment
	if err := r.db.SelectContext(ctx, &rows, query, startBound, endBound, startBound, endBound); err != nil {
		return nil, fmt.Errorf("get flip successful for date %s: %w", targetDate, err)
	}
	return rows, nil
}

// FindFlipPaymentsByKeys looks up payments by reference_id, link_id, and id in chunks of 80.
func (r *MySQLFlipPaymentRepository) FindFlipPaymentsByKeys(ctx context.Context, referenceIDs, linkIDs []string) ([]domain.PgFlipPayment, error) {
	seen := make(map[string]struct{})
	var results []domain.PgFlipPayment

	runIn := func(col string, values []string) error {
		unique := uniqueNonEmpty(values)
		const chunkSize = 80
		for i := 0; i < len(unique); i += chunkSize {
			end := i + chunkSize
			if end > len(unique) {
				end = len(unique)
			}
			chunk := unique[i:end]
			query, args, err := sqlx.In(`SELECT `+pgFlipSelectCols+` FROM pg_flip_payments WHERE `+col+` IN (?)`, chunk)
			if err != nil {
				return err
			}
			query = r.db.Rebind(query)
			var rows []domain.PgFlipPayment
			if err := r.db.SelectContext(ctx, &rows, query, args...); err != nil {
				return fmt.Errorf("find flip payments by %s: %w", col, err)
			}
			for _, row := range rows {
				if _, ok := seen[row.ID]; !ok {
					seen[row.ID] = struct{}{}
					results = append(results, row)
				}
			}
		}
		return nil
	}

	if err := runIn("reference_id", referenceIDs); err != nil {
		return nil, err
	}
	if err := runIn("link_id", linkIDs); err != nil {
		return nil, err
	}
	if err := runIn("id", linkIDs); err != nil {
		return nil, err
	}
	return results, nil
}

// GetPendingSettlementGroups summarizes unsettled SUCCESSFUL payments grouped by created date.
func (r *MySQLFlipPaymentRepository) GetPendingSettlementGroups(ctx context.Context, paidBeforeDate *string) ([]domain.PendingSettlementGroup, error) {
	var query string
	var args []any
	if paidBeforeDate != nil && strings.TrimSpace(*paidBeforeDate) != "" {
		cutoff := strings.TrimSpace(*paidBeforeDate) + " 00:00:00"
		query = `SELECT DATE_FORMAT(created_at, '%Y-%m-%d') AS created_date, COUNT(*) AS pending_count
FROM pg_flip_payments
WHERE status = 'SUCCESSFUL'
  AND settlement_date IS NULL
  AND (completed_at < ? OR (completed_at IS NULL AND created_at < ?))
GROUP BY DATE_FORMAT(created_at, '%Y-%m-%d')
ORDER BY created_date ASC`
		args = []any{cutoff, cutoff}
	} else {
		query = `SELECT DATE_FORMAT(created_at, '%Y-%m-%d') AS created_date, COUNT(*) AS pending_count
FROM pg_flip_payments
WHERE status = 'SUCCESSFUL'
  AND settlement_date IS NULL
GROUP BY DATE_FORMAT(created_at, '%Y-%m-%d')
ORDER BY created_date ASC`
	}
	var rows []domain.PendingSettlementGroup
	if err := r.db.SelectContext(ctx, &rows, query, args...); err != nil {
		return nil, fmt.Errorf("get pending settlement groups: %w", err)
	}
	return rows, nil
}

// GetUnsettledFundsBreakdown queries unsettled SUCCESSFUL payments using generated columns
// is_unsettled and paid_date to utilize covering index idx_pg_flip_unsettled_cover.
func (r *MySQLFlipPaymentRepository) GetUnsettledFundsBreakdown(
	ctx context.Context,
	lateCutoffDate string,
	minPaidDate *string,
	sampleLimit int,
) (domain.UnsettledBreakdown, error) {
	whereClause := "is_unsettled = 1"
	var filterArgs []any
	if minPaidDate != nil && *minPaidDate != "" {
		whereClause += " AND paid_date <= ?"
		filterArgs = append(filterArgs, *minPaidDate)
	}

	byDateQuery := `SELECT
  DATE_FORMAT(paid_date, '%Y-%m-%d') AS paid_date,
  COUNT(*) AS trx_count,
  COALESCE(SUM(amount), 0) AS total_amount,
  CASE WHEN paid_date <= ? THEN 1 ELSE 0 END AS is_late
FROM pg_flip_payments
WHERE ` + whereClause + `
GROUP BY paid_date
ORDER BY paid_date DESC`

	byDateArgs := append([]any{lateCutoffDate}, filterArgs...)
	var byDate []domain.UnsettledDateBreakdown
	if err := r.db.SelectContext(ctx, &byDate, byDateQuery, byDateArgs...); err != nil {
		return domain.UnsettledBreakdown{}, fmt.Errorf("get unsettled by_date: %w", err)
	}

	var totals domain.UnsettledTotals
	for _, row := range byDate {
		totals.TotalCount += row.TrxCount
		totals.TotalAmount += row.TotalAmount
		if row.IsLate {
			totals.LateCount += row.TrxCount
			totals.LateAmount += row.TotalAmount
		}
	}

	byBankQuery := `SELECT
  COALESCE(sender_bank, 'unknown') AS sender_bank,
  COUNT(*) AS trx_count,
  COALESCE(SUM(amount), 0) AS total_amount
FROM pg_flip_payments
WHERE ` + whereClause + `
GROUP BY COALESCE(sender_bank, 'unknown')
ORDER BY total_amount DESC`

	var byBank []domain.UnsettledBankBreakdown
	if err := r.db.SelectContext(ctx, &byBank, byBankQuery, filterArgs...); err != nil {
		return domain.UnsettledBreakdown{}, fmt.Errorf("get unsettled by_bank: %w", err)
	}

	if sampleLimit < 0 {
		sampleLimit = 0
	}
	if sampleLimit > 100 {
		sampleLimit = 100
	}

	samples := make([]domain.UnsettledSample, 0)
	if sampleLimit > 0 {
		sampleQuery := `SELECT id, link_id, reference_id, sender_bank, amount, created_at, completed_at, settlement_status, late_alerted_at
FROM pg_flip_payments
WHERE ` + whereClause + `
ORDER BY COALESCE(completed_at, created_at) ASC
LIMIT ?`
		sampleArgs := append(append([]any{}, filterArgs...), sampleLimit)
		if err := r.db.SelectContext(ctx, &samples, sampleQuery, sampleArgs...); err != nil {
			return domain.UnsettledBreakdown{}, fmt.Errorf("get unsettled samples: %w", err)
		}
	}

	if byDate == nil {
		byDate = []domain.UnsettledDateBreakdown{}
	}
	if byBank == nil {
		byBank = []domain.UnsettledBankBreakdown{}
	}

	return domain.UnsettledBreakdown{
		Totals:  totals,
		ByDate:  byDate,
		ByBank:  byBank,
		Samples: samples,
	}, nil
}

// GetDailySettlementTotals aggregates settled Flip payments per settlement_day using covering index idx_pg_flip_settled_cover.
func (r *MySQLFlipPaymentRepository) GetDailySettlementTotals(ctx context.Context, startDate, endDate string) (domain.DailySettlementTotals, error) {
	byDayQuery := `SELECT
  DATE_FORMAT(settlement_day, '%Y-%m-%d') AS settlement_day,
  COUNT(*) AS trx_count,
  COALESCE(SUM(amount), 0) AS total_amount,
  COALESCE(SUM(settlement_amount), 0) AS total_settlement_amount,
  COALESCE(SUM(settlement_fee), 0) AS total_settlement_fee,
  COUNT(DISTINCT disbursement_id) AS disbursement_count,
  MIN(disbursement_id) AS disbursement_first,
  MAX(disbursement_id) AS disbursement_last
FROM pg_flip_payments
WHERE status = 'SUCCESSFUL'
  AND settlement_day IS NOT NULL
  AND settlement_day >= ?
  AND settlement_day <= ?
GROUP BY settlement_day
ORDER BY settlement_day DESC`

	var days []domain.DailySettlementDay
	if err := r.db.SelectContext(ctx, &days, byDayQuery, startDate, endDate); err != nil {
		return domain.DailySettlementTotals{}, fmt.Errorf("get daily settlements by day: %w", err)
	}

	byBankQuery := `SELECT
  DATE_FORMAT(settlement_day, '%Y-%m-%d') AS settlement_day,
  COALESCE(sender_bank, 'unknown') AS sender_bank,
  COUNT(*) AS trx_count,
  COALESCE(SUM(amount), 0) AS total_amount,
  COALESCE(SUM(settlement_amount), 0) AS total_settlement_amount,
  COALESCE(SUM(settlement_fee), 0) AS total_settlement_fee
FROM pg_flip_payments
WHERE status = 'SUCCESSFUL'
  AND settlement_day IS NOT NULL
  AND settlement_day >= ?
  AND settlement_day <= ?
GROUP BY settlement_day, COALESCE(sender_bank, 'unknown')
ORDER BY settlement_day DESC, total_amount DESC`

	var byBank []domain.DailySettlementBank
	if err := r.db.SelectContext(ctx, &byBank, byBankQuery, startDate, endDate); err != nil {
		return domain.DailySettlementTotals{}, fmt.Errorf("get daily settlements by bank: %w", err)
	}

	return domain.DailySettlementTotals{
		Days:   days,
		ByBank: byBank,
	}, nil
}

// SearchFlipPaymentsByIdentifier searches a single query across 4 single-column indexes via UNION.
func (r *MySQLFlipPaymentRepository) SearchFlipPaymentsByIdentifier(ctx context.Context, query string) ([]domain.PgFlipPayment, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, nil
	}
	sqlStr := `SELECT * FROM (
  SELECT ` + pgFlipSelectCols + ` FROM pg_flip_payments WHERE id = ?
  UNION
  SELECT ` + pgFlipSelectCols + ` FROM pg_flip_payments WHERE reference_id = ?
  UNION
  SELECT ` + pgFlipSelectCols + ` FROM pg_flip_payments WHERE link_id = ?
  UNION
  SELECT ` + pgFlipSelectCols + ` FROM pg_flip_payments WHERE transaction_reference_number = ?
) AS t
ORDER BY created_at DESC
LIMIT 20`

	var rows []domain.PgFlipPayment
	if err := r.db.SelectContext(ctx, &rows, sqlStr, q, q, q, q); err != nil {
		return nil, fmt.Errorf("search flip payments by identifier: %w", err)
	}
	return rows, nil
}

// SearchFlipPaymentsByIdentifiers routes batch queries by prefix across indexed columns in parallel chunks of 50.
func (r *MySQLFlipPaymentRepository) SearchFlipPaymentsByIdentifiers(ctx context.Context, queries []string) ([]domain.PgFlipPayment, error) {
	unique := uniqueNonEmpty(queries)
	if len(unique) == 0 {
		return nil, nil
	}
	if len(unique) == 1 {
		return r.SearchFlipPaymentsByIdentifier(ctx, unique[0])
	}

	var invVals, pgpwfVals, numVals, otherVals []string
	for _, v := range unique {
		switch {
		case strings.HasPrefix(v, "INV"):
			invVals = append(invVals, v)
		case strings.HasPrefix(v, "PGPWF"):
			pgpwfVals = append(pgpwfVals, v)
		case digitsRegex.MatchString(v):
			numVals = append(numVals, v)
		default:
			otherVals = append(otherVals, v)
		}
	}

	type colTask struct {
		col  string
		vals []string
	}
	var tasks []colTask
	if len(invVals) > 0 || len(otherVals) > 0 {
		tasks = append(tasks, colTask{col: "reference_id", vals: append(append([]string{}, invVals...), otherVals...)})
	}
	if len(pgpwfVals) > 0 || len(otherVals) > 0 {
		tasks = append(tasks, colTask{col: "id", vals: append(append([]string{}, pgpwfVals...), otherVals...)})
	}
	if len(numVals) > 0 || len(otherVals) > 0 {
		tasks = append(tasks, colTask{col: "link_id", vals: append(append([]string{}, numVals...), otherVals...)})
		tasks = append(tasks, colTask{col: "transaction_reference_number", vals: append(append([]string{}, numVals...), otherVals...)})
	}

	g, gCtx := errgroup.WithContext(ctx)
	resultsByTask := make([][]domain.PgFlipPayment, len(tasks))

	for idx, t := range tasks {
		idx, t := idx, t
		g.Go(func() error {
			const chunkSize = 50
			var out []domain.PgFlipPayment
			for i := 0; i < len(t.vals); i += chunkSize {
				end := i + chunkSize
				if end > len(t.vals) {
					end = len(t.vals)
				}
				chunk := t.vals[i:end]
				q, args, err := sqlx.In(`SELECT `+pgFlipSelectCols+` FROM pg_flip_payments WHERE `+t.col+` IN (?)`, chunk)
				if err != nil {
					return err
				}
				q = r.db.Rebind(q)
				var rows []domain.PgFlipPayment
				if err := r.db.SelectContext(gCtx, &rows, q, args...); err != nil {
					return fmt.Errorf("batch search flip %s: %w", t.col, err)
				}
				out = append(out, rows...)
			}
			resultsByTask[idx] = out
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	seen := make(map[string]struct{})
	var merged []domain.PgFlipPayment
	for _, list := range resultsByTask {
		for _, row := range list {
			if _, ok := seen[row.ID]; !ok {
				seen[row.ID] = struct{}{}
				merged = append(merged, row)
			}
		}
	}

	sort.Slice(merged, func(i, j int) bool {
		return merged[i].CreatedAt > merged[j].CreatedAt
	})
	return merged, nil
}

func uniqueNonEmpty(vals []string) []string {
	seen := make(map[string]struct{}, len(vals))
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		t := strings.TrimSpace(v)
		if t == "" {
			continue
		}
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			out = append(out, t)
		}
	}
	return out
}
