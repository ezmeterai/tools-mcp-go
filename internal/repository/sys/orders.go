package sys

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/jmoiron/sqlx"
)

var (
	pgpwfPrefixRegex = regexp.MustCompile(`(?i)^PGPWF`)
	invPrefixRegex   = regexp.MustCompile(`(?i)^INV`)
	allDigitsRegex   = regexp.MustCompile(`^\d+$`)
)

// OrdersRepository defines read-only queries against ezmeterai_production.
type OrdersRepository interface {
	GetPaidFlipOrdersForDate(ctx context.Context, wibStart, wibEnd string) ([]domain.SysOrder, error)
	LookupOrdersByInvoiceIDs(ctx context.Context, invoiceIDs []string) ([]domain.SysOrder, error)
	LookupOrdersByReferences(ctx context.Context, references []string) ([]domain.SysOrder, error)
	GetOrderDetailsByInvoiceIDs(ctx context.Context, invoiceIDs []string) ([]domain.SysOrderWithPayment, error)
	SearchOrdersByKeys(ctx context.Context, keys []string) ([]domain.SysSearchOrder, error)
}

// MySQLOrdersRepository implements OrdersRepository against the read-only SYS_DB_DSN pool.
type MySQLOrdersRepository struct {
	db *sqlx.DB
}

// NewOrdersRepository creates a new MySQLOrdersRepository.
func NewOrdersRepository(db *sqlx.DB) *MySQLOrdersRepository {
	return &MySQLOrdersRepository{db: db}
}

// GetPaidFlipOrdersForDate fetches paid Flip orders in [wibStart, wibEnd) deduplicated by order_id.
func (r *MySQLOrdersRepository) GetPaidFlipOrdersForDate(ctx context.Context, wibStart, wibEnd string) ([]domain.SysOrder, error) {
	query := `SELECT
  o.id AS order_id,
  o.invoice_id AS invoice_id,
  o.status AS order_status,
  o.total AS total,
  op.reference AS link_id,
  op.paid_at AS paid_at
FROM orders o
INNER JOIN order_payments op ON o.id = op.order_id
INNER JOIN payment_channels pc ON op.payment_channel_id = pc.id
WHERE pc.provider = 'flip'
  AND o.status = 'paid'
  AND (
    (op.paid_at >= ? AND op.paid_at < ?)
    OR (op.paid_at IS NULL AND o.created_at >= ? AND o.created_at < ?)
  )`

	var raw []domain.SysOrder
	if err := r.db.SelectContext(ctx, &raw, query, wibStart, wibEnd, wibStart, wibEnd); err != nil {
		return nil, fmt.Errorf("get paid flip orders for date: %w", err)
	}

	seen := make(map[int64]struct{}, len(raw))
	out := make([]domain.SysOrder, 0, len(raw))
	for _, row := range raw {
		if _, ok := seen[row.OrderID]; ok {
			continue
		}
		seen[row.OrderID] = struct{}{}
		row.PaidAtWIB = clock.FormatMysqlLiteralTimestamp(row.PaidAtWIB)
		if row.LinkID != nil && strings.TrimSpace(*row.LinkID) == "" {
			row.LinkID = nil
		}
		out = append(out, row)
	}
	return out, nil
}

// LookupOrdersByInvoiceIDs looks up orders by invoice_id in chunks of 400.
func (r *MySQLOrdersRepository) LookupOrdersByInvoiceIDs(ctx context.Context, invoiceIDs []string) ([]domain.SysOrder, error) {
	return r.lookupOrdersChunked(ctx, "o.invoice_id", invoiceIDs, 400)
}

// LookupOrdersByReferences looks up orders by order_payments.reference in chunks of 400.
func (r *MySQLOrdersRepository) LookupOrdersByReferences(ctx context.Context, references []string) ([]domain.SysOrder, error) {
	return r.lookupOrdersChunked(ctx, "op.reference", references, 400)
}

func (r *MySQLOrdersRepository) lookupOrdersChunked(ctx context.Context, col string, values []string, chunkSize int) ([]domain.SysOrder, error) {
	clean := uniqueNonEmpty(values)
	if len(clean) == 0 {
		return nil, nil
	}
	var out []domain.SysOrder
	for i := 0; i < len(clean); i += chunkSize {
		end := i + chunkSize
		if end > len(clean) {
			end = len(clean)
		}
		chunk := clean[i:end]
		query, args, err := sqlx.In(
			`SELECT
  o.id AS order_id,
  o.invoice_id AS invoice_id,
  o.status AS order_status,
  o.total AS total,
  op.reference AS link_id,
  op.paid_at AS paid_at
FROM orders o
LEFT JOIN order_payments op ON o.id = op.order_id
WHERE `+col+` IN (?)`,
			chunk,
		)
		if err != nil {
			return nil, err
		}
		query = r.db.Rebind(query)
		var rows []domain.SysOrder
		if err := r.db.SelectContext(ctx, &rows, query, args...); err != nil {
			return nil, fmt.Errorf("lookup orders by %s: %w", col, err)
		}
		for idx := range rows {
			rows[idx].PaidAtWIB = clock.FormatMysqlLiteralTimestamp(rows[idx].PaidAtWIB)
			if rows[idx].LinkID != nil && strings.TrimSpace(*rows[idx].LinkID) == "" {
				rows[idx].LinkID = nil
			}
		}
		out = append(out, rows...)
	}
	return out, nil
}

// GetOrderDetailsByInvoiceIDs fetches order + payment_details + channel provider in chunks of 100.
func (r *MySQLOrdersRepository) GetOrderDetailsByInvoiceIDs(ctx context.Context, invoiceIDs []string) ([]domain.SysOrderWithPayment, error) {
	clean := uniqueNonEmpty(invoiceIDs)
	if len(clean) == 0 {
		return nil, nil
	}
	const chunkSize = 100
	var out []domain.SysOrderWithPayment
	for i := 0; i < len(clean); i += chunkSize {
		end := i + chunkSize
		if end > len(clean) {
			end = len(clean)
		}
		chunk := clean[i:end]
		query, args, err := sqlx.In(
			`SELECT
  o.id AS order_id,
  o.invoice_id AS invoice_id,
  o.status AS order_status,
  o.total AS total,
  op.reference AS reference,
  op.payment_details AS payment_details,
  op.paid_at AS paid_at,
  pc.provider AS provider
FROM orders o
LEFT JOIN order_payments op ON o.id = op.order_id
LEFT JOIN payment_channels pc ON op.payment_channel_id = pc.id
WHERE o.invoice_id IN (?)`,
			chunk,
		)
		if err != nil {
			return nil, err
		}
		query = r.db.Rebind(query)
		var rows []domain.SysOrderWithPayment
		if err := r.db.SelectContext(ctx, &rows, query, args...); err != nil {
			return nil, fmt.Errorf("get order details by invoice_id: %w", err)
		}
		out = append(out, rows...)
	}
	return out, nil
}

// SearchOrdersByKeys executes two separate indexed queries (never OR across tables)
// matching commit 8516304 to prevent MySQL optimizer full-table scans.
func (r *MySQLOrdersRepository) SearchOrdersByKeys(ctx context.Context, keys []string) ([]domain.SysSearchOrder, error) {
	clean := uniqueNonEmpty(keys)
	if len(clean) == 0 {
		return nil, nil
	}

	var invKeys, refKeys []string
	for _, k := range clean {
		if !pgpwfPrefixRegex.MatchString(k) && !allDigitsRegex.MatchString(k) {
			invKeys = append(invKeys, k)
		}
		if !invPrefixRegex.MatchString(k) {
			refKeys = append(refKeys, k)
		}
	}

	const selectBase = `SELECT
  o.id AS order_id,
  o.invoice_id AS invoice_id,
  o.status AS order_status,
  o.amount AS amount,
  o.payment_fee AS payment_fee,
  o.total AS total,
  o.created_at AS order_created_at,
  op.reference AS link_id_reference,
  op.payment_details AS payment_details,
  op.paid_at AS paid_at,
  pc.name AS channel_name,
  pc.provider AS channel_provider
FROM orders o
LEFT JOIN order_payments op ON o.id = op.order_id
LEFT JOIN payment_channels pc ON op.payment_channel_id = pc.id
WHERE `

	seen := make(map[string]struct{})
	var out []domain.SysSearchOrder

	addRawRows := func(rawRows []domain.SysSearchOrderRaw) {
		for _, raw := range rawRows {
			var flipLinkID *string
			if raw.ChannelProvider != nil && *raw.ChannelProvider == "flip" {
				var pdBytes []byte
				if raw.PaymentDetails != nil {
					pdBytes = []byte(*raw.PaymentDetails)
				}
				flipLinkID = domain.ExtractNumericFlipLinkID(pdBytes, raw.LinkIDReference)
			}
			refStr := ""
			if raw.LinkIDReference != nil {
				refStr = *raw.LinkIDReference
			}
			dedupeKey := fmt.Sprintf("%d|%s", raw.OrderID, refStr)
			if _, ok := seen[dedupeKey]; ok {
				continue
			}
			seen[dedupeKey] = struct{}{}
			out = append(out, domain.SysSearchOrder{
				OrderID:   raw.OrderID,
				InvoiceID: raw.InvoiceID,
				Status:    raw.OrderStatus,
				Amount:    raw.Amount,
				Fee:       raw.PaymentFee,
				Total:     raw.Total,
				Channel:   raw.ChannelName,
				Provider:  raw.ChannelProvider,
				LinkID:    flipLinkID,
				Reference: raw.LinkIDReference,
				CreatedAt: clock.FormatMysqlLiteralTimestamp(raw.OrderCreatedAt),
				PaidAt:    clock.FormatMysqlLiteralTimestamp(raw.PaidAt),
			})
		}
	}

	const chunkSize = 100
	runSplit := func(col string, vals []string) error {
		for i := 0; i < len(vals); i += chunkSize {
			end := i + chunkSize
			if end > len(vals) {
				end = len(vals)
			}
			chunk := vals[i:end]
			query, args, err := sqlx.In(selectBase+col+` IN (?)`, chunk)
			if err != nil {
				return err
			}
			query = r.db.Rebind(query)
			var rawRows []domain.SysSearchOrderRaw
			if err := r.db.SelectContext(ctx, &rawRows, query, args...); err != nil {
				return fmt.Errorf("search orders by %s: %w", col, err)
			}
			addRawRows(rawRows)
		}
		return nil
	}

	if err := runSplit("o.invoice_id", invKeys); err != nil {
		return nil, err
	}
	if err := runSplit("op.reference", refKeys); err != nil {
		return nil, err
	}
	return out, nil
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
