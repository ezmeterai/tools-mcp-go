package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// FlexString decodes either a JSON string or a JSON number without float64 precision loss,
// preserving 15-19+ digit BigInt identifiers such as Flip id and link_id.
type FlexString string

// UnmarshalJSON implements json.Unmarshaler for FlexString.
func (fs *FlexString) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*fs = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*fs = FlexString(s)
		return nil
	}
	// Accept raw JSON number token directly without float64 conversion.
	if trimmed[0] == '-' || (trimmed[0] >= '0' && trimmed[0] <= '9') {
		*fs = FlexString(string(trimmed))
		return nil
	}
	return fmt.Errorf("FlexString: unsupported JSON token %s", string(trimmed))
}

// MarshalJSON implements json.Marshaler for FlexString.
func (fs FlexString) MarshalJSON() ([]byte, error) {
	return json.Marshal(string(fs))
}

// String returns the string representation.
func (fs FlexString) String() string {
	return string(fs)
}

// FlexInt64 decodes either a JSON integer/number or a numeric JSON string into int64.
type FlexInt64 int64

// UnmarshalJSON implements json.Unmarshaler for FlexInt64.
func (fi *FlexInt64) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*fi = 0
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			*fi = 0
			return nil
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			f, ferr := strconv.ParseFloat(s, 64)
			if ferr != nil {
				return err
			}
			*fi = FlexInt64(int64(f))
			return nil
		}
		*fi = FlexInt64(v)
		return nil
	}
	v, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil {
		f, ferr := strconv.ParseFloat(string(trimmed), 64)
		if ferr != nil {
			return err
		}
		*fi = FlexInt64(int64(f))
		return nil
	}
	*fi = FlexInt64(v)
	return nil
}

// FlipPaymentItem represents an item returned by Flip API v3 /pwf/payment endpoints.
type FlipPaymentItem struct {
	ID                         FlexString      `json:"id"`
	LinkID                     FlexString      `json:"link_id"`
	BillLink                   *string         `json:"bill_link,omitempty"`
	BillTitle                  *string         `json:"bill_title,omitempty"`
	SenderName                 *string         `json:"sender_name,omitempty"`
	SenderBank                 *string         `json:"sender_bank,omitempty"`
	SenderBankType             *string         `json:"sender_bank_type,omitempty"`
	VirtualAccountNumber       *string         `json:"virtual_account_number,omitempty"`
	Amount                     FlexInt64       `json:"amount"`
	Status                     string          `json:"status"`
	SettlementStatus           *string         `json:"settlement_status,omitempty"`
	ReferenceID                *string         `json:"reference_id,omitempty"`
	TransactionReferenceNumber *string         `json:"transaction_reference_number,omitempty"`
	PaymentURL                 *string         `json:"payment_url,omitempty"`
	CreatedAt                  string          `json:"created_at"`
	CompletedAt                *string         `json:"completed_at,omitempty"`
	SettlementDate             *string         `json:"settlement_date,omitempty"`
	DisbursementID             *FlexString     `json:"disbursement_id,omitempty"`
	ItemDetails                json.RawMessage `json:"item_details,omitempty"`
	RawPayload                 json.RawMessage `json:"-"`
}

// FlipPaymentListResponse represents the paginated Flip v3 payment list response.
type FlipPaymentListResponse struct {
	LinkID      *FlexString       `json:"link_id,omitempty"`
	TotalData   int               `json:"total_data"`
	DataPerPage int               `json:"data_per_page"`
	TotalPage   int               `json:"total_page"`
	Page        int               `json:"page"`
	Data        []FlipPaymentItem `json:"data"`
}

// PgFlipPayment maps directly to a row in the pg_flip_payments MySQL table.
type PgFlipPayment struct {
	ID                         string  `db:"id" json:"id"`
	LinkID                     string  `db:"link_id" json:"link_id"`
	ReferenceID                *string `db:"reference_id" json:"reference_id"`
	BillLink                   *string `db:"bill_link" json:"bill_link"`
	BillTitle                  *string `db:"bill_title" json:"bill_title"`
	SenderName                 *string `db:"sender_name" json:"sender_name"`
	SenderBank                 *string `db:"sender_bank" json:"sender_bank"`
	SenderBankType             *string `db:"sender_bank_type" json:"sender_bank_type"`
	VirtualAccountNumber       *string `db:"virtual_account_number" json:"virtual_account_number"`
	Amount                     int64   `db:"amount" json:"amount"`
	Status                     string  `db:"status" json:"status"`
	SettlementStatus           *string `db:"settlement_status" json:"settlement_status"`
	CreatedAt                  string  `db:"created_at" json:"created_at"`
	CompletedAt                *string `db:"completed_at" json:"completed_at"`
	SettlementDate             *string `db:"settlement_date" json:"settlement_date"`
	DisbursementID             *string `db:"disbursement_id" json:"disbursement_id"`
	SettlementAmount           *int64  `db:"settlement_amount" json:"settlement_amount"`
	SettlementFee              *int64  `db:"settlement_fee" json:"settlement_fee"`
	SettlementType             *string `db:"settlement_type" json:"settlement_type"`
	QrisIssuer                 *string `db:"qris_issuer" json:"qris_issuer"`
	TransactionReferenceNumber *string `db:"transaction_reference_number" json:"transaction_reference_number"`
	PaymentURL                 *string `db:"payment_url" json:"payment_url"`
	RawPayload                 string  `db:"raw_payload" json:"raw_payload"`
	FirstSeenAt                string  `db:"first_seen_at" json:"first_seen_at"`
	LastSyncedAt               string  `db:"last_synced_at" json:"last_synced_at"`
	LateAlertedAt              *string `db:"late_alerted_at" json:"late_alerted_at"`
}

// CompactFlipPayment is the compact projection returned in search_transaction.
type CompactFlipPayment struct {
	ID               string  `json:"id"`
	LinkID           string  `json:"link_id"`
	ReferenceID      *string `json:"reference_id"`
	Status           string  `json:"status"`
	Amount           int64   `json:"amount"`
	Bank             *string `json:"bank"`
	CreatedAt        string  `json:"created_at"`
	CompletedAt      *string `json:"completed_at"`
	SettlementStatus *string `json:"settlement_status"`
	SettlementDate   *string `json:"settlement_date"`
	DisbursementID   *string `json:"disbursement_id"`
	RefNo            *string `json:"ref_no"`
}

// PendingSettlementGroup summarizes unsettled successful transactions per date.
type PendingSettlementGroup struct {
	CreatedDate  string `db:"created_date" json:"created_date"`
	PendingCount int64  `db:"pending_count" json:"pending_count"`
}

// UnsettledDateBreakdown holds unsettled totals grouped by paid_date.
type UnsettledDateBreakdown struct {
	PaidDate    string `db:"paid_date" json:"paid_date"`
	TrxCount    int64  `db:"trx_count" json:"count"`
	TotalAmount int64  `db:"total_amount" json:"amount_idr"`
	IsLate      bool   `db:"is_late" json:"is_late"`
}

// UnsettledBankBreakdown holds unsettled totals grouped by sender_bank.
type UnsettledBankBreakdown struct {
	SenderBank  string `db:"sender_bank" json:"sender_bank"`
	TrxCount    int64  `db:"trx_count" json:"count"`
	TotalAmount int64  `db:"total_amount" json:"amount_idr"`
}

// UnsettledSample represents an oldest-first unsettled transaction sample.
type UnsettledSample struct {
	ID               string  `db:"id" json:"id"`
	LinkID           string  `db:"link_id" json:"link_id"`
	ReferenceID      *string `db:"reference_id" json:"reference_id"`
	SenderBank       *string `db:"sender_bank" json:"sender_bank"`
	Amount           int64   `db:"amount" json:"amount"`
	CreatedAt        string  `db:"created_at" json:"created_at"`
	CompletedAt      *string `db:"completed_at" json:"completed_at"`
	SettlementStatus *string `db:"settlement_status" json:"settlement_status"`
	LateAlertedAt    *string `db:"late_alerted_at" json:"late_alerted_at"`
}

// UnsettledTotals aggregates unsettled transaction counts and amounts.
type UnsettledTotals struct {
	TotalCount  int64 `json:"total_unsettled_count"`
	TotalAmount int64 `json:"total_unsettled_amount_idr"`
	LateCount   int64 `json:"late_unsettled_count"`
	LateAmount  int64 `json:"late_unsettled_amount_idr"`
}

// UnsettledBreakdown combines totals, breakdowns, and samples for get_unsettled_funds.
type UnsettledBreakdown struct {
	Totals UnsettledTotals          `json:"totals"`
	ByDate []UnsettledDateBreakdown `json:"by_date"`
	ByBank []UnsettledBankBreakdown `json:"by_bank"`
	Samples []UnsettledSample       `json:"samples"`
}

// DailySettlementDay holds daily aggregate totals from pg_flip_payments.
type DailySettlementDay struct {
	SettlementDay         string  `db:"settlement_day" json:"settlement_day"`
	TrxCount              int64   `db:"trx_count" json:"trx_count"`
	TotalAmount           int64   `db:"total_amount" json:"total_amount"`
	TotalSettlementAmount int64   `db:"total_settlement_amount" json:"total_settlement_amount"`
	TotalSettlementFee    int64   `db:"total_settlement_fee" json:"total_settlement_fee"`
	DisbursementCount     int64   `db:"disbursement_count" json:"disbursement_count"`
	DisbursementFirst     *string `db:"disbursement_first" json:"disbursement_first"`
	DisbursementLast      *string `db:"disbursement_last" json:"disbursement_last"`
}

// DailySettlementBank holds per-day per-channel aggregate totals.
type DailySettlementBank struct {
	SettlementDay         string `db:"settlement_day" json:"settlement_day"`
	SenderBank            string `db:"sender_bank" json:"sender_bank"`
	TrxCount              int64  `db:"trx_count" json:"count"`
	TotalAmount           int64  `db:"total_amount" json:"amount_idr"`
	TotalSettlementAmount int64  `db:"total_settlement_amount" json:"settlement_amount_idr"`
	TotalSettlementFee    int64  `db:"total_settlement_fee" json:"settlement_fee_idr"`
}

// DailySettlementTotals holds raw query results for get_daily_settlements.
type DailySettlementTotals struct {
	Days   []DailySettlementDay
	ByBank []DailySettlementBank
}
