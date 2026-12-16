package domain

// SysOrder represents a Flip order record from ezmeterai_production used during reconciliation.
type SysOrder struct {
	OrderID     int64   `db:"order_id" json:"order_id"`
	InvoiceID   string  `db:"invoice_id" json:"invoice_id"`
	OrderStatus string  `db:"order_status" json:"order_status"`
	Total       int64   `db:"total" json:"total"`
	LinkID      *string `db:"link_id" json:"link_id"`
	PaidAtWIB   *string `db:"paid_at" json:"paid_at_wib"`
}

// SysOrderWithPayment contains full order and payment details for per-invoice reconciliation.
type SysOrderWithPayment struct {
	OrderID        int64   `db:"order_id"`
	InvoiceID      string  `db:"invoice_id"`
	OrderStatus    string  `db:"order_status"`
	Total          int64   `db:"total"`
	Reference      *string `db:"reference"`
	PaymentDetails *string `db:"payment_details"`
	PaidAt         *string `db:"paid_at"`
	Provider       *string `db:"provider"`
}

// SysSearchOrderRaw represents the raw joined row from ezmeterai_production for search_transaction.
type SysSearchOrderRaw struct {
	OrderID         int64   `db:"order_id"`
	InvoiceID       string  `db:"invoice_id"`
	OrderStatus     string  `db:"order_status"`
	Amount          int64   `db:"amount"`
	PaymentFee      int64   `db:"payment_fee"`
	Total           int64   `db:"total"`
	OrderCreatedAt  *string `db:"order_created_at"`
	LinkIDReference *string `db:"link_id_reference"`
	PaymentDetails  *string `db:"payment_details"`
	PaidAt          *string `db:"paid_at"`
	ChannelName     *string `db:"channel_name"`
	ChannelProvider *string `db:"channel_provider"`
}

// SysSearchOrder is the normalized system order projection returned by search_transaction.
type SysSearchOrder struct {
	OrderID   int64   `json:"order_id"`
	InvoiceID string  `json:"invoice_id"`
	Status    string  `json:"status"`
	Amount    int64   `json:"amount"`
	Fee       int64   `json:"fee"`
	Total     int64   `json:"total"`
	Channel   *string `json:"channel"`
	Provider  *string `json:"provider"`
	LinkID    *string `json:"link_id"`
	Reference *string `json:"reference"`
	CreatedAt *string `json:"created_at"`
	PaidAt    *string `json:"paid_at"`
}

// FlipSetting stores Flip API credentials loaded from env or app_settings.
type FlipSetting struct {
	APIKey        string `json:"api_key"`
	ForwardSecret string `json:"forward_secret"`
}

// EasyWASetting stores EasyWA notification credentials loaded from env or app_settings.
type EasyWASetting struct {
	Email     string `json:"email"`
	SecretKey string `json:"secret_key"`
	GroupID   string `json:"group_id"`
}
