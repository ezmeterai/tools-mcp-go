package domain

// SyncRun maps to a row in sync_runs.
type SyncRun struct {
	ID              int64   `db:"id" json:"id"`
	JobType         string  `db:"job_type" json:"job_type"`
	WindowStart     *string `db:"window_start" json:"window_start"`
	WindowEnd       *string `db:"window_end" json:"window_end"`
	PagesFetched    int     `db:"pages_fetched" json:"pages_fetched"`
	RecordsUpserted int     `db:"records_upserted" json:"records_upserted"`
	Status          string  `db:"status" json:"status"`
	DetailJSON      *string `db:"detail_json" json:"detail_json"`
	ErrorMessage    *string `db:"error_message" json:"error_message"`
	StartedAt       string  `db:"started_at" json:"started_at"`
	FinishedAt      *string `db:"finished_at" json:"finished_at"`
}

// PartialSyncRun is the subset loaded when resuming a partial daily sync.
type PartialSyncRun struct {
	ID              int64   `db:"id"`
	PagesFetched    int     `db:"pages_fetched"`
	RecordsUpserted int     `db:"records_upserted"`
	DetailJSON      *string `db:"detail_json"`
}

// SyncBatchProgress carries incremental page progress during sync.
type SyncBatchProgress struct {
	LastPage        int
	TotalPage       int
	PagesFetched    int
	RecordsUpserted int
}

// SyncOptions configures RunRollingSync.
type SyncOptions struct {
	StartDate              *string
	EndDate                *string
	StartFromPage          *int
	MaxPages               *int
	KnownTotalPage         *int
	InitialPagesFetched    int
	InitialRecordsUpserted int
	OnBatchProgress        func(SyncBatchProgress) error
}

// SyncResult is returned by RunRollingSync.
type SyncResult struct {
	RunID             int64  `json:"runId"`
	StartDate         string `json:"startDate"`
	EndDate           string `json:"endDate"`
	PagesFetched      int    `json:"pagesFetched"`
	RecordsUpserted   int    `json:"recordsUpserted"`
	TotalDataReported int    `json:"totalDataReported"`
	TotalPageReported int    `json:"totalPageReported"`
	PageSize          int    `json:"pageSize"`
	LastPage          int    `json:"lastPage"`
	Truncated         bool   `json:"truncated"`
	Done              bool   `json:"done"`
}

// BackfillJob maps to a row in backfill_queue.
type BackfillJob struct {
	ID              int64   `db:"id" json:"id"`
	StartDate       string  `db:"start_date" json:"start_date"`
	EndDate         string  `db:"end_date" json:"end_date"`
	Status          string  `db:"status" json:"status"`
	LastPage        int     `db:"last_page" json:"last_page"`
	TotalPage       int     `db:"total_page" json:"total_page"`
	PagesFetched    int     `db:"pages_fetched" json:"pages_fetched"`
	RecordsUpserted int     `db:"records_upserted" json:"records_upserted"`
	RetryCount      int     `db:"retry_count" json:"retry_count"`
	ErrorMessage    *string `db:"error_message" json:"error_message,omitempty"`
	StartedAt       *string `db:"started_at" json:"started_at,omitempty"`
	FinishedAt      *string `db:"finished_at" json:"finished_at,omitempty"`
	UpdatedAt       string  `db:"updated_at" json:"updated_at,omitempty"`
}

// BackfillResult is returned by RunNextBackfillJob.
type BackfillResult struct {
	Skipped         bool        `json:"skipped"`
	Reason          string      `json:"reason,omitempty"`
	JobID           int64       `json:"jobId,omitempty"`
	ResumedFromPage int         `json:"resumedFromPage,omitempty"`
	Sync            *SyncResult `json:"sync,omitempty"`
}
