package recon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/jmoiron/sqlx"
)

// SyncRunRepository defines persistence operations for sync_runs.
type SyncRunRepository interface {
	CreateSyncRun(ctx context.Context, jobType string, windowStart, windowEnd *string) (int64, error)
	UpdateSyncRunProgress(ctx context.Context, runID int64, pagesFetched, recordsUpserted int, detail map[string]any) error
	GetLatestPartialDailySync(ctx context.Context, windowStart, windowEnd string) (*domain.PartialSyncRun, error)
	MarkSyncRunRunning(ctx context.Context, runID int64) error
	FinishSyncRun(ctx context.Context, runID int64, status string, pagesFetched, recordsUpserted int, detail map[string]any, errorMessage *string) error
}

// MySQLSyncRunRepository implements SyncRunRepository on MySQL 8.x.
type MySQLSyncRunRepository struct {
	db  *sqlx.DB
	now func() string
}

// NewSyncRunRepository creates a new MySQLSyncRunRepository.
func NewSyncRunRepository(db *sqlx.DB) *MySQLSyncRunRepository {
	return &MySQLSyncRunRepository{
		db:  db,
		now: clock.NowISOWIB,
	}
}

// CreateSyncRun inserts a new running entry in sync_runs and returns its auto-increment ID.
func (r *MySQLSyncRunRepository) CreateSyncRun(ctx context.Context, jobType string, windowStart, windowEnd *string) (int64, error) {
	res, err := r.db.ExecContext(ctx,
		`INSERT INTO sync_runs (job_type, window_start, window_end, status, started_at)
VALUES (?, ?, ?, 'running', ?)`,
		jobType, windowStart, windowEnd, r.now(),
	)
	if err != nil {
		return 0, fmt.Errorf("create sync_run: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("sync_run last insert id: %w", err)
	}
	return id, nil
}

// UpdateSyncRunProgress updates fetched pages, upserted record count, and detail_json.
func (r *MySQLSyncRunRepository) UpdateSyncRunProgress(
	ctx context.Context,
	runID int64,
	pagesFetched, recordsUpserted int,
	detail map[string]any,
) error {
	var detailStr *string
	if detail != nil {
		b, err := json.Marshal(detail)
		if err != nil {
			return err
		}
		s := string(b)
		detailStr = &s
	}
	_, err := r.db.ExecContext(ctx,
		`UPDATE sync_runs SET pages_fetched = ?, records_upserted = ?, detail_json = ? WHERE id = ?`,
		pagesFetched, recordsUpserted, detailStr, runID,
	)
	if err != nil {
		return fmt.Errorf("update sync_run %d progress: %w", runID, err)
	}
	return nil
}

// GetLatestPartialDailySync returns the latest partial daily_sync run for the exact window, or nil.
func (r *MySQLSyncRunRepository) GetLatestPartialDailySync(ctx context.Context, windowStart, windowEnd string) (*domain.PartialSyncRun, error) {
	var row domain.PartialSyncRun
	err := r.db.GetContext(ctx, &row,
		`SELECT id, pages_fetched, records_upserted, detail_json
FROM sync_runs
WHERE job_type = 'daily_sync'
  AND window_start = ?
  AND window_end = ?
  AND status = 'partial'
ORDER BY id DESC
LIMIT 1`,
		windowStart, windowEnd,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get latest partial daily_sync: %w", err)
	}
	return &row, nil
}

// MarkSyncRunRunning sets status = 'running' on an existing sync_run.
func (r *MySQLSyncRunRepository) MarkSyncRunRunning(ctx context.Context, runID int64) error {
	_, err := r.db.ExecContext(ctx, `UPDATE sync_runs SET status = 'running' WHERE id = ?`, runID)
	if err != nil {
		return fmt.Errorf("mark sync_run %d running: %w", runID, err)
	}
	return nil
}

// FinishSyncRun updates final status, counters, detail_json, error_message, and finished_at.
func (r *MySQLSyncRunRepository) FinishSyncRun(
	ctx context.Context,
	runID int64,
	status string,
	pagesFetched, recordsUpserted int,
	detail map[string]any,
	errorMessage *string,
) error {
	var detailStr *string
	if detail != nil {
		b, err := json.Marshal(detail)
		if err != nil {
			return err
		}
		s := string(b)
		detailStr = &s
	}
	_, err := r.db.ExecContext(ctx,
		`UPDATE sync_runs
SET status = ?, pages_fetched = ?, records_upserted = ?,
    detail_json = ?, error_message = ?, finished_at = ?
WHERE id = ?`,
		status, pagesFetched, recordsUpserted, detailStr, errorMessage, r.now(), runID,
	)
	if err != nil {
		return fmt.Errorf("finish sync_run %d: %w", runID, err)
	}
	return nil
}
