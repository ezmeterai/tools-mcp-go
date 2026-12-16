package recon

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/jmoiron/sqlx"
)

// BackfillRepository defines persistence operations for backfill_queue.
type BackfillRepository interface {
	CountActiveBackfillJobs(ctx context.Context, livenessCutoff string) (int, error)
	FindNextBackfillJob(ctx context.Context, livenessCutoff string) (*domain.BackfillJob, error)
	ClaimBackfillJob(ctx context.Context, jobID int64, currentStatus string, nextRetry int) (bool, error)
	UpdateBackfillProgress(ctx context.Context, jobID int64, lastPage, totalPage, pagesFetched, recordsUpserted int) error
	FinishBackfillJob(ctx context.Context, jobID int64, status string, lastPage, totalPage, pagesFetched, recordsUpserted int, finishedAt *string) error
	FailBackfillJob(ctx context.Context, jobID int64, errorMsg string) error
}

// MySQLBackfillRepository implements BackfillRepository on MySQL 8.x.
type MySQLBackfillRepository struct {
	db  *sqlx.DB
	now func() string
}

// NewBackfillRepository creates a new MySQLBackfillRepository.
func NewBackfillRepository(db *sqlx.DB) *MySQLBackfillRepository {
	return &MySQLBackfillRepository{
		db:  db,
		now: clock.NowISOWIB,
	}
}

// CountActiveBackfillJobs counts running jobs whose heartbeat updated_at >= livenessCutoff.
func (r *MySQLBackfillRepository) CountActiveBackfillJobs(ctx context.Context, livenessCutoff string) (int, error) {
	var cnt int
	err := r.db.GetContext(ctx, &cnt,
		`SELECT COUNT(*) AS cnt FROM backfill_queue WHERE status = 'running' AND updated_at >= ?`,
		livenessCutoff,
	)
	if err != nil {
		return 0, fmt.Errorf("count active backfill jobs: %w", err)
	}
	return cnt, nil
}

// FindNextBackfillJob picks crashed running jobs first, then retryable failed (<5), then pending.
func (r *MySQLBackfillRepository) FindNextBackfillJob(ctx context.Context, livenessCutoff string) (*domain.BackfillJob, error) {
	var job domain.BackfillJob
	err := r.db.GetContext(ctx, &job,
		`SELECT id,
  DATE_FORMAT(start_date, '%Y-%m-%d') AS start_date,
  DATE_FORMAT(end_date, '%Y-%m-%d') AS end_date,
  status, last_page, total_page, pages_fetched, records_upserted, retry_count
FROM backfill_queue
WHERE (status = 'running' AND updated_at < ?)
   OR (status = 'failed' AND retry_count < 5)
   OR status = 'pending'
ORDER BY CASE
  WHEN status = 'running' THEN 0
  WHEN status = 'failed' THEN 1
  ELSE 2
END, id ASC
LIMIT 1`,
		livenessCutoff,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find next backfill job: %w", err)
	}
	return &job, nil
}

// ClaimBackfillJob atomically transitions a job to 'running' using optimistic status check.
func (r *MySQLBackfillRepository) ClaimBackfillJob(ctx context.Context, jobID int64, currentStatus string, nextRetry int) (bool, error) {
	now := r.now()
	res, err := r.db.ExecContext(ctx,
		`UPDATE backfill_queue
SET status = 'running',
    retry_count = ?,
    started_at = COALESCE(started_at, ?),
    updated_at = ?
WHERE id = ? AND status = ?`,
		nextRetry, now, now, jobID, currentStatus,
	)
	if err != nil {
		return false, fmt.Errorf("claim backfill job %d: %w", jobID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}

// UpdateBackfillProgress records batch progress and refreshes updated_at heartbeat.
func (r *MySQLBackfillRepository) UpdateBackfillProgress(ctx context.Context, jobID int64, lastPage, totalPage, pagesFetched, recordsUpserted int) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE backfill_queue
SET last_page = ?, total_page = ?, pages_fetched = ?, records_upserted = ?, updated_at = ?
WHERE id = ?`,
		lastPage, totalPage, pagesFetched, recordsUpserted, r.now(), jobID,
	)
	if err != nil {
		return fmt.Errorf("update backfill job %d progress: %w", jobID, err)
	}
	return nil
}

// FinishBackfillJob marks a job as 'done' or returns it to 'pending' when partial.
func (r *MySQLBackfillRepository) FinishBackfillJob(ctx context.Context, jobID int64, status string, lastPage, totalPage, pagesFetched, recordsUpserted int, finishedAt *string) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE backfill_queue
SET status = ?,
    last_page = ?,
    total_page = ?,
    pages_fetched = ?,
    records_upserted = ?,
    finished_at = ?,
    updated_at = ?,
    error_message = NULL
WHERE id = ?`,
		status, lastPage, totalPage, pagesFetched, recordsUpserted, finishedAt, r.now(), jobID,
	)
	if err != nil {
		return fmt.Errorf("finish backfill job %d: %w", jobID, err)
	}
	return nil
}

// FailBackfillJob marks a backfill job as failed with truncated error message.
func (r *MySQLBackfillRepository) FailBackfillJob(ctx context.Context, jobID int64, errorMsg string) error {
	if len(errorMsg) > 1000 {
		errorMsg = errorMsg[:1000]
	}
	now := r.now()
	_, err := r.db.ExecContext(ctx,
		`UPDATE backfill_queue SET status = 'failed', error_message = ?, finished_at = ?, updated_at = ? WHERE id = ?`,
		errorMsg, now, now, jobID,
	)
	if err != nil {
		return fmt.Errorf("fail backfill job %d: %w", jobID, err)
	}
	return nil
}
