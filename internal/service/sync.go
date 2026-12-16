package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/integration/flip"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/ezmeterai/mcp-go/internal/repository/recon"
	"golang.org/x/sync/errgroup"
)

// SyncService orchestrates Flip payment synchronization and backfill queue processing.
type SyncService struct {
	reconFlip    recon.FlipPaymentRepository
	syncRepo     recon.SyncRunRepository
	backfillRepo recon.BackfillRepository
	flipClient   flip.Client
	cfg          config.Config
	clk          clock.Clock
}

// NewSyncService creates a SyncService.
func NewSyncService(
	reconFlip recon.FlipPaymentRepository,
	syncRepo recon.SyncRunRepository,
	backfillRepo recon.BackfillRepository,
	flipClient flip.Client,
	cfg config.Config,
	clk clock.Clock,
) *SyncService {
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &SyncService{
		reconFlip:    reconFlip,
		syncRepo:     syncRepo,
		backfillRepo: backfillRepo,
		flipClient:   flipClient,
		cfg:          cfg,
		clk:          clk,
	}
}

// RunRollingSync fetches paginated Flip payments and upserts them into pg_flip_payments with pipelined DB writes.
func (s *SyncService) RunRollingSync(ctx context.Context, opts domain.SyncOptions) (domain.SyncResult, error) {
	lookbackDays := s.cfg.LookbackDays
	if lookbackDays < 1 {
		lookbackDays = 2
	}
	pageSize := s.cfg.FlipPageSize
	if pageSize < 1 {
		pageSize = 200
	}

	if opts.StartFromPage != nil && *opts.StartFromPage < 1 {
		return domain.SyncResult{}, fmt.Errorf("startFromPage must be an integer >= 1, received %d", *opts.StartFromPage)
	}
	if opts.MaxPages != nil && *opts.MaxPages < 1 {
		return domain.SyncResult{}, fmt.Errorf("maxPages must be an integer >= 1, received %d", *opts.MaxPages)
	}
	if opts.KnownTotalPage != nil && *opts.KnownTotalPage < 1 {
		return domain.SyncResult{}, fmt.Errorf("knownTotalPage must be an integer >= 1, received %d", *opts.KnownTotalPage)
	}

	today := clock.TodayWIBFrom(s.clk.Now())
	endDate := today
	if opts.EndDate != nil {
		trimmed := strings.TrimSpace(*opts.EndDate)
		if !clock.IsValidYMDDate(trimmed) {
			return domain.SyncResult{}, fmt.Errorf("endDate is not a valid YYYY-MM-DD calendar date: %q", *opts.EndDate)
		}
		if trimmed < today {
			endDate = trimmed
		}
	}

	var startDate string
	if opts.StartDate != nil {
		trimmed := strings.TrimSpace(*opts.StartDate)
		if !clock.IsValidYMDDate(trimmed) {
			return domain.SyncResult{}, fmt.Errorf("startDate is not a valid YYYY-MM-DD calendar date: %q", *opts.StartDate)
		}
		startDate = trimmed
	} else {
		var err error
		startDate, err = clock.AddDaysWIB(endDate, -lookbackDays)
		if err != nil {
			return domain.SyncResult{}, err
		}
	}

	if startDate > endDate {
		return domain.SyncResult{}, fmt.Errorf("startDate (%s) cannot be greater than endDate (%s)", startDate, endDate)
	}

	// Flip v3 requires end_date > start_date AND rejects end_date > today
	queryEndDate := endDate
	sortType := "sort_asc"
	var stopBeforeDate *string
	if queryEndDate <= startDate {
		nextDay, err := clock.AddDaysWIB(startDate, 1)
		if err != nil {
			return domain.SyncResult{}, err
		}
		if nextDay <= today {
			queryEndDate = nextDay
		} else {
			stopVal := startDate
			stopBeforeDate = &stopVal
			startDate, err = clock.AddDaysWIB(today, -1)
			if err != nil {
				return domain.SyncResult{}, err
			}
			queryEndDate = today
			sortType = "sort_desc"
		}
	}

	var (
		runID             int64
		pagesFetched      = opts.InitialPagesFetched
		recordsUpserted   = opts.InitialRecordsUpserted
		startFromPage     = 1
		runStartPage      = 1
		totalDataReported int
		totalPageReported int
		truncated         bool
		lastPage          int
	)

	explicitResume := opts.StartFromPage != nil && *opts.StartFromPage > 1
	var existingPartial *domain.PartialSyncRun
	if opts.StartFromPage == nil && opts.MaxPages == nil && stopBeforeDate == nil {
		var err error
		existingPartial, err = s.syncRepo.GetLatestPartialDailySync(ctx, startDate, queryEndDate)
		if err != nil {
			return domain.SyncResult{}, err
		}
	}

	wStart := startDate
	wEnd := queryEndDate

	switch {
	case explicitResume:
		var err error
		runID, err = s.syncRepo.CreateSyncRun(ctx, "daily_sync", &wStart, &wEnd)
		if err != nil {
			return domain.SyncResult{}, err
		}
		startFromPage = *opts.StartFromPage
		runStartPage = startFromPage
		lastPage = startFromPage - 1
		if opts.KnownTotalPage != nil {
			totalPageReported = *opts.KnownTotalPage
		}
	case existingPartial != nil:
		runID = existingPartial.ID
		pagesFetched = existingPartial.PagesFetched
		recordsUpserted = existingPartial.RecordsUpserted
		startFromPage = pagesFetched + 1
		if existingPartial.DetailJSON != nil && *existingPartial.DetailJSON != "" {
			var prev struct {
				LastPage          *int `json:"lastPage"`
				TotalDataReported *int `json:"totalDataReported"`
				TotalPageReported *int `json:"totalPageReported"`
			}
			if err := json.Unmarshal([]byte(*existingPartial.DetailJSON), &prev); err == nil {
				if prev.LastPage != nil && *prev.LastPage >= 0 {
					startFromPage = *prev.LastPage + 1
				}
				if prev.TotalDataReported != nil && *prev.TotalDataReported >= 0 {
					totalDataReported = *prev.TotalDataReported
				}
				if prev.TotalPageReported != nil && *prev.TotalPageReported >= 0 {
					totalPageReported = *prev.TotalPageReported
				}
			}
		}
		runStartPage = startFromPage
		lastPage = startFromPage - 1
		if err := s.syncRepo.MarkSyncRunRunning(ctx, runID); err != nil {
			return domain.SyncResult{}, err
		}
	default:
		var err error
		runID, err = s.syncRepo.CreateSyncRun(ctx, "daily_sync", &wStart, &wEnd)
		if err != nil {
			return domain.SyncResult{}, err
		}
	}

	var pendingWriteDone chan error
	waitPendingWrite := func() error {
		if pendingWriteDone == nil {
			return nil
		}
		err := <-pendingWriteDone
		pendingWriteDone = nil
		return err
	}

	failRun := func(cause error) (domain.SyncResult, error) {
		_ = waitPendingWrite()
		msg := cause.Error()
		_ = s.syncRepo.FinishSyncRun(context.Background(), runID, "failed", pagesFetched, recordsUpserted, map[string]any{
			"totalDataReported": totalDataReported,
			"totalPageReported": totalPageReported,
			"pageSize":          pageSize,
			"lastPage":          lastPage,
			"truncated":         truncated,
		}, &msg)
		return domain.SyncResult{}, cause
	}

	stoppedEarlyByDate := false
	needsProbe := (startFromPage == 1 && totalPageReported == 0) ||
		(explicitResume && opts.KnownTotalPage == nil) ||
		(existingPartial != nil && totalPageReported <= 0)

	if needsProbe {
		probePage := startFromPage
		probeRes, err := s.flipClient.FetchPaymentsPage(ctx, flip.FetchPageParams{
			StartDate:  startDate,
			EndDate:    queryEndDate,
			Page:       probePage,
			Pagination: pageSize,
			SortType:   sortType,
		})
		if err != nil {
			return failRun(err)
		}

		pagesFetched++
		totalDataReported = probeRes.TotalData
		totalPageReported = probeRes.TotalPage
		if totalPageReported > 0 {
			lastPage = probePage
			if totalPageReported < lastPage {
				lastPage = totalPageReported
			}
		} else {
			lastPage = 0
		}

		probeRows, reachedOlderRows := filterRowsByStopBeforeDate(probeRes.Data, stopBeforeDate)
		if len(probeRows) > 0 {
			n, err := s.reconFlip.UpsertFlipPayments(ctx, probeRows)
			if err != nil {
				return failRun(err)
			}
			recordsUpserted += n
		}
		if reachedOlderRows || len(probeRes.Data) == 0 {
			stoppedEarlyByDate = true
		}

		if err := s.syncRepo.UpdateSyncRunProgress(ctx, runID, pagesFetched, recordsUpserted, map[string]any{
			"totalDataReported": totalDataReported,
			"totalPageReported": totalPageReported,
			"pageSize":          pageSize,
			"lastPage":          lastPage,
		}); err != nil {
			return failRun(err)
		}
		if opts.OnBatchProgress != nil {
			if err := opts.OnBatchProgress(domain.SyncBatchProgress{
				LastPage:        lastPage,
				TotalPage:       totalPageReported,
				PagesFetched:    pagesFetched,
				RecordsUpserted: recordsUpserted,
			}); err != nil {
				return failRun(err)
			}
		}
		startFromPage = probePage + 1
	}

	thisRunEndPage := totalPageReported
	perRunMaxPages := s.cfg.MaxPagesPerRun
	if opts.MaxPages != nil && *opts.MaxPages > 0 {
		perRunMaxPages = *opts.MaxPages
	}
	if perRunMaxPages > 0 {
		capped := runStartPage + perRunMaxPages - 1
		if capped < thisRunEndPage {
			thisRunEndPage = capped
			truncated = !stoppedEarlyByDate && totalPageReported > capped
		}
	}

	const concurrency = 10
	if !stoppedEarlyByDate && startFromPage <= thisRunEndPage {
		for pStart := startFromPage; pStart <= thisRunEndPage; pStart += concurrency {
			var batchPages []int
			for p := pStart; p < pStart+concurrency && p <= thisRunEndPage; p++ {
				batchPages = append(batchPages, p)
			}

			// Fetch batch in parallel while waiting for previous DB write in parallel.
			var fetchResults []domain.FlipPaymentListResponse
			var fetchErr error

			fetchDone := make(chan struct{})
			go func(pages []int) {
				defer close(fetchDone)
				res := make([]domain.FlipPaymentListResponse, len(pages))
				g, gCtx := errgroup.WithContext(ctx)
				for idx, p := range pages {
					idx, p := idx, p
					g.Go(func() error {
						pageRes, err := s.flipClient.FetchPaymentsPage(gCtx, flip.FetchPageParams{
							StartDate:  startDate,
							EndDate:    queryEndDate,
							Page:       p,
							Pagination: pageSize,
							SortType:   sortType,
						})
						if err != nil {
							return err
						}
						res[idx] = pageRes
						return nil
					})
				}
				fetchErr = g.Wait()
				fetchResults = res
			}(batchPages)

			prevWriteErr := waitPendingWrite()
			<-fetchDone
			if prevWriteErr != nil {
				return failRun(prevWriteErr)
			}
			if fetchErr != nil {
				return failRun(fetchErr)
			}

			var combinedRaw []domain.FlipPaymentItem
			for _, res := range fetchResults {
				combinedRaw = append(combinedRaw, res.Data...)
			}
			combinedRows, reachedOlderRows := filterRowsByStopBeforeDate(combinedRaw, stopBeforeDate)
			batchLen := len(batchPages)
			batchLastPage := batchPages[len(batchPages)-1]

			// Launch background DB upsert for this batch to overlap with next Flip fetch.
			writeCh := make(chan error, 1)
			pendingWriteDone = writeCh
			go func(rows []domain.FlipPaymentItem, bLen, bLast int) {
				if len(rows) > 0 {
					n, err := s.reconFlip.UpsertFlipPayments(ctx, rows)
					if err != nil {
						writeCh <- err
						return
					}
					recordsUpserted += n
				}
				pagesFetched += bLen
				lastPage = bLast
				if err := s.syncRepo.UpdateSyncRunProgress(ctx, runID, pagesFetched, recordsUpserted, map[string]any{
					"totalDataReported": totalDataReported,
					"totalPageReported": totalPageReported,
					"pageSize":          pageSize,
					"lastPage":          lastPage,
					"truncated":         truncated,
				}); err != nil {
					writeCh <- err
					return
				}
				if opts.OnBatchProgress != nil {
					if err := opts.OnBatchProgress(domain.SyncBatchProgress{
						LastPage:        lastPage,
						TotalPage:       totalPageReported,
						PagesFetched:    pagesFetched,
						RecordsUpserted: recordsUpserted,
					}); err != nil {
						writeCh <- err
						return
					}
				}
				writeCh <- nil
			}(combinedRows, batchLen, batchLastPage)

			if reachedOlderRows || len(combinedRaw) == 0 {
				stoppedEarlyByDate = true
				break
			}
		}
	}

	if err := waitPendingWrite(); err != nil {
		return failRun(err)
	}

	if stoppedEarlyByDate {
		truncated = false
	}
	done := stoppedEarlyByDate || totalPageReported == 0 || lastPage >= totalPageReported
	status := "partial"
	if done {
		status = "success"
	}

	detail := map[string]any{
		"totalDataReported": totalDataReported,
		"totalPageReported": totalPageReported,
		"pageSize":          pageSize,
		"lastPage":          lastPage,
		"truncated":         truncated,
		"done":              done,
	}
	if err := s.syncRepo.FinishSyncRun(ctx, runID, status, pagesFetched, recordsUpserted, detail, nil); err != nil {
		return domain.SyncResult{}, err
	}

	return domain.SyncResult{
		RunID:             runID,
		StartDate:         startDate,
		EndDate:           queryEndDate,
		PagesFetched:      pagesFetched,
		RecordsUpserted:   recordsUpserted,
		TotalDataReported: totalDataReported,
		TotalPageReported: totalPageReported,
		PageSize:          pageSize,
		LastPage:          lastPage,
		Truncated:         truncated,
		Done:              done,
	}, nil
}

// RunNextBackfillJob claims and executes the next pending/retryable/stalled job in backfill_queue.
func (s *SyncService) RunNextBackfillJob(ctx context.Context) (domain.BackfillResult, error) {
	livenessCutoff := clock.FormatISOWIB(s.clk.Now().Add(-3 * time.Minute))
	activeCount, err := s.backfillRepo.CountActiveBackfillJobs(ctx, livenessCutoff)
	if err != nil {
		return domain.BackfillResult{}, err
	}
	const maxConcurrent = 2
	if activeCount >= maxConcurrent {
		return domain.BackfillResult{
			Skipped: true,
			Reason:  fmt.Sprintf("max concurrent (%d) backfill already running", maxConcurrent),
		}, nil
	}

	nextJob, err := s.backfillRepo.FindNextBackfillJob(ctx, livenessCutoff)
	if err != nil {
		return domain.BackfillResult{}, err
	}
	if nextJob == nil {
		return domain.BackfillResult{
			Skipped: true,
			Reason:  "no pending/retryable backfill",
		}, nil
	}

	isResume := nextJob.LastPage > 0 && nextJob.TotalPage > 0
	nextRetry := nextJob.RetryCount
	if nextJob.Status != "pending" {
		nextRetry++
	}
	claimed, err := s.backfillRepo.ClaimBackfillJob(ctx, nextJob.ID, nextJob.Status, nextRetry)
	if err != nil {
		return domain.BackfillResult{}, err
	}
	if !claimed {
		return domain.BackfillResult{
			Skipped: true,
			Reason:  "job claimed concurrently",
		}, nil
	}

	startPage := 1
	var knownTotalPage *int
	initialPages := 0
	initialUpserted := 0
	if isResume {
		startPage = nextJob.LastPage + 1
		tp := nextJob.TotalPage
		knownTotalPage = &tp
		initialPages = nextJob.PagesFetched
		initialUpserted = nextJob.RecordsUpserted
	}

	startDate := nextJob.StartDate
	endDate := nextJob.EndDate
	syncRes, err := s.RunRollingSync(ctx, domain.SyncOptions{
		StartDate:              &startDate,
		EndDate:                &endDate,
		StartFromPage:          &startPage,
		KnownTotalPage:         knownTotalPage,
		InitialPagesFetched:    initialPages,
		InitialRecordsUpserted: initialUpserted,
		OnBatchProgress: func(p domain.SyncBatchProgress) error {
			return s.backfillRepo.UpdateBackfillProgress(ctx, nextJob.ID, p.LastPage, p.TotalPage, p.PagesFetched, p.RecordsUpserted)
		},
	})
	if err != nil {
		_ = s.backfillRepo.FailBackfillJob(context.Background(), nextJob.ID, err.Error())
		return domain.BackfillResult{}, err
	}

	nextStatus := "pending"
	var finishedAt *string
	if syncRes.Done {
		nextStatus = "done"
		doneStr := clock.FormatISOWIB(s.clk.Now())
		finishedAt = &doneStr
	}
	totalPage := syncRes.TotalPageReported
	if totalPage == 0 {
		totalPage = nextJob.TotalPage
	}
	if err := s.backfillRepo.FinishBackfillJob(
		ctx,
		nextJob.ID,
		nextStatus,
		syncRes.LastPage,
		totalPage,
		syncRes.PagesFetched,
		syncRes.RecordsUpserted,
		finishedAt,
	); err != nil {
		return domain.BackfillResult{}, err
	}

	return domain.BackfillResult{
		Skipped:         false,
		JobID:           nextJob.ID,
		ResumedFromPage: startPage,
		Sync:            &syncRes,
	}, nil
}

func filterRowsByStopBeforeDate(rawRows []domain.FlipPaymentItem, stopBeforeDate *string) ([]domain.FlipPaymentItem, bool) {
	if stopBeforeDate == nil || *stopBeforeDate == "" {
		return rawRows, false
	}
	cutoff := *stopBeforeDate + " 00:00:00"
	rows := make([]domain.FlipPaymentItem, 0, len(rawRows))
	reachedOlder := false
	for _, r := range rawRows {
		if r.CreatedAt >= cutoff {
			rows = append(rows, r)
		} else if r.CreatedAt != "" {
			reachedOlder = true
		}
	}
	return rows, reachedOlder
}
