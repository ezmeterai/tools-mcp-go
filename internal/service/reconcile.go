package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/integration/easywa"
	"github.com/ezmeterai/mcp-go/internal/integration/flip"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/ezmeterai/mcp-go/internal/repository/recon"
	"github.com/ezmeterai/mcp-go/internal/repository/sys"
	"golang.org/x/sync/errgroup"
)

// IsNumericFlipLinkID checks whether val is a numeric Flip link_id (>= 5 digits).
func IsNumericFlipLinkID(val string) bool {
	return domain.IsNumericFlipLinkID(val)
}

// ExtractNumericFlipLinkID extracts numeric Flip link_id from payment_details or reference.
func ExtractNumericFlipLinkID(paymentDetails json.RawMessage, reference *string) *string {
	return domain.ExtractNumericFlipLinkID(paymentDetails, reference)
}

// ReconcileService orchestrates daily and per-invoice reconciliation between Flip and ezmeterai.
type ReconcileService struct {
	reconFlip  recon.FlipPaymentRepository
	reconRepo  recon.ReconciliationRepository
	sysOrders  sys.OrdersRepository
	flipClient flip.Client
	notifier   easywa.Notifier
	clk        clock.Clock
}

// NewReconcileService creates a ReconcileService.
func NewReconcileService(
	reconFlip recon.FlipPaymentRepository,
	reconRepo recon.ReconciliationRepository,
	sysOrders sys.OrdersRepository,
	flipClient flip.Client,
	notifier easywa.Notifier,
	clk clock.Clock,
) *ReconcileService {
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &ReconcileService{
		reconFlip:  reconFlip,
		reconRepo:  reconRepo,
		sysOrders:  sysOrders,
		flipClient: flipClient,
		notifier:   notifier,
		clk:        clk,
	}
}

// RunDailyReconciliation reconciles Flip SUCCESSFUL payments against paid ezmeterai orders for targetDate (default H-1 WIB).
func (s *ReconcileService) RunDailyReconciliation(
	ctx context.Context,
	targetDateArg string,
	notify bool,
) (domain.DailyReconciliationResult, error) {
	targetDate := strings.TrimSpace(targetDateArg)
	if targetDate == "" {
		today := clock.TodayWIBFrom(s.clk.Now())
		var err error
		targetDate, err = clock.AddDaysWIB(today, -1)
		if err != nil {
			return domain.DailyReconciliationResult{}, err
		}
	}

	rng, err := clock.WIBDateToMysqlLookupRange(targetDate)
	if err != nil {
		return domain.DailyReconciliationResult{}, err
	}

	// 1. Flip SUCCESSFUL rows completed on targetDate (WIB)
	pgRows, err := s.reconFlip.GetFlipSuccessfulForDate(ctx, targetDate)
	if err != nil {
		return domain.DailyReconciliationResult{}, err
	}

	pgRefIDs := make([]string, 0, len(pgRows))
	pgLinkIDs := make([]string, 0, len(pgRows)*2)
	for _, r := range pgRows {
		if r.ReferenceID != nil && *r.ReferenceID != "" {
			pgRefIDs = append(pgRefIDs, *r.ReferenceID)
		}
		if r.LinkID != "" {
			pgLinkIDs = append(pgLinkIDs, r.LinkID)
		}
		if r.ID != "" {
			pgLinkIDs = append(pgLinkIDs, r.ID)
		}
	}

	// 2. Query ezmeterai DB
	sysPaidOnDate, err := s.sysOrders.GetPaidFlipOrdersForDate(ctx, rng.WIBStart, rng.WIBEnd)
	if err != nil {
		return domain.DailyReconciliationResult{}, err
	}

	sysByKey := make(map[string]domain.SysOrder, len(sysPaidOnDate)*2)
	putSysByKey := func(key string, row domain.SysOrder) {
		if existing, ok := sysByKey[key]; ok && existing.OrderStatus == "paid" && row.OrderStatus != "paid" {
			return
		}
		sysByKey[key] = row
	}
	for _, r := range sysPaidOnDate {
		putSysByKey("inv:"+r.InvoiceID, r)
		if r.LinkID != nil && *r.LinkID != "" {
			putSysByKey("link:"+*r.LinkID, r)
		}
	}

	var missingInvs, missingLinks []string
	seenMissInv := make(map[string]struct{})
	for _, inv := range pgRefIDs {
		if _, ok := sysByKey["inv:"+inv]; !ok {
			if _, dup := seenMissInv[inv]; !dup {
				seenMissInv[inv] = struct{}{}
				missingInvs = append(missingInvs, inv)
			}
		}
	}
	seenMissLink := make(map[string]struct{})
	for _, lid := range pgLinkIDs {
		if _, ok := sysByKey["link:"+lid]; !ok {
			if _, dup := seenMissLink[lid]; !dup {
				seenMissLink[lid] = struct{}{}
				missingLinks = append(missingLinks, lid)
			}
		}
	}

	if len(missingInvs) > 0 {
		found, err := s.sysOrders.LookupOrdersByInvoiceIDs(ctx, missingInvs)
		if err != nil {
			return domain.DailyReconciliationResult{}, err
		}
		for _, row := range found {
			putSysByKey("inv:"+row.InvoiceID, row)
			if row.LinkID != nil && *row.LinkID != "" {
				putSysByKey("link:"+*row.LinkID, row)
			}
		}
	}
	if len(missingLinks) > 0 {
		found, err := s.sysOrders.LookupOrdersByReferences(ctx, missingLinks)
		if err != nil {
			return domain.DailyReconciliationResult{}, err
		}
		for _, row := range found {
			putSysByKey("inv:"+row.InvoiceID, row)
			if row.LinkID != nil && *row.LinkID != "" {
				putSysByKey("link:"+*row.LinkID, row)
			}
		}
	}

	var (
		matchedCount        int
		pgOnlyCount         int
		sysOnlyCount        int
		amountMismatchCount int
		discrepancies       []domain.ReconciliationItemInput
	)
	matchedOrderIDs := make(map[int64]struct{})
	matchedPGIDs := make(map[string]struct{})

	// Pass 1: Flip SUCCESSFUL -> System
	for _, pg := range pgRows {
		var sysMatch *domain.SysOrder
		if pg.ReferenceID != nil && *pg.ReferenceID != "" {
			if hit, ok := sysByKey["inv:"+*pg.ReferenceID]; ok {
				h := hit
				sysMatch = &h
			}
		}
		if sysMatch == nil {
			if hit, ok := sysByKey["link:"+pg.LinkID]; ok {
				h := hit
				sysMatch = &h
			}
		}
		if sysMatch == nil {
			if hit, ok := sysByKey["link:"+pg.ID]; ok {
				h := hit
				sysMatch = &h
			}
		}

		pgCompleted := pg.CompletedAt
		if pgCompleted == nil {
			c := pg.CreatedAt
			pgCompleted = &c
		}
		pgID := pg.ID
		pgLinkID := pg.LinkID
		pgStatus := pg.Status
		pgAmt := pg.Amount

		if sysMatch == nil || sysMatch.OrderStatus != "paid" {
			pgOnlyCount++
			note := "CRITICAL: Transaksi SUCCESSFUL di Flip, tetapi order tidak ditemukan di sistem ezmeterai. Cek manual & buat/perbaiki order."
			var ordID *int64
			var sysStatus *string
			var sysAmt *int64
			var paidAt *string
			if sysMatch != nil {
				note = fmt.Sprintf("CRITICAL: Transaksi SUCCESSFUL di Flip, tetapi status order di ezmeterai masih '%s'. Kemungkinan callback gagal — admin perlu verifikasi & ubah status manual.", sysMatch.OrderStatus)
				oid := sysMatch.OrderID
				st := sysMatch.OrderStatus
				amt := sysMatch.Total
				ordID = &oid
				sysStatus = &st
				sysAmt = &amt
				paidAt = sysMatch.PaidAtWIB
			}
			discrepancies = append(discrepancies, domain.ReconciliationItemInput{
				Category:    domain.CategoryPGOnlyOrUnpaidInSys,
				Severity:    domain.SeverityCritical,
				ActionNote:  note,
				PGID:        &pgID,
				LinkID:      &pgLinkID,
				ReferenceID: pg.ReferenceID,
				OrderID:     ordID,
				PGStatus:    &pgStatus,
				SysStatus:   sysStatus,
				PGAmount:    &pgAmt,
				SysAmount:   sysAmt,
				CompletedAt: pgCompleted,
				PaidAt:      paidAt,
			})
			continue
		}

		if _, dup := matchedOrderIDs[sysMatch.OrderID]; dup {
			pgOnlyCount++
			oid := sysMatch.OrderID
			st := sysMatch.OrderStatus
			amt := sysMatch.Total
			discrepancies = append(discrepancies, domain.ReconciliationItemInput{
				Category:    domain.CategoryPGOnlyOrUnpaidInSys,
				Severity:    domain.SeverityCritical,
				ActionNote:  fmt.Sprintf("CRITICAL: Transaksi SUCCESSFUL ganda di Flip untuk order yang sudah matched (order_id=%d, invoice=%s). Wajib audit manual potensi pembayaran ganda!", sysMatch.OrderID, sysMatch.InvoiceID),
				PGID:        &pgID,
				LinkID:      &pgLinkID,
				ReferenceID: pg.ReferenceID,
				OrderID:     &oid,
				PGStatus:    &pgStatus,
				SysStatus:   &st,
				PGAmount:    &pgAmt,
				SysAmount:   &amt,
				CompletedAt: pgCompleted,
				PaidAt:      sysMatch.PaidAtWIB,
			})
			continue
		}

		matchedOrderIDs[sysMatch.OrderID] = struct{}{}
		matchedPGIDs[pg.ID] = struct{}{}
		if pg.Amount != sysMatch.Total {
			amountMismatchCount++
			oid := sysMatch.OrderID
			st := sysMatch.OrderStatus
			amt := sysMatch.Total
			discrepancies = append(discrepancies, domain.ReconciliationItemInput{
				Category:    domain.CategoryAmountMismatch,
				Severity:    domain.SeverityWarning,
				ActionNote:  fmt.Sprintf("Nominal berbeda: Flip=%d, ezmeterai=%d. Cek fee/diskon manual.", pg.Amount, sysMatch.Total),
				PGID:        &pgID,
				LinkID:      &pgLinkID,
				ReferenceID: pg.ReferenceID,
				OrderID:     &oid,
				PGStatus:    &pgStatus,
				SysStatus:   &st,
				PGAmount:    &pgAmt,
				SysAmount:   &amt,
				CompletedAt: pgCompleted,
				PaidAt:      sysMatch.PaidAtWIB,
			})
		} else {
			matchedCount++
		}
	}

	// Pass 2: System Paid on targetDate -> Flip (catch missing/non-SUCCESSFUL in PG)
	var unmatchedSys []domain.SysOrder
	for _, sysOrd := range sysPaidOnDate {
		if _, ok := matchedOrderIDs[sysOrd.OrderID]; !ok {
			unmatchedSys = append(unmatchedSys, sysOrd)
		}
	}

	if len(unmatchedSys) > 0 {
		refIDs := make([]string, 0, len(unmatchedSys))
		linkIDs := make([]string, 0, len(unmatchedSys))
		for _, u := range unmatchedSys {
			refIDs = append(refIDs, u.InvoiceID)
			if u.LinkID != nil && *u.LinkID != "" {
				linkIDs = append(linkIDs, *u.LinkID)
			}
		}

		extraPG, err := s.reconFlip.FindFlipPaymentsByKeys(ctx, refIDs, linkIDs)
		if err != nil {
			return domain.DailyReconciliationResult{}, err
		}

		extraMap := make(map[string]domain.PgFlipPayment)
		putExtraPG := func(key string, row domain.PgFlipPayment) {
			existing, ok := extraMap[key]
			if !ok || shouldPreferPG(existing, row) {
				extraMap[key] = row
			}
		}
		for _, r := range extraPG {
			if r.ReferenceID != nil && *r.ReferenceID != "" {
				putExtraPG("inv:"+*r.ReferenceID, r)
			}
			putExtraPG("link:"+r.LinkID, r)
			putExtraPG("link:"+r.ID, r)
		}

		for _, sysOrd := range unmatchedSys {
			if _, ok := matchedOrderIDs[sysOrd.OrderID]; ok {
				continue
			}

			var pgByInv, pgByLink *domain.PgFlipPayment
			if hit, ok := extraMap["inv:"+sysOrd.InvoiceID]; ok {
				h := hit
				pgByInv = &h
			}
			if sysOrd.LinkID != nil && *sysOrd.LinkID != "" {
				if hit, ok := extraMap["link:"+*sysOrd.LinkID]; ok {
					h := hit
					pgByLink = &h
				}
			}

			var pg *domain.PgFlipPayment
			switch {
			case pgByInv != nil && pgByInv.Status == "SUCCESSFUL":
				pg = pgByInv
			case pgByLink != nil && pgByLink.Status == "SUCCESSFUL":
				pg = pgByLink
			case pgByInv != nil:
				pg = pgByInv
			default:
				pg = pgByLink
			}

			if pg != nil && pg.Status == "SUCCESSFUL" {
				if _, alreadyMatched := matchedPGIDs[pg.ID]; !alreadyMatched {
					matchedOrderIDs[sysOrd.OrderID] = struct{}{}
					matchedPGIDs[pg.ID] = struct{}{}
					if pg.Amount != sysOrd.Total {
						amountMismatchCount++
						pgID := pg.ID
						pgLink := pg.LinkID
						pgStatus := pg.Status
						pgAmt := pg.Amount
						pgComp := pg.CompletedAt
						if pgComp == nil {
							c := pg.CreatedAt
							pgComp = &c
						}
						oid := sysOrd.OrderID
						st := sysOrd.OrderStatus
						amt := sysOrd.Total
						discrepancies = append(discrepancies, domain.ReconciliationItemInput{
							Category:    domain.CategoryAmountMismatch,
							Severity:    domain.SeverityWarning,
							ActionNote:  fmt.Sprintf("Nominal berbeda (lintas hari): Flip=%d, ezmeterai=%d.", pg.Amount, sysOrd.Total),
							PGID:        &pgID,
							LinkID:      &pgLink,
							ReferenceID: pg.ReferenceID,
							OrderID:     &oid,
							PGStatus:    &pgStatus,
							SysStatus:   &st,
							PGAmount:    &pgAmt,
							SysAmount:   &amt,
							CompletedAt: pgComp,
							PaidAt:      sysOrd.PaidAtWIB,
						})
					} else {
						matchedCount++
					}
					continue
				}
			}

			sysOnlyCount++
			var note string
			var pgID, pgLink, pgStatus, pgComp *string
			var pgAmt *int64
			if pg == nil {
				note = "CRITICAL: Order berstatus PAID di ezmeterai (provider flip), tetapi transaksi tidak ditemukan di Flip. Wajib audit manual!"
				pgLink = sysOrd.LinkID
			} else {
				id := pg.ID
				lk := pg.LinkID
				st := pg.Status
				amt := pg.Amount
				pgID = &id
				pgLink = &lk
				pgStatus = &st
				pgAmt = &amt
				if pg.CompletedAt != nil {
					pgComp = pg.CompletedAt
				} else {
					c := pg.CreatedAt
					pgComp = &c
				}
				if pg.Status == "SUCCESSFUL" {
					note = fmt.Sprintf("CRITICAL: Order berstatus PAID di ezmeterai, tetapi transaksi Flip (%s) sudah ter-match ke order lain. Wajib audit manual!", pg.ID)
				} else {
					note = fmt.Sprintf("CRITICAL: Order berstatus PAID di ezmeterai, tetapi status di Flip masih '%s' (bukan SUCCESSFUL). Wajib audit manual!", pg.Status)
				}
			}

			inv := sysOrd.InvoiceID
			oid := sysOrd.OrderID
			sysSt := sysOrd.OrderStatus
			sysAmt := sysOrd.Total
			discrepancies = append(discrepancies, domain.ReconciliationItemInput{
				Category:    domain.CategorySysOnlyOrNotSuccessPG,
				Severity:    domain.SeverityCritical,
				ActionNote:  note,
				PGID:        pgID,
				LinkID:      pgLink,
				ReferenceID: &inv,
				OrderID:     &oid,
				PGStatus:    pgStatus,
				SysStatus:   &sysSt,
				PGAmount:    pgAmt,
				SysAmount:   &sysAmt,
				CompletedAt: pgComp,
				PaidAt:      sysOrd.PaidAtWIB,
			})
		}
	}

	var pgSuccessAmount int64
	for _, r := range pgRows {
		pgSuccessAmount += r.Amount
	}
	var sysPaidAmount int64
	for _, r := range sysPaidOnDate {
		sysPaidAmount += r.Total
	}

	status := domain.RunStatusMatched
	if pgOnlyCount > 0 || sysOnlyCount > 0 || amountMismatchCount > 0 {
		status = domain.RunStatusMismatch
	}

	summaryJSON := map[string]any{
		"targetDate":          targetDate,
		"pgSuccessCount":      len(pgRows),
		"pgSuccessAmount":     pgSuccessAmount,
		"sysPaidCount":        len(sysPaidOnDate),
		"sysPaidAmount":       sysPaidAmount,
		"matchedCount":        matchedCount,
		"pgOnlyCount":         pgOnlyCount,
		"sysOnlyCount":        sysOnlyCount,
		"amountMismatchCount": amountMismatchCount,
		"status":              string(status),
	}

	notified := false
	var notifiedAt *string
	// Notify EasyWA only on mismatch
	if notify && status == domain.RunStatusMismatch && s.notifier != nil {
		waMessage := buildDailyReconWAMessage(
			targetDate,
			status,
			len(pgRows),
			pgSuccessAmount,
			len(sysPaidOnDate),
			sysPaidAmount,
			matchedCount,
			pgOnlyCount,
			sysOnlyCount,
			amountMismatchCount,
			discrepancies,
		)
		sent, _ := s.notifier.SendGroupMessage(ctx, waMessage)
		notified = sent
		if sent {
			nowStr := clock.FormatISOWIB(s.clk.Now())
			notifiedAt = &nowStr
		}
	}

	runID, err := s.reconRepo.SaveReconciliationResult(ctx, domain.ReconciliationSummaryInput{
		TargetDate:          targetDate,
		PGSuccessCount:      len(pgRows),
		PGSuccessAmount:     pgSuccessAmount,
		SysPaidCount:        len(sysPaidOnDate),
		SysPaidAmount:       sysPaidAmount,
		MatchedCount:        matchedCount,
		PGOnlyCount:         pgOnlyCount,
		SysOnlyCount:        sysOnlyCount,
		AmountMismatchCount: amountMismatchCount,
		Status:              status,
		SummaryJSON:         summaryJSON,
		NotifiedAt:          notifiedAt,
	}, discrepancies)
	if err != nil {
		return domain.DailyReconciliationResult{}, err
	}

	return domain.DailyReconciliationResult{
		RunID:               runID,
		Notified:            notified,
		TargetDate:          targetDate,
		PGSuccessCount:      len(pgRows),
		PGSuccessAmount:     pgSuccessAmount,
		SysPaidCount:        len(sysPaidOnDate),
		SysPaidAmount:       sysPaidAmount,
		MatchedCount:        matchedCount,
		PGOnlyCount:         pgOnlyCount,
		SysOnlyCount:        sysOnlyCount,
		AmountMismatchCount: amountMismatchCount,
		Status:              status,
		DiscrepanciesCount:  len(discrepancies),
	}, nil
}

// ReconcileByInvoices checks specific invoices against DB + live Flip API and auto-resolves matching items.
func (s *ReconcileService) ReconcileByInvoices(ctx context.Context, invoiceIDsArg []string) ([]domain.InvoiceReconciliationResult, error) {
	seen := make(map[string]struct{}, len(invoiceIDsArg))
	invoiceIDs := make([]string, 0, len(invoiceIDsArg))
	for _, raw := range invoiceIDsArg {
		t := strings.TrimSpace(raw)
		if t == "" {
			continue
		}
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			invoiceIDs = append(invoiceIDs, t)
		}
	}
	if len(invoiceIDs) == 0 {
		return nil, errors.New("invoice_id tidak boleh kosong.")
	}

	sysRowsAll, err := s.sysOrders.GetOrderDetailsByInvoiceIDs(ctx, invoiceIDs)
	if err != nil {
		return nil, err
	}

	sysRowsByInv := make(map[string][]domain.SysOrderWithPayment)
	for _, row := range sysRowsAll {
		sysRowsByInv[row.InvoiceID] = append(sysRowsByInv[row.InvoiceID], row)
	}

	type invMeta struct {
		sysRaw               *domain.SysOrderWithPayment
		isFlipProvider       bool
		numericLinkIDFromSys *string
		sys                  *domain.SysOrder
		sysLinks             []string
	}

	var allSysLinks []string
	metaByInv := make(map[string]invMeta, len(invoiceIDs))

	for _, invoiceID := range invoiceIDs {
		rows := sysRowsByInv[invoiceID]
		sysRaw := pickBestSysOrderWithPayment(rows)
		isFlip := sysRaw != nil && sysRaw.Provider != nil && *sysRaw.Provider == "flip"

		var numericLinkID *string
		if isFlip {
			var pd []byte
			if sysRaw.PaymentDetails != nil {
				pd = []byte(*sysRaw.PaymentDetails)
			}
			numericLinkID = domain.ExtractNumericFlipLinkID(pd, sysRaw.Reference)
		}

		var sysOrd *domain.SysOrder
		var sysLinks []string
		if sysRaw != nil {
			linkID := numericLinkID
			if linkID == nil && isFlip && sysRaw.Reference != nil && *sysRaw.Reference != "" {
				r := *sysRaw.Reference
				linkID = &r
			}
			sysOrd = &domain.SysOrder{
				OrderID:     sysRaw.OrderID,
				InvoiceID:   sysRaw.InvoiceID,
				OrderStatus: sysRaw.OrderStatus,
				Total:       sysRaw.Total,
				LinkID:      linkID,
				PaidAtWIB:   clock.FormatMysqlLiteralTimestamp(sysRaw.PaidAt),
			}
		}

		if isFlip {
			linkSeen := make(map[string]struct{})
			for _, cand := range []*string{numericLinkID, sysRaw.Reference} {
				if cand != nil && *cand != "" {
					if _, ok := linkSeen[*cand]; !ok {
						linkSeen[*cand] = struct{}{}
						sysLinks = append(sysLinks, *cand)
					}
				}
			}
		}
		allSysLinks = append(allSysLinks, sysLinks...)
		metaByInv[invoiceID] = invMeta{
			sysRaw:               sysRaw,
			isFlipProvider:       isFlip,
			numericLinkIDFromSys: numericLinkID,
			sys:                  sysOrd,
			sysLinks:             sysLinks,
		}
	}

	pgAll, err := s.reconFlip.FindFlipPaymentsByKeys(ctx, invoiceIDs, allSysLinks)
	if err != nil {
		return nil, err
	}

	pgByRef := make(map[string][]domain.PgFlipPayment)
	pgByLink := make(map[string][]domain.PgFlipPayment)
	for _, r := range pgAll {
		if r.ReferenceID != nil && *r.ReferenceID != "" {
			pgByRef[*r.ReferenceID] = append(pgByRef[*r.ReferenceID], r)
		}
		if r.LinkID != "" {
			pgByLink[r.LinkID] = append(pgByLink[r.LinkID], r)
		}
		if r.ID != "" {
			pgByLink[r.ID] = append(pgByLink[r.ID], r)
		}
	}

	results := make([]domain.InvoiceReconciliationResult, len(invoiceIDs))
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(5)

	for idx, invoiceID := range invoiceIDs {
		idx, invoiceID := idx, invoiceID
		g.Go(func() error {
			meta := metaByInv[invoiceID]
			candMap := make(map[string]domain.PgFlipPayment)
			for _, r := range pgByRef[invoiceID] {
				candMap[r.ID] = r
			}
			for _, link := range meta.sysLinks {
				for _, r := range pgByLink[link] {
					candMap[r.ID] = r
				}
			}

			candidates := make([]domain.PgFlipPayment, 0, len(candMap))
			for _, r := range candMap {
				candidates = append(candidates, r)
			}
			pg := pickBestPG(candidates)
			liveChecked := false
			liveError := ""

			// 3. Live check via Flip API if local mirror does not yet show SUCCESSFUL
			if (pg == nil || pg.Status != "SUCCESSFUL") && (meta.isFlipProvider || pg != nil) {
				var numericLinkID *string
				if pg != nil && domain.IsNumericFlipLinkID(pg.LinkID) {
					trimmed := strings.TrimSpace(pg.LinkID)
					numericLinkID = &trimmed
				} else if meta.numericLinkIDFromSys != nil {
					numericLinkID = meta.numericLinkIDFromSys
				}
				if numericLinkID != nil && s.flipClient != nil {
					liveChecked = true
					liveRes, lErr := s.flipClient.FetchSingleLinkPayments(gCtx, *numericLinkID)
					if lErr != nil {
						liveError = lErr.Error()
					} else if len(liveRes.Data) > 0 {
						if _, uErr := s.reconFlip.UpsertFlipPayments(gCtx, liveRes.Data); uErr != nil {
							return uErr
						}
						lookupLinks := append(append([]string{}, meta.sysLinks...), *numericLinkID)
						refreshed, fErr := s.reconFlip.FindFlipPaymentsByKeys(gCtx, []string{invoiceID}, lookupLinks)
						if fErr != nil {
							return fErr
						}
						pg = pickBestPG(refreshed)
					}
				}
			}

			var flipSummary *domain.ReconFlipSummary
			if pg != nil {
				flipSummary = &domain.ReconFlipSummary{
					ID:               pg.ID,
					LinkID:           pg.LinkID,
					ReferenceID:      pg.ReferenceID,
					Status:           pg.Status,
					Amount:           pg.Amount,
					CompletedAt:      pg.CompletedAt,
					SettlementStatus: pg.SettlementStatus,
					SettlementDate:   pg.SettlementDate,
				}
			}

			var sysSummary *domain.ReconSysSummary
			if meta.sys != nil {
				var prov, ref *string
				if meta.sysRaw != nil {
					prov = meta.sysRaw.Provider
					if meta.sysRaw.Reference != nil && *meta.sysRaw.Reference != "" {
						ref = meta.sysRaw.Reference
					}
				}
				sysSummary = &domain.ReconSysSummary{
					OrderID:     meta.sys.OrderID,
					InvoiceID:   meta.sys.InvoiceID,
					OrderStatus: meta.sys.OrderStatus,
					Provider:    prov,
					Total:       meta.sys.Total,
					LinkID:      meta.sys.LinkID,
					Reference:   ref,
					PaidAtWIB:   meta.sys.PaidAtWIB,
				}
			}

			var pgIDPtr *string
			if pg != nil {
				id := pg.ID
				pgIDPtr = &id
			}
			var orderIDPtr *int64
			if meta.sysRaw != nil {
				oid := meta.sysRaw.OrderID
				orderIDPtr = &oid
			}

			// Non-Flip provider without a SUCCESSFUL Flip payment is outside Flip reconciliation scope
			if meta.sysRaw != nil && !meta.isFlipProvider && !(pg != nil && pg.Status == "SUCCESSFUL") &&
				(meta.sysRaw.Provider != nil || meta.sysRaw.OrderStatus == "paid") {
				provName := "none"
				if meta.sysRaw.Provider != nil && *meta.sysRaw.Provider != "" {
					provName = *meta.sysRaw.Provider
				}
				resolvedInfo, rErr := s.reconRepo.ResolveReconciliationItemsByInvoice(gCtx, recon.ResolveByInvoiceParams{
					InvoiceID:        invoiceID,
					PGID:             pgIDPtr,
					OrderID:          orderIDPtr,
					Note:             fmt.Sprintf("Order menggunakan provider non-Flip (%s), bukan cakupan rekonsiliasi Flip", provName),
					IncrementMatched: false,
				})
				if rErr != nil {
					return rErr
				}
				cnt := resolvedInfo.ResolvedCount
				results[idx] = domain.InvoiceReconciliationResult{
					InvoiceID:          invoiceID,
					Status:             "NON_FLIP_PROVIDER",
					Provider:           meta.sysRaw.Provider,
					Note:               fmt.Sprintf("Order menggunakan provider '%s' (bukan flip). Bukan mismatch Flip.", provName),
					ResolvedItemsCount: &cnt,
					AffectedDates:      resolvedInfo.AffectedDates,
					LiveChecked:        liveChecked,
					LiveError:          liveError,
					Flip:               flipSummary,
					System:             sysSummary,
				}
				return nil
			}

			// 4. Evaluate match
			noProvOrFlip := meta.isFlipProvider || meta.sysRaw == nil || meta.sysRaw.Provider == nil
			if pg != nil && pg.Status == "SUCCESSFUL" && meta.sys != nil && meta.sys.OrderStatus == "paid" &&
				noProvOrFlip && pg.Amount == meta.sys.Total {
				resolvedInfo, rErr := s.reconRepo.ResolveReconciliationItemsByInvoice(gCtx, recon.ResolveByInvoiceParams{
					InvoiceID:        invoiceID,
					PGID:             pgIDPtr,
					OrderID:          &meta.sys.OrderID,
					Note:             "Flip SUCCESSFUL & ezmeterai paid",
					IncrementMatched: true,
				})
				if rErr != nil {
					return rErr
				}
				cnt := resolvedInfo.ResolvedCount
				results[idx] = domain.InvoiceReconciliationResult{
					InvoiceID:          invoiceID,
					Status:             "MATCHED",
					ResolvedItemsCount: &cnt,
					AffectedDates:      resolvedInfo.AffectedDates,
					LiveChecked:        liveChecked,
					LiveError:          liveError,
					Flip:               flipSummary,
					System:             sysSummary,
				}
				return nil
			}

			// Still mismatch or no active payment
			var category domain.DiscrepancyCategory
			severity := domain.SeverityCritical
			var actionNote string

			switch {
			case pg != nil && pg.Status == "SUCCESSFUL" && meta.sys != nil && meta.sys.OrderStatus == "paid" &&
				meta.sysRaw != nil && meta.sysRaw.Provider != nil && *meta.sysRaw.Provider != "flip":
				category = domain.CategoryPGOnlyOrUnpaidInSys
				severity = domain.SeverityCritical
				actionNote = fmt.Sprintf("CRITICAL: Transaksi SUCCESSFUL di Flip, tetapi order di ezmeterai berstatus PAID dengan provider '%s' (bukan flip). Potensi pembayaran ganda — wajib audit manual!", *meta.sysRaw.Provider)
			case pg != nil && pg.Status == "SUCCESSFUL" && meta.sys != nil && meta.sys.OrderStatus == "paid":
				category = domain.CategoryAmountMismatch
				severity = domain.SeverityWarning
				actionNote = fmt.Sprintf("Nominal berbeda: Flip=%d, ezmeterai=%d. Cek fee/diskon manual.", pg.Amount, meta.sys.Total)
			case pg != nil && pg.Status == "SUCCESSFUL":
				category = domain.CategoryPGOnlyOrUnpaidInSys
				if meta.sys == nil {
					actionNote = "CRITICAL: Transaksi SUCCESSFUL di Flip, tetapi order tidak ditemukan di sistem ezmeterai. Cek manual & buat/perbaiki order."
				} else {
					actionNote = fmt.Sprintf("CRITICAL: Transaksi SUCCESSFUL di Flip, tetapi status order di ezmeterai masih '%s'. Kemungkinan callback gagal — admin perlu verifikasi & ubah status manual.", meta.sys.OrderStatus)
				}
			case meta.sys != nil && meta.isFlipProvider && meta.sys.OrderStatus == "paid":
				category = domain.CategorySysOnlyOrNotSuccessPG
				if pg == nil {
					actionNote = "CRITICAL: Order berstatus PAID di ezmeterai (provider flip), tetapi transaksi tidak ditemukan di Flip. Wajib audit manual!"
				} else {
					actionNote = fmt.Sprintf("CRITICAL: Order berstatus PAID di ezmeterai, tetapi status di Flip masih '%s' (bukan SUCCESSFUL). Wajib audit manual!", pg.Status)
				}
			default:
				pgSt := "NONE"
				if pg != nil {
					pgSt = pg.Status
				}
				sysSt := "NONE"
				if meta.sys != nil {
					sysSt = meta.sys.OrderStatus
				}
				var sysOrdID *int64
				if meta.sys != nil {
					oid := meta.sys.OrderID
					sysOrdID = &oid
				}
				resolvedInfo, rErr := s.reconRepo.ResolveReconciliationItemsByInvoice(gCtx, recon.ResolveByInvoiceParams{
					InvoiceID:        invoiceID,
					PGID:             pgIDPtr,
					OrderID:          sysOrdID,
					Note:             fmt.Sprintf("Tidak ada sisi paid/SUCCESSFUL (PG=%s, SYS=%s)", pgSt, sysSt),
					IncrementMatched: false,
				})
				if rErr != nil {
					return rErr
				}
				cnt := resolvedInfo.ResolvedCount
				results[idx] = domain.InvoiceReconciliationResult{
					InvoiceID:          invoiceID,
					Status:             "NO_ACTIVE_PAYMENT",
					ResolvedItemsCount: &cnt,
					AffectedDates:      resolvedInfo.AffectedDates,
					LiveChecked:        liveChecked,
					LiveError:          liveError,
					Flip:               flipSummary,
					System:             sysSummary,
				}
				return nil
			}

			var pgStatusPtr, sysStatusPtr *string
			if pg != nil {
				st := pg.Status
				pgStatusPtr = &st
			}
			var sysOrdID *int64
			if meta.sys != nil {
				st := meta.sys.OrderStatus
				sysStatusPtr = &st
				oid := meta.sys.OrderID
				sysOrdID = &oid
			}
			updatedOpen, uErr := s.reconRepo.UpdateOpenReconciliationItemsByInvoice(gCtx, recon.UpdateOpenItemsParams{
				InvoiceID:  invoiceID,
				PGID:       pgIDPtr,
				OrderID:    sysOrdID,
				PGStatus:   pgStatusPtr,
				SysStatus:  sysStatusPtr,
				ActionNote: actionNote,
			})
			if uErr != nil {
				return uErr
			}

			catCopy := category
			sevCopy := severity
			results[idx] = domain.InvoiceReconciliationResult{
				InvoiceID:             invoiceID,
				Status:                "MISMATCH",
				Category:              &catCopy,
				Severity:              &sevCopy,
				ActionNote:            actionNote,
				UpdatedOpenItemsCount: &updatedOpen,
				LiveChecked:           liveChecked,
				LiveError:             liveError,
				Flip:                  flipSummary,
				System:                sysSummary,
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}
	return results, nil
}

func shouldPreferPG(existing, incoming domain.PgFlipPayment) bool {
	existingSuccess := existing.Status == "SUCCESSFUL"
	incomingSuccess := incoming.Status == "SUCCESSFUL"
	if existingSuccess && !incomingSuccess {
		return false
	}
	if !existingSuccess && incomingSuccess {
		return true
	}
	inTs := incoming.CreatedAt
	if incoming.CompletedAt != nil && *incoming.CompletedAt != "" {
		inTs = *incoming.CompletedAt
	}
	exTs := existing.CreatedAt
	if existing.CompletedAt != nil && *existing.CompletedAt != "" {
		exTs = *existing.CompletedAt
	}
	return inTs > exTs
}

func pickBestPG(rows []domain.PgFlipPayment) *domain.PgFlipPayment {
	if len(rows) == 0 {
		return nil
	}
	best := rows[0]
	for _, r := range rows[1:] {
		if r.Status == "SUCCESSFUL" && best.Status != "SUCCESSFUL" {
			best = r
			continue
		}
		if r.Status == "SUCCESSFUL" && best.Status == "SUCCESSFUL" {
			continue
		}
		if best.Status != "SUCCESSFUL" && r.CreatedAt > best.CreatedAt {
			best = r
		}
	}
	return &best
}

func pickBestSysOrderWithPayment(rows []domain.SysOrderWithPayment) *domain.SysOrderWithPayment {
	if len(rows) == 0 {
		return nil
	}
	var flipRows []domain.SysOrderWithPayment
	for _, r := range rows {
		if r.Provider != nil && *r.Provider == "flip" {
			flipRows = append(flipRows, r)
		}
	}
	for i := range flipRows {
		if flipRows[i].OrderStatus == "paid" {
			return &flipRows[i]
		}
	}
	if len(flipRows) > 0 {
		return &flipRows[0]
	}
	for i := range rows {
		if rows[i].OrderStatus == "paid" {
			return &rows[i]
		}
	}
	return &rows[0]
}

func buildDailyReconWAMessage(
	targetDate string,
	status domain.RunStatus,
	pgCount int,
	pgAmount int64,
	sysCount int,
	sysAmount int64,
	matchedCount, pgOnlyCount, sysOnlyCount, amountMismatchCount int,
	discrepancies []domain.ReconciliationItemInput,
) string {
	lines := []string{
		fmt.Sprintf("*[FLIP RECONCILIATION %s]* — *%s*", targetDate, status),
		fmt.Sprintf("Flip SUCCESSFUL: %d trx (%s)", pgCount, clock.FormatRupiah(pgAmount)),
		fmt.Sprintf("Sistem Paid: %d trx (%s)", sysCount, clock.FormatRupiah(sysAmount)),
		fmt.Sprintf("Matched: %d", matchedCount),
		fmt.Sprintf("PG Only / Unpaid in Sys: %d", pgOnlyCount),
		fmt.Sprintf("Sys Only / Not Success in PG: %d", sysOnlyCount),
		fmt.Sprintf("Amount Mismatch: %d", amountMismatchCount),
	}
	if len(discrepancies) > 0 {
		lines = append(lines, "", "Sample selisih:")
		limit := len(discrepancies)
		if limit > 5 {
			limit = 5
		}
		for _, d := range discrepancies[:limit] {
			key := ""
			switch {
			case d.ReferenceID != nil && *d.ReferenceID != "":
				key = *d.ReferenceID
			case d.LinkID != nil && *d.LinkID != "":
				key = *d.LinkID
			case d.PGID != nil:
				key = *d.PGID
			}
			pgSt := "NONE"
			if d.PGStatus != nil {
				pgSt = *d.PGStatus
			}
			var pgAmt int64
			if d.PGAmount != nil {
				pgAmt = *d.PGAmount
			}
			sysSt := "NONE"
			if d.SysStatus != nil {
				sysSt = *d.SysStatus
			}
			var sysAmt int64
			if d.SysAmount != nil {
				sysAmt = *d.SysAmount
			}
			lines = append(lines, fmt.Sprintf("- [%s] %s | PG=%s(%d) | SYS=%s(%d)", d.Category, key, pgSt, pgAmt, sysSt, sysAmt))
		}
	}
	return strings.Join(lines, "\n")
}
