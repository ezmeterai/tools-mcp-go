package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/integration/flip"
	"github.com/ezmeterai/mcp-go/internal/repository/recon"
	"github.com/ezmeterai/mcp-go/internal/repository/sys"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

// LiveFlipRow is the compact live payment row returned in search_transaction when live_check=true.
type LiveFlipRow struct {
	ID               string  `json:"id"`
	LinkID           string  `json:"link_id"`
	Status           string  `json:"status"`
	Amount           int64   `json:"amount"`
	CompletedAt      *string `json:"completed_at"`
	SettlementStatus *string `json:"settlement_status"`
	RefNo            *string `json:"ref_no"`
}

// SearchTransactionItem represents one evaluated search result.
type SearchTransactionItem struct {
	Query           string                      `json:"query"`
	Diagnosis       string                      `json:"diagnosis"`
	DiagnosisSource string                      `json:"diagnosis_source,omitempty"`
	Flip            []domain.CompactFlipPayment `json:"flip"`
	System          []domain.SysSearchOrder     `json:"system"`
	Live            any                         `json:"live,omitempty"`
}

// SearchService implements batch transaction search with 2-way cross-fill and live Flip check.
type SearchService struct {
	reconFlip  recon.FlipPaymentRepository
	sysOrders  sys.OrdersRepository
	flipClient flip.Client
}

// NewSearchService creates a SearchService.
func NewSearchService(
	reconFlip recon.FlipPaymentRepository,
	sysOrders sys.OrdersRepository,
	flipClient flip.Client,
) *SearchService {
	return &SearchService{
		reconFlip:  reconFlip,
		sysOrders:  sysOrders,
		flipClient: flipClient,
	}
}

// SearchTransactions looks up up to 25 identifiers across Flip mirror and ezmeterai system DB,
// performs 2-way cross-fill, optional deduplicated live Flip API checks, and evaluates the 12 diagnosis states.
func (s *SearchService) SearchTransactions(ctx context.Context, queriesArg []string, liveCheck bool) ([]SearchTransactionItem, error) {
	seen := make(map[string]struct{}, len(queriesArg))
	queryList := make([]string, 0, len(queriesArg))
	for _, raw := range queriesArg {
		t := strings.TrimSpace(raw)
		if t == "" {
			continue
		}
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			queryList = append(queryList, t)
		}
	}
	if len(queryList) == 0 {
		return nil, errors.New("Isi parameter 'query' atau 'queries' (min 1).")
	}
	if len(queryList) > 25 {
		return nil, errors.New("Maksimal 25 transaksi per panggilan search_transaction.")
	}

	// 1. Batch lookup Flip mirror
	pgRows, err := s.reconFlip.SearchFlipPaymentsByIdentifiers(ctx, queryList)
	if err != nil {
		return nil, err
	}

	// 2. Batch lookup ezmeterai DB
	sysRows, err := s.sysOrders.SearchOrdersByKeys(ctx, queryList)
	if err != nil {
		return nil, err
	}

	// 3. Cross-fill records whose counterpart wasn't found yet
	var extraSysKeys []string
	for _, r := range pgRows {
		hasSys := false
		for _, sOrd := range sysRows {
			if (r.ReferenceID != nil && sOrd.InvoiceID == *r.ReferenceID) ||
				(sOrd.Reference != nil && (*sOrd.Reference == r.ID || *sOrd.Reference == r.LinkID)) ||
				(sOrd.LinkID != nil && *sOrd.LinkID == r.LinkID) {
				hasSys = true
				break
			}
		}
		if !hasSys {
			if r.ReferenceID != nil && *r.ReferenceID != "" {
				extraSysKeys = append(extraSysKeys, *r.ReferenceID)
			}
			if r.ID != "" {
				extraSysKeys = append(extraSysKeys, r.ID)
			}
			if r.LinkID != "" {
				extraSysKeys = append(extraSysKeys, r.LinkID)
			}
		}
	}
	if len(extraSysKeys) > 0 {
		moreSys, err := s.sysOrders.SearchOrdersByKeys(ctx, extraSysKeys)
		if err != nil {
			return nil, err
		}
		seenOrd := make(map[string]struct{}, len(sysRows))
		for _, ord := range sysRows {
			ref := ""
			if ord.Reference != nil {
				ref = *ord.Reference
			}
			seenOrd[fmt.Sprintf("%d|%s", ord.OrderID, ref)] = struct{}{}
		}
		for _, ord := range moreSys {
			ref := ""
			if ord.Reference != nil {
				ref = *ord.Reference
			}
			k := fmt.Sprintf("%d|%s", ord.OrderID, ref)
			if _, ok := seenOrd[k]; !ok {
				seenOrd[k] = struct{}{}
				sysRows = append(sysRows, ord)
			}
		}
	}

	var extraPGKeys []string
	for _, sOrd := range sysRows {
		if sOrd.InvoiceID != "" {
			foundInv := false
			for _, r := range pgRows {
				if r.ReferenceID != nil && *r.ReferenceID == sOrd.InvoiceID {
					foundInv = true
					break
				}
			}
			if !foundInv {
				extraPGKeys = append(extraPGKeys, sOrd.InvoiceID)
			}
		}
		if sOrd.Provider != nil && *sOrd.Provider == "flip" {
			if sOrd.Reference != nil && *sOrd.Reference != "" {
				foundRef := false
				for _, r := range pgRows {
					if r.ID == *sOrd.Reference || r.LinkID == *sOrd.Reference {
						foundRef = true
						break
					}
				}
				if !foundRef {
					extraPGKeys = append(extraPGKeys, *sOrd.Reference)
				}
			}
			if sOrd.LinkID != nil && *sOrd.LinkID != "" {
				foundLink := false
				for _, r := range pgRows {
					if r.LinkID == *sOrd.LinkID {
						foundLink = true
						break
					}
				}
				if !foundLink {
					extraPGKeys = append(extraPGKeys, *sOrd.LinkID)
				}
			}
		}
	}
	if len(extraPGKeys) > 0 {
		morePG, err := s.reconFlip.SearchFlipPaymentsByIdentifiers(ctx, extraPGKeys)
		if err != nil {
			return nil, err
		}
		seenPG := make(map[string]struct{}, len(pgRows))
		for _, r := range pgRows {
			seenPG[r.ID] = struct{}{}
		}
		for _, r := range morePG {
			if _, ok := seenPG[r.ID]; !ok {
				seenPG[r.ID] = struct{}{}
				pgRows = append(pgRows, r)
			}
		}
	}

	type liveResult struct {
		rows []LiveFlipRow
		err  string
	}
	var liveMu sync.RWMutex
	liveMemo := make(map[string]liveResult)
	var liveSF singleflight.Group
	getLiveFlipCached := func(cCtx context.Context, linkID string) liveResult {
		liveMu.RLock()
		if cached, ok := liveMemo[linkID]; ok {
			liveMu.RUnlock()
			return cached
		}
		liveMu.RUnlock()

		v, _, _ := liveSF.Do(linkID, func() (any, error) {
			liveMu.RLock()
			if cached, ok := liveMemo[linkID]; ok {
				liveMu.RUnlock()
				return cached, nil
			}
			liveMu.RUnlock()

			var out liveResult
			if s.flipClient == nil {
				out = liveResult{err: "flip client not configured"}
			} else {
				rawLive, err := s.flipClient.FetchSingleLinkPayments(cCtx, linkID)
				if err != nil {
					out = liveResult{err: err.Error()}
				} else {
					rows := make([]LiveFlipRow, 0, len(rawLive.Data))
					for _, d := range rawLive.Data {
						rows = append(rows, LiveFlipRow{
							ID:               d.ID.String(),
							LinkID:           d.LinkID.String(),
							Status:           d.Status,
							Amount:           int64(d.Amount),
							CompletedAt:      d.CompletedAt,
							SettlementStatus: d.SettlementStatus,
							RefNo:            d.TransactionReferenceNumber,
						})
					}
					out = liveResult{rows: rows}
				}
			}

			liveMu.Lock()
			liveMemo[linkID] = out
			liveMu.Unlock()
			return out, nil
		})
		return v.(liveResult)
	}

	items := make([]SearchTransactionItem, len(queryList))
	g, gCtx := errgroup.WithContext(ctx)
	if liveCheck {
		g.SetLimit(5)
	}

	for idx, q := range queryList {
		idx, q := idx, q
		g.Go(func() error {
			var matchedSys []domain.SysSearchOrder
			for _, ord := range sysRows {
				if ord.InvoiceID == q || (ord.Reference != nil && *ord.Reference == q) || (ord.LinkID != nil && *ord.LinkID == q) {
					matchedSys = append(matchedSys, ord)
				}
			}

			var matchedPGDirect []domain.PgFlipPayment
			matchedPGDirectSet := make(map[string]struct{})
			for _, r := range pgRows {
				if r.ID == q || (r.ReferenceID != nil && *r.ReferenceID == q) || r.LinkID == q ||
					(r.TransactionReferenceNumber != nil && *r.TransactionReferenceNumber == q) {
					matchedPGDirect = append(matchedPGDirect, r)
					matchedPGDirectSet[r.ID] = struct{}{}
				}
			}

			sysRefs := make(map[string]struct{})
			for _, ord := range matchedSys {
				if ord.InvoiceID != "" {
					sysRefs[ord.InvoiceID] = struct{}{}
				}
				if ord.Provider != nil && *ord.Provider == "flip" {
					if ord.Reference != nil && *ord.Reference != "" {
						sysRefs[*ord.Reference] = struct{}{}
					}
					if ord.LinkID != nil && *ord.LinkID != "" {
						sysRefs[*ord.LinkID] = struct{}{}
					}
				}
			}

			pgRefs := make(map[string]struct{})
			for _, r := range matchedPGDirect {
				if r.ID != "" {
					pgRefs[r.ID] = struct{}{}
				}
				if r.ReferenceID != nil && *r.ReferenceID != "" {
					pgRefs[*r.ReferenceID] = struct{}{}
				}
				if r.LinkID != "" {
					pgRefs[r.LinkID] = struct{}{}
				}
			}

			var itemPG []domain.PgFlipPayment
			for _, r := range pgRows {
				_, direct := matchedPGDirectSet[r.ID]
				_, refHit := sysRefs[ptrStr(r.ReferenceID)]
				_, idHit := sysRefs[r.ID]
				_, linkHit := sysRefs[r.LinkID]
				if direct || (r.ReferenceID != nil && refHit) || idHit || linkHit {
					itemPG = append(itemPG, r)
				}
			}

			matchedSysIDs := make(map[int64]struct{}, len(matchedSys))
			for _, m := range matchedSys {
				matchedSysIDs[m.OrderID] = struct{}{}
			}
			var itemSys []domain.SysSearchOrder
			for _, ord := range sysRows {
				_, direct := matchedSysIDs[ord.OrderID]
				_, invHit := pgRefs[ord.InvoiceID]
				_, refHit := pgRefs[ptrStr(ord.Reference)]
				_, linkHit := pgRefs[ptrStr(ord.LinkID)]
				if direct || invHit || (ord.Reference != nil && refHit) || (ord.LinkID != nil && linkHit) {
					itemSys = append(itemSys, ord)
				}
			}
			if itemSys == nil {
				itemSys = []domain.SysSearchOrder{}
			}

			var pgBest *domain.PgFlipPayment
			for i := range itemPG {
				if itemPG[i].Status == "SUCCESSFUL" {
					pgBest = &itemPG[i]
					break
				}
			}
			if pgBest == nil && len(itemPG) > 0 {
				pgBest = &itemPG[0]
			}

			var flipSys []domain.SysSearchOrder
			for _, ord := range itemSys {
				if ord.Provider != nil && *ord.Provider == "flip" {
					flipSys = append(flipSys, ord)
				}
			}
			var sysOrder *domain.SysSearchOrder
			for i := range flipSys {
				if flipSys[i].Status == "paid" {
					sysOrder = &flipSys[i]
					break
				}
			}
			if sysOrder == nil && len(flipSys) > 0 {
				sysOrder = &flipSys[0]
			}
			if sysOrder == nil {
				for i := range itemSys {
					if itemSys[i].Status == "paid" {
						sysOrder = &itemSys[i]
						break
					}
				}
			}
			if sysOrder == nil && len(itemSys) > 0 {
				sysOrder = &itemSys[0]
			}

			isFlipSys := sysOrder != nil && sysOrder.Provider != nil && *sysOrder.Provider == "flip"

			type effectiveState struct {
				status string
				amount int64
			}
			var liveField any
			var liveBest *effectiveState

			if liveCheck {
				if sysOrder != nil && !isFlipSys && len(itemPG) == 0 {
					prov := "none"
					if sysOrder.Provider != nil && *sysOrder.Provider != "" {
						prov = *sysOrder.Provider
					}
					liveField = map[string]string{"skipped": fmt.Sprintf("non-flip provider (%s)", prov)}
				} else {
					var candidates []string
					if pgBest != nil {
						candidates = append(candidates, pgBest.LinkID)
					}
					for _, d := range itemPG {
						candidates = append(candidates, d.LinkID)
					}
					for _, fs := range flipSys {
						if fs.LinkID != nil {
							candidates = append(candidates, *fs.LinkID)
						}
						if fs.Reference != nil {
							candidates = append(candidates, *fs.Reference)
						}
					}
					candidates = append(candidates, q)

					candidateLinkID := ""
					for _, c := range candidates {
						if domain.IsNumericFlipLinkID(c) {
							candidateLinkID = strings.TrimSpace(c)
							break
						}
					}

					if candidateLinkID != "" {
						liveRes := getLiveFlipCached(gCtx, candidateLinkID)
						if liveRes.err != "" {
							liveField = map[string]string{"error": liveRes.err}
						} else {
							liveField = liveRes.rows
							var picked *LiveFlipRow
							for i := range liveRes.rows {
								if liveRes.rows[i].Status == "SUCCESSFUL" {
									picked = &liveRes.rows[i]
									break
								}
							}
							if picked == nil && len(liveRes.rows) > 0 {
								picked = &liveRes.rows[0]
							}
							if picked != nil {
								liveBest = &effectiveState{status: picked.Status, amount: picked.Amount}
							}
						}
					} else {
						liveField = map[string]string{"skipped": "no numeric link_id"}
					}
				}
			}

			var pgEffective *effectiveState
			if liveBest != nil && (liveBest.status == "SUCCESSFUL" || pgBest == nil || pgBest.Status != "SUCCESSFUL") {
				pgEffective = liveBest
			} else if pgBest != nil {
				pgEffective = &effectiveState{status: pgBest.Status, amount: pgBest.Amount}
			}

			diagnosisSource := ""
			if liveCheck {
				if liveBest != nil {
					diagnosisSource = "live_flip+system"
				} else {
					diagnosisSource = "d1_mirror+system"
				}
			}

			diagnosis := "NOT_FOUND_IN_BOTH"
			if sysOrder != nil && !isFlipSys {
				if pgEffective != nil && pgEffective.status == "SUCCESSFUL" {
					if sysOrder.Status != "paid" {
						diagnosis = "CRITICAL_PG_SUCCESS_SYS_NOT_PAID"
					} else if sysOrder.Provider != nil && *sysOrder.Provider != "" {
						diagnosis = fmt.Sprintf("WARNING_FLIP_SUCCESS_NON_FLIP_SYS (provider=%s)", *sysOrder.Provider)
					} else if pgEffective.amount == sysOrder.Total {
						diagnosis = "MATCHED"
					} else {
						diagnosis = "AMOUNT_MISMATCH"
					}
				} else {
					if sysOrder.Provider != nil && *sysOrder.Provider != "" {
						diagnosis = fmt.Sprintf("NON_FLIP_PROVIDER (provider=%s, status=%s)", *sysOrder.Provider, sysOrder.Status)
					} else if sysOrder.Status == "paid" {
						diagnosis = "NON_FLIP_PROVIDER (provider=none, status=paid)"
					} else {
						diagnosis = fmt.Sprintf("SYS_ONLY (%s)", sysOrder.Status)
					}
				}
			} else if pgEffective != nil && sysOrder != nil {
				switch {
				case pgEffective.status == "SUCCESSFUL" && sysOrder.Status == "paid":
					if pgEffective.amount == sysOrder.Total {
						diagnosis = "MATCHED"
					} else {
						diagnosis = "AMOUNT_MISMATCH"
					}
				case pgEffective.status == "SUCCESSFUL" && sysOrder.Status != "paid":
					diagnosis = "CRITICAL_PG_SUCCESS_SYS_NOT_PAID"
				case pgEffective.status != "SUCCESSFUL" && sysOrder.Status == "paid":
					diagnosis = "CRITICAL_SYS_PAID_PG_NOT_SUCCESS"
				default:
					diagnosis = fmt.Sprintf("BOTH_NOT_PAID (PG=%s, SYS=%s)", pgEffective.status, sysOrder.Status)
				}
			} else if pgEffective != nil && sysOrder == nil {
				if pgEffective.status == "SUCCESSFUL" {
					diagnosis = "CRITICAL_PG_SUCCESS_SYS_MISSING"
				} else {
					diagnosis = fmt.Sprintf("PG_ONLY (%s)", pgEffective.status)
				}
			} else if pgEffective == nil && sysOrder != nil {
				if sysOrder.Status == "paid" {
					diagnosis = "CRITICAL_SYS_PAID_PG_MISSING"
				} else {
					diagnosis = fmt.Sprintf("SYS_ONLY (%s)", sysOrder.Status)
				}
			}

			compactFlip := make([]domain.CompactFlipPayment, 0, len(itemPG))
			for _, r := range itemPG {
				compactFlip = append(compactFlip, domain.CompactFlipPayment{
					ID:               r.ID,
					LinkID:           r.LinkID,
					ReferenceID:      r.ReferenceID,
					Status:           r.Status,
					Amount:           r.Amount,
					Bank:             r.SenderBank,
					CreatedAt:        r.CreatedAt,
					CompletedAt:      r.CompletedAt,
					SettlementStatus: r.SettlementStatus,
					SettlementDate:   r.SettlementDate,
					DisbursementID:   r.DisbursementID,
					RefNo:            r.TransactionReferenceNumber,
				})
			}

			items[idx] = SearchTransactionItem{
				Query:           q,
				Diagnosis:       diagnosis,
				DiagnosisSource: diagnosisSource,
				Flip:            compactFlip,
				System:          itemSys,
				Live:            liveField,
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}
	return items, nil
}

func ptrStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
