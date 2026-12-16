package service

import (
	"context"
	"testing"

	"github.com/ezmeterai/mcp-go/internal/domain"
)

func TestSettlementService_GetUnsettledFunds(t *testing.T) {
	pgRepo := &mockFlipPaymentRepo{
		unsettledBreakdown: domain.UnsettledBreakdown{
			Totals: domain.UnsettledTotals{
				TotalCount:  5,
				TotalAmount: 50000,
				LateCount:   2,
				LateAmount:  20000,
			},
			ByDate: []domain.UnsettledDateBreakdown{
				{PaidDate: "2026-12-10", TrxCount: 2, TotalAmount: 20000, IsLate: true},
			},
			ByBank: []domain.UnsettledBankBreakdown{
				{SenderBank: "bca", TrxCount: 5, TotalAmount: 50000},
			},
		},
	}
	// 2026-12-16 (Wed), lateBusinessDays=3 => subtract 4 business days => 2026-12-10 (Thu)
	svc := NewSettlementService(pgRepo, 3, fixedClock{t: wibTime(2026, 12, 16, 10, 0)})

	minBiz := 3
	out, err := svc.GetUnsettledFunds(context.Background(), UnsettledFundsInput{
		MinAgeBusinessDays: &minBiz,
		IncludeSamples:     false,
	})
	if err != nil {
		t.Fatalf("GetUnsettledFunds error: %v", err)
	}
	if out.AsOfWIB != "2026-12-16" || out.LateCutoffDate != "2026-12-10" {
		t.Fatalf("unexpected dates: asOf=%s lateCutoff=%s", out.AsOfWIB, out.LateCutoffDate)
	}
	if pgRepo.lastMinPaidDate == nil || *pgRepo.lastMinPaidDate != "2026-12-10" {
		t.Fatalf("expected minPaidDate=2026-12-10, got %v", pgRepo.lastMinPaidDate)
	}
	if pgRepo.lastSampleLimit != 0 {
		t.Fatalf("expected sampleLimit=0 when IncludeSamples=false, got %d", pgRepo.lastSampleLimit)
	}
}

func TestSettlementService_GetDailySettlements_TimelineAndZeroFill(t *testing.T) {
	pgRepo := &mockFlipPaymentRepo{
		dailySettlementTotals: domain.DailySettlementTotals{
			Days: []domain.DailySettlementDay{
				{
					SettlementDay:         "2026-12-16",
					TrxCount:              3,
					TotalAmount:           30000,
					TotalSettlementAmount: 29000,
					TotalSettlementFee:    1000,
					DisbursementCount:     1,
					DisbursementFirst:     strPtr("TU100"),
					DisbursementLast:      strPtr("TU100"),
				},
			},
			ByBank: []domain.DailySettlementBank{
				{
					SettlementDay:         "2026-12-16",
					SenderBank:            "qris",
					TrxCount:              3,
					TotalAmount:           30000,
					TotalSettlementAmount: 29000,
					TotalSettlementFee:    1000,
				},
			},
		},
	}
	svc := NewSettlementService(pgRepo, 3, fixedClock{t: wibTime(2026, 12, 16, 10, 0)})

	out, err := svc.GetDailySettlements(context.Background(), DailySettlementsInput{Days: 3})
	if err != nil {
		t.Fatalf("GetDailySettlements error: %v", err)
	}
	if out.TotalDays != 3 || out.StartDate != "2026-12-14" || out.EndDate != "2026-12-16" {
		t.Fatalf("unexpected timeline bounds: %+v", out)
	}
	if len(out.DailySettlements[0].SampleDisbursementIDs) != 1 || out.DailySettlements[0].SampleDisbursementIDs[0] != "TU100" {
		t.Fatalf("expected deduplicated sample disbursement IDs [TU100], got %v", out.DailySettlements[0].SampleDisbursementIDs)
	}
	// 2026-12-15 should be zero-filled
	if out.DailySettlements[1].SettlementDate != "2026-12-15" || out.DailySettlements[1].TransactionCount != 0 {
		t.Fatalf("expected zero-filled 2026-12-15, got %+v", out.DailySettlements[1])
	}
}
