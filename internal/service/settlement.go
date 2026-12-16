package service

import (
	"context"
	"fmt"

	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/platform/clock"
	"github.com/ezmeterai/mcp-go/internal/repository/recon"
)

// UnsettledFundsInput configures GetUnsettledFunds.
type UnsettledFundsInput struct {
	MinAgeDays         int
	MinAgeBusinessDays *int
	IncludeSamples     bool
	SampleLimit        int
}

// UnsettledDateItem is the formatted per-date item in get_unsettled_funds output.
type UnsettledDateItem struct {
	PaidDate  string `json:"paid_date"`
	Count     int64  `json:"count"`
	AmountIDR int64  `json:"amount_idr"`
	IsLate    bool   `json:"is_late"`
}

// UnsettledBankItem is the formatted per-channel item in get_unsettled_funds output.
type UnsettledBankItem struct {
	SenderBank string `json:"sender_bank"`
	Count      int64  `json:"count"`
	AmountIDR  int64  `json:"amount_idr"`
}

// UnsettledFundsOutput matches the MCP output contract of get_unsettled_funds.
type UnsettledFundsOutput struct {
	AsOfWIB                string                 `json:"as_of_wib"`
	LateSLABusinessDays    int                    `json:"late_sla_business_days"`
	LateRule               string                 `json:"late_rule"`
	LateCutoffDate         string                 `json:"late_cutoff_date"`
	FilterMinAgeDays       int                    `json:"filter_min_age_days"`
	FilterMinAgeBizDays    *int                   `json:"filter_min_age_business_days"`
	Summary                domain.UnsettledTotals `json:"summary"`
	ByPaidDate             []UnsettledDateItem    `json:"by_paid_date"`
	ByChannel              []UnsettledBankItem    `json:"by_channel"`
	Samples                []domain.UnsettledSample `json:"samples"`
}

// DailySettlementsInput configures GetDailySettlements.
type DailySettlementsInput struct {
	Days      int
	StartDate *string
	EndDate   *string
}

// DailySettlementBankItem is the per-channel settlement entry for one day.
type DailySettlementBankItem struct {
	SenderBank          string `json:"sender_bank"`
	Count               int64  `json:"count"`
	AmountIDR           int64  `json:"amount_idr"`
	SettlementAmountIDR int64  `json:"settlement_amount_idr"`
	SettlementFeeIDR    int64  `json:"settlement_fee_idr"`
}

// DailySettlementDayItem is one calendar day entry in get_daily_settlements timeline.
type DailySettlementDayItem struct {
	SettlementDate           string                    `json:"settlement_date"`
	TransactionCount         int64                     `json:"transaction_count"`
	TotalAmountIDR           int64                     `json:"total_amount_idr"`
	TotalSettlementAmountIDR int64                     `json:"total_settlement_amount_idr"`
	TotalSettlementFeeIDR    int64                     `json:"total_settlement_fee_idr"`
	DisbursementCount        int64                     `json:"disbursement_count"`
	SampleDisbursementIDs    []string                  `json:"sample_disbursement_ids"`
	ByChannel                []DailySettlementBankItem `json:"by_channel"`
}

// DailySettlementsOutput matches the MCP output contract of get_daily_settlements.
type DailySettlementsOutput struct {
	StartDate                    string                   `json:"start_date"`
	EndDate                      string                   `json:"end_date"`
	TotalDays                    int                      `json:"total_days"`
	GrandTotalTransactions       int64                    `json:"grand_total_transactions"`
	GrandTotalAmountIDR          int64                    `json:"grand_total_amount_idr"`
	GrandTotalSettlementAmountID int64                    `json:"grand_total_settlement_amount_idr"`
	GrandTotalSettlementFeeIDR   int64                    `json:"grand_total_settlement_fee_idr"`
	DailySettlements             []DailySettlementDayItem `json:"daily_settlements"`
}

// SettlementService implements unsettled funds and daily settlement reporting.
type SettlementService struct {
	reconFlip          recon.FlipPaymentRepository
	settlementLateDays int
	clk                clock.Clock
}

// NewSettlementService creates a SettlementService.
func NewSettlementService(reconFlip recon.FlipPaymentRepository, settlementLateDays int, clk clock.Clock) *SettlementService {
	if settlementLateDays < 1 {
		settlementLateDays = 3
	}
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &SettlementService{
		reconFlip:          reconFlip,
		settlementLateDays: settlementLateDays,
		clk:                clk,
	}
}

// GetUnsettledFunds computes unsettled Flip SUCCESSFUL funds and SLA lateness breakdown.
func (s *SettlementService) GetUnsettledFunds(ctx context.Context, input UnsettledFundsInput) (UnsettledFundsOutput, error) {
	today := clock.TodayWIBFrom(s.clk.Now())
	lateCutoffDate, err := clock.SubtractBusinessDaysWIB(today, s.settlementLateDays+1)
	if err != nil {
		return UnsettledFundsOutput{}, err
	}

	var minPaidDate *string
	if input.MinAgeBusinessDays != nil && *input.MinAgeBusinessDays > 0 {
		d, err := clock.SubtractBusinessDaysWIB(today, *input.MinAgeBusinessDays+1)
		if err != nil {
			return UnsettledFundsOutput{}, err
		}
		minPaidDate = &d
	} else if input.MinAgeDays > 0 {
		d, err := clock.AddDaysWIB(today, -input.MinAgeDays)
		if err != nil {
			return UnsettledFundsOutput{}, err
		}
		minPaidDate = &d
	}

	sampleLimit := 0
	if input.IncludeSamples {
		sampleLimit = input.SampleLimit
		if sampleLimit <= 0 {
			sampleLimit = 10
		}
		if sampleLimit > 100 {
			sampleLimit = 100
		}
	}

	data, err := s.reconFlip.GetUnsettledFundsBreakdown(ctx, lateCutoffDate, minPaidDate, sampleLimit)
	if err != nil {
		return UnsettledFundsOutput{}, err
	}

	byDate := make([]UnsettledDateItem, 0, len(data.ByDate))
	for _, r := range data.ByDate {
		byDate = append(byDate, UnsettledDateItem{
			PaidDate:  r.PaidDate,
			Count:     r.TrxCount,
			AmountIDR: r.TotalAmount,
			IsLate:    r.IsLate,
		})
	}

	byChannel := make([]UnsettledBankItem, 0, len(data.ByBank))
	for _, r := range data.ByBank {
		byChannel = append(byChannel, UnsettledBankItem{
			SenderBank: r.SenderBank,
			Count:      r.TrxCount,
			AmountIDR:  r.TotalAmount,
		})
	}

	samples := data.Samples
	if samples == nil {
		samples = []domain.UnsettledSample{}
	}

	return UnsettledFundsOutput{
		AsOfWIB:             today,
		LateSLABusinessDays: s.settlementLateDays,
		LateRule:            fmt.Sprintf("> %d business days (Mon-Fri, weekends excluded)", s.settlementLateDays),
		LateCutoffDate:      lateCutoffDate,
		FilterMinAgeDays:    input.MinAgeDays,
		FilterMinAgeBizDays: input.MinAgeBusinessDays,
		Summary:             data.Totals,
		ByPaidDate:          byDate,
		ByChannel:           byChannel,
		Samples:             samples,
	}, nil
}

// GetDailySettlements returns a continuous descending timeline of daily settlements up to 90 days.
func (s *SettlementService) GetDailySettlements(ctx context.Context, input DailySettlementsInput) (DailySettlementsOutput, error) {
	today := clock.TodayWIBFrom(s.clk.Now())
	days := input.Days
	if days <= 0 {
		days = 7
	}

	var startDate, endDate string
	if input.EndDate != nil && *input.EndDate != "" {
		endDate = *input.EndDate
	} else {
		endDate = today
	}
	if input.StartDate != nil && *input.StartDate != "" {
		startDate = *input.StartDate
	} else {
		var err error
		startDate, err = clock.AddDaysWIB(endDate, -(days - 1))
		if err != nil {
			return DailySettlementsOutput{}, err
		}
	}

	if startDate > endDate {
		return DailySettlementsOutput{}, fmt.Errorf("start_date (%s) tidak boleh lebih besar dari end_date (%s)", startDate, endDate)
	}
	minAllowedStart, err := clock.AddDaysWIB(endDate, -89)
	if err != nil {
		return DailySettlementsOutput{}, err
	}
	if startDate < minAllowedStart {
		return DailySettlementsOutput{}, fmt.Errorf("Rentang maksimal per panggilan get_daily_settlements adalah 90 hari.")
	}

	raw, err := s.reconFlip.GetDailySettlementTotals(ctx, startDate, endDate)
	if err != nil {
		return DailySettlementsOutput{}, err
	}

	dayMap := make(map[string]domain.DailySettlementDay, len(raw.Days))
	for _, d := range raw.Days {
		dayMap[d.SettlementDay] = d
	}

	bankMap := make(map[string][]DailySettlementBankItem)
	for _, b := range raw.ByBank {
		bankMap[b.SettlementDay] = append(bankMap[b.SettlementDay], DailySettlementBankItem{
			SenderBank:          b.SenderBank,
			Count:               b.TrxCount,
			AmountIDR:           b.TotalAmount,
			SettlementAmountIDR: b.TotalSettlementAmount,
			SettlementFeeIDR:    b.TotalSettlementFee,
		})
	}

	timeline := make([]DailySettlementDayItem, 0)
	cursor := endDate
	for guard := 0; cursor >= startDate && guard < 95; guard++ {
		hit, ok := dayMap[cursor]
		var samples []string
		seenSample := make(map[string]struct{})
		if ok {
			for _, cand := range []*string{hit.DisbursementFirst, hit.DisbursementLast} {
				if cand != nil && *cand != "" {
					if _, dup := seenSample[*cand]; !dup {
						seenSample[*cand] = struct{}{}
						samples = append(samples, *cand)
					}
				}
			}
		}
		if samples == nil {
			samples = []string{}
		}
		channels := bankMap[cursor]
		if channels == nil {
			channels = []DailySettlementBankItem{}
		}

		item := DailySettlementDayItem{
			SettlementDate:        cursor,
			SampleDisbursementIDs: samples,
			ByChannel:             channels,
		}
		if ok {
			item.TransactionCount = hit.TrxCount
			item.TotalAmountIDR = hit.TotalAmount
			item.TotalSettlementAmountIDR = hit.TotalSettlementAmount
			item.TotalSettlementFeeIDR = hit.TotalSettlementFee
			item.DisbursementCount = hit.DisbursementCount
		}
		timeline = append(timeline, item)

		cursor, err = clock.AddDaysWIB(cursor, -1)
		if err != nil {
			return DailySettlementsOutput{}, err
		}
	}

	var grandCount, grandAmount, grandSettled, grandFee int64
	for _, d := range timeline {
		grandCount += d.TransactionCount
		grandAmount += d.TotalAmountIDR
		grandSettled += d.TotalSettlementAmountIDR
		grandFee += d.TotalSettlementFeeIDR
	}

	return DailySettlementsOutput{
		StartDate:                    startDate,
		EndDate:                      endDate,
		TotalDays:                    len(timeline),
		GrandTotalTransactions:       grandCount,
		GrandTotalAmountIDR:          grandAmount,
		GrandTotalSettlementAmountID: grandSettled,
		GrandTotalSettlementFeeIDR:   grandFee,
		DailySettlements:             timeline,
	}, nil
}
