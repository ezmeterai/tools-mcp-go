package clock

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
)

// WIBTZ is the canonical Asia/Jakarta timezone name.
const WIBTZ = "Asia/Jakarta"

// WIBLoc is the Asia/Jakarta *time.Location loaded from embedded tzdata.
var WIBLoc = mustLoadWIB()

func mustLoadWIB() *time.Location {
	loc, err := time.LoadLocation(WIBTZ)
	if err != nil {
		return time.FixedZone("WIB", 7*3600)
	}
	return loc
}

// Clock provides current time for deterministic testing.
type Clock interface {
	Now() time.Time
}

// RealClock returns the system wall clock time.
type RealClock struct{}

// Now implements Clock.
func (RealClock) Now() time.Time {
	return time.Now()
}

// MysqlLookupRange represents the WIB literal timestamp bounds for a single day.
type MysqlLookupRange struct {
	WIBStart        string
	WIBEnd          string
	ShiftedStart    string
	PaidEndExtended string
}

// NowWIB returns current time in Asia/Jakarta.
func NowWIB() time.Time {
	return time.Now().In(WIBLoc)
}

// NowISOWIB returns current WIB timestamp formatted as "YYYY-MM-DD HH:mm:ss".
func NowISOWIB() string {
	return NowWIB().Format("2006-01-02 15:04:05")
}

// TodayWIB returns current WIB calendar date formatted as "YYYY-MM-DD".
func TodayWIB() string {
	return NowWIB().Format("2006-01-02")
}

// NowWIBFrom returns t converted to Asia/Jakarta.
func NowWIBFrom(t time.Time) time.Time {
	return t.In(WIBLoc)
}

// FormatISOWIB formats t in WIB as "YYYY-MM-DD HH:mm:ss".
func FormatISOWIB(t time.Time) string {
	return t.In(WIBLoc).Format("2006-01-02 15:04:05")
}

// TodayWIBFrom formats t in WIB as "YYYY-MM-DD".
func TodayWIBFrom(t time.Time) string {
	return t.In(WIBLoc).Format("2006-01-02")
}

// IsValidYMDDate validates strict YYYY-MM-DD calendar dates (rejecting e.g. 2026-02-30).
func IsValidYMDDate(dateStr string) bool {
	if len(dateStr) != 10 || dateStr[4] != '-' || dateStr[7] != '-' {
		return false
	}
	t, err := time.ParseInLocation("2006-01-02", dateStr, WIBLoc)
	if err != nil {
		return false
	}
	return t.Format("2006-01-02") == dateStr
}

// AddDaysWIB adds deltaDays calendar days to a YYYY-MM-DD WIB date.
func AddDaysWIB(dateStr string, deltaDays int) (string, error) {
	if !IsValidYMDDate(dateStr) {
		return "", fmt.Errorf("invalid YYYY-MM-DD date: %q", dateStr)
	}
	t, _ := time.ParseInLocation("2006-01-02", dateStr, WIBLoc)
	return t.AddDate(0, 0, deltaDays).Format("2006-01-02"), nil
}

// MustAddDaysWIB adds deltaDays to a validated YYYY-MM-DD date.
func MustAddDaysWIB(dateStr string, deltaDays int) string {
	res, err := AddDaysWIB(dateStr, deltaDays)
	if err != nil {
		panic(err)
	}
	return res
}

// SubtractBusinessDaysWIB subtracts N business days (Mon-Fri, skipping Saturday and Sunday)
// from a YYYY-MM-DD WIB date.
func SubtractBusinessDaysWIB(dateStr string, businessDays int) (string, error) {
	if !IsValidYMDDate(dateStr) {
		return "", fmt.Errorf("invalid YYYY-MM-DD date: %q", dateStr)
	}
	cursor, _ := time.ParseInLocation("2006-01-02", dateStr, WIBLoc)
	remaining := businessDays
	if remaining < 0 {
		remaining = 0
	}
	for remaining > 0 {
		cursor = cursor.AddDate(0, 0, -1)
		dow := cursor.Weekday()
		if dow != time.Sunday && dow != time.Saturday {
			remaining--
		}
	}
	return cursor.Format("2006-01-02"), nil
}

// DaysBetweenWIB returns exact calendar day difference (endDate - startDate).
func DaysBetweenWIB(startDate, endDate string) (int, error) {
	if !IsValidYMDDate(startDate) {
		return 0, fmt.Errorf("invalid startDate: %q", startDate)
	}
	if !IsValidYMDDate(endDate) {
		return 0, fmt.Errorf("invalid endDate: %q", endDate)
	}
	s, _ := time.ParseInLocation("2006-01-02", startDate, time.UTC)
	e, _ := time.ParseInLocation("2006-01-02", endDate, time.UTC)
	return int(e.Sub(s) / (24 * time.Hour)), nil
}

// WIBDateToMysqlLookupRange returns literal MySQL bounds for a WIB date.
func WIBDateToMysqlLookupRange(dateStr string) (MysqlLookupRange, error) {
	nextDay, err := AddDaysWIB(dateStr, 1)
	if err != nil {
		return MysqlLookupRange{}, err
	}
	return MysqlLookupRange{
		WIBStart:        dateStr + " 00:00:00",
		WIBEnd:          nextDay + " 00:00:00",
		ShiftedStart:    dateStr + " 07:00:00",
		PaidEndExtended: nextDay + " 07:00:00",
	}, nil
}

// FormatMysqlLiteralTimestamp normalizes a literal timestamp string into "YYYY-MM-DD HH:mm:ss".
func FormatMysqlLiteralTimestamp(val *string) *string {
	if val == nil {
		return nil
	}
	s := strings.TrimSpace(*val)
	if s == "" || s == "null" || s == "-" {
		return nil
	}
	s = strings.ReplaceAll(s, "T", " ")
	if len(s) > 19 {
		s = s[:19]
	}
	return &s
}

// NormalizeMysqlDateTime normalizes timestamp strings (including date-only YYYY-MM-DD)
// into MySQL DATETIME format "YYYY-MM-DD HH:mm:ss".
func NormalizeMysqlDateTime(val *string) *string {
	formatted := FormatMysqlLiteralTimestamp(val)
	if formatted == nil {
		return nil
	}
	s := *formatted
	if len(s) == 10 && IsValidYMDDate(s) {
		s += " 00:00:00"
	}
	return &s
}

// ExtractDatePart returns the YYYY-MM-DD prefix of a timestamp string if present.
func ExtractDatePart(ts *string) *string {
	if ts == nil {
		return nil
	}
	trimmed := strings.TrimSpace(*ts)
	if len(trimmed) < 10 {
		return nil
	}
	part := trimmed[:10]
	return &part
}

// FormatRupiah formats an integer IDR amount using Indonesian dot grouping, e.g. "Rp 1.234.567".
func FormatRupiah(amount int64) string {
	neg := amount < 0
	var abs uint64
	if neg {
		abs = uint64(-(amount + 1)) + 1
	} else {
		abs = uint64(amount)
	}
	digits := strconv.FormatUint(abs, 10)
	var b strings.Builder
	b.Grow(len(digits) + len(digits)/3 + 4)
	b.WriteString("Rp ")
	if neg {
		b.WriteByte('-')
	}
	rem := len(digits) % 3
	if rem > 0 {
		b.WriteString(digits[:rem])
		if len(digits) > rem {
			b.WriteByte('.')
		}
	}
	for i := rem; i < len(digits); i += 3 {
		if i > rem {
			b.WriteByte('.')
		}
		b.WriteString(digits[i : i+3])
	}
	return b.String()
}
