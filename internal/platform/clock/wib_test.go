package clock

import "testing"

func TestIsValidYMDDate(t *testing.T) {
	tests := []struct {
		input string
		want  bool
	}{
		{"2026-02-28", true},
		{"2024-02-29", true},
		{"2026-02-29", false},
		{"2026-02-30", false},
		{"2026-13-01", false},
		{"26-01-01", false},
		{"", false},
	}
	for _, tc := range tests {
		if got := IsValidYMDDate(tc.input); got != tc.want {
			t.Errorf("IsValidYMDDate(%q) = %v, want %v", tc.input, got, tc.want)
		}
	}
}

func TestAddDaysWIB(t *testing.T) {
	got, err := AddDaysWIB("2026-12-31", 1)
	if err != nil || got != "2027-01-01" {
		t.Fatalf("AddDaysWIB year rollover = %q, %v; want 2027-01-01", got, err)
	}
	got, err = AddDaysWIB("2026-01-01", -1)
	if err != nil || got != "2025-12-31" {
		t.Fatalf("AddDaysWIB year back = %q, %v; want 2025-12-31", got, err)
	}
}

func TestSubtractBusinessDaysWIB(t *testing.T) {
	// 2026-12-16 is Wednesday.
	// -1: Tue 2026-12-15
	// -2: Mon 2026-12-14
	// -3: Fri 2026-12-11 (skips Sun 13 & Sat 12)
	// -4: Thu 2026-12-10
	tests := []struct {
		date string
		days int
		want string
	}{
		{"2026-12-16", 0, "2026-12-16"},
		{"2026-12-16", 1, "2026-12-15"},
		{"2026-12-16", 3, "2026-12-11"},
		{"2026-12-16", 4, "2026-12-10"},
		// Monday minus 1 business day = Friday
		{"2026-12-14", 1, "2026-12-11"},
		// Sunday minus 1 business day = Friday
		{"2026-12-13", 1, "2026-12-11"},
		// Year boundary: 2026-01-02 (Friday) minus 2 business days = 2025-12-31 (Wednesday)
		{"2026-01-02", 2, "2025-12-31"},
	}
	for _, tc := range tests {
		got, err := SubtractBusinessDaysWIB(tc.date, tc.days)
		if err != nil {
			t.Fatalf("SubtractBusinessDaysWIB(%q, %d) unexpected error: %v", tc.date, tc.days, err)
		}
		if got != tc.want {
			t.Errorf("SubtractBusinessDaysWIB(%q, %d) = %q, want %q", tc.date, tc.days, got, tc.want)
		}
	}
}

func TestWIBDateToMysqlLookupRange(t *testing.T) {
	rng, err := WIBDateToMysqlLookupRange("2026-03-31")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if rng.WIBStart != "2026-03-31 00:00:00" ||
		rng.WIBEnd != "2026-04-01 00:00:00" ||
		rng.ShiftedStart != "2026-03-31 07:00:00" ||
		rng.PaidEndExtended != "2026-04-01 07:00:00" {
		t.Fatalf("unexpected range: %+v", rng)
	}
}

func TestFormatMysqlLiteralTimestamp(t *testing.T) {
	in1 := "2026-04-01T12:34:56.000Z"
	got1 := FormatMysqlLiteralTimestamp(&in1)
	if got1 == nil || *got1 != "2026-04-01 12:34:56" {
		t.Fatalf("got %v, want 2026-04-01 12:34:56", got1)
	}

	in2 := "  "
	if got2 := FormatMysqlLiteralTimestamp(&in2); got2 != nil {
		t.Fatalf("got %v, want nil", *got2)
	}

	in3 := "2026-04-01"
	got3 := NormalizeMysqlDateTime(&in3)
	if got3 == nil || *got3 != "2026-04-01 00:00:00" {
		t.Fatalf("got %v, want 2026-04-01 00:00:00", got3)
	}
}

func TestFormatRupiah(t *testing.T) {
	tests := []struct {
		amt  int64
		want string
	}{
		{0, "Rp 0"},
		{950, "Rp 950"},
		{1000, "Rp 1.000"},
		{1250000, "Rp 1.250.000"},
		{-50000, "Rp -50.000"},
	}
	for _, tc := range tests {
		if got := FormatRupiah(tc.amt); got != tc.want {
			t.Errorf("FormatRupiah(%d) = %q, want %q", tc.amt, got, tc.want)
		}
	}
}
