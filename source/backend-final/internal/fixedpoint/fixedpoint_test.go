package fixedpoint

import (
	"math"
	"testing"
)

func TestFormatInt64EdgeCases(t *testing.T) {
	tests := []struct {
		value int64
		scale uint8
		want  string
	}{
		{value: 0, scale: 0, want: "0"},
		{value: 0, scale: 8, want: "0.00000000"},
		{value: 1, scale: 8, want: "0.00000001"},
		{value: -1, scale: 8, want: "-0.00000001"},
		{value: 100_000_000, scale: 8, want: "1.00000000"},
		{value: -12_300, scale: 4, want: "-1.2300"},
		{value: math.MaxInt64, scale: 8, want: "92233720368.54775807"},
		{value: math.MinInt64, scale: 8, want: "-92233720368.54775808"},
		{value: math.MinInt64, scale: 18, want: "-9.223372036854775808"},
	}
	for _, tc := range tests {
		if got := FormatInt64(tc.value, tc.scale); got != tc.want {
			t.Fatalf("FormatInt64(%d, %d) = %q, want %q", tc.value, tc.scale, got, tc.want)
		}
	}
}

func TestParseAndFormatInt64AreExact(t *testing.T) {
	tests := []struct {
		value string
		scale uint8
		want  int64
	}{
		{value: "83623.59000000", scale: 8, want: 8_362_359_000_000},
		{value: "0.00000001", scale: 8, want: 1},
		{value: ".25", scale: 8, want: 25_000_000},
		{value: "-1.2300", scale: 4, want: -12_300},
	}
	for _, test := range tests {
		t.Run(test.value, func(t *testing.T) {
			got, err := ParseInt64(test.value, test.scale)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("parse=%d want=%d", got, test.want)
			}
			if formatted := FormatInt64(got, test.scale); formatted != canonical(test.value, test.scale) {
				t.Fatalf("format=%q", formatted)
			}
		})
	}
}

func TestParseInt64RejectsIgnoredPrecisionAndOverflow(t *testing.T) {
	if _, err := ParseInt64("0.000000001", 8); err == nil {
		t.Fatal("expected excess precision rejection")
	}
	if _, err := ParseInt64("9223372036854775808", 0); err == nil {
		t.Fatal("expected overflow rejection")
	}
}

func TestMulDivRoundAndBaseLotsForQuote(t *testing.T) {
	const (
		priceTicks = int64(8_362_359_000_000)
		qtyLots    = int64(25_000_000)
	)
	quoteUnits, err := MulDivRound(priceTicks, qtyLots, 8, 8, 6)
	if err != nil {
		t.Fatal(err)
	}
	if quoteUnits != 20_905_897_500 {
		t.Fatalf("quote units=%d", quoteUnits)
	}

	baseLots, err := BaseLotsForQuote(quoteUnits, priceTicks, 8, 8, 6)
	if err != nil {
		t.Fatal(err)
	}
	if baseLots != qtyLots {
		t.Fatalf("base lots=%d want=%d", baseLots, qtyLots)
	}
}

func TestRescale(t *testing.T) {
	got, err := Rescale(25_000_000, 8, 9)
	if err != nil {
		t.Fatal(err)
	}
	if got != 250_000_000 {
		t.Fatalf("upscale=%d", got)
	}
	got, err = Rescale(2_095, 6, 8)
	if err != nil {
		t.Fatal(err)
	}
	if got != 209_500 {
		t.Fatalf("downscale=%d", got)
	}
}

func canonical(value string, scale uint8) string {
	parsed, _ := ParseInt64(value, scale)
	return FormatInt64(parsed, scale)
}
