package marketmodel

import "testing"

func TestParseLegacyAndInstrumentNames(t *testing.T) {
	tests := []struct {
		name string
		want Pair
	}{
		{name: "ETH", want: Pair{Base: "ETH", Quote: "USDT"}},
		{name: "BTC", want: Pair{Base: "BTC", Quote: "USDT"}},
		{name: "AAPL-USDT", want: Pair{Base: "AAPL", Quote: "USDT"}},
		{name: "MSFT-USDT", want: Pair{Base: "MSFT", Quote: "USDT"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ParseName(test.name)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("got %+v want %+v", got, test.want)
			}
		})
	}
}

func TestName(t *testing.T) {
	got, err := Name("aapl", "usdt")
	if err != nil {
		t.Fatal(err)
	}
	if got != "AAPL-USDT" {
		t.Fatalf("got %q", got)
	}
}

func TestCanonicalAssetSupportsNasdaqSpecialCharacters(t *testing.T) {
	got, err := CanonicalAsset("AAM+", 14)
	if err != nil {
		t.Fatal(err)
	}
	if got != "AAM__14" {
		t.Fatalf("got %q", got)
	}
	market, err := MarketNameForStock("BRK.B", 72, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if market != "BRK_B_72-USDT" {
		t.Fatalf("got %q", market)
	}
}

func TestParseRejectsInvalidNames(t *testing.T) {
	for _, name := range []string{"", "AAPL/MSFT", "AAPL-USDT-EXTRA"} {
		if _, err := ParseName(name); err == nil {
			t.Fatalf("expected %q to be rejected", name)
		}
	}
}
