package command

import (
	"reflect"
	"testing"
)

func TestBinaryAccountEffectsRoundTrip(t *testing.T) {
	in := []BinaryAccountEffect{
		{
			Kind:      AccountEffectCreditDeposit,
			UserID:    42,
			Amount:    100_000_000,
			Timestamp: 1_700_000_000_000,
			AssetID:   2,
			Currency:  "USDT",
			Reference: "dep-1",
		},
		{
			Kind:          AccountEffectReserve,
			UserID:        42,
			OrderID:       9001,
			Amount:        50_000,
			Timestamp:     1_700_000_000_001,
			AssetID:       2,
			ReservationID: "order:9001",
		},
		{
			Kind:          AccountEffectSettleReservation,
			UserID:        42,
			ToUserID:      99,
			OrderID:       9001,
			Amount:        25_000,
			Timestamp:     1_700_000_000_002,
			AssetID:       1,
			Reference:     "trade-7",
			ReservationID: "order:9001",
		},
	}

	encoded, err := EncodeAccountEffects(in)
	if err != nil {
		t.Fatalf("EncodeAccountEffects: %v", err)
	}
	if !IsBinaryAccountEffects(encoded) {
		t.Fatalf("expected binary magic detection")
	}
	if IsBinaryAccountEffects([]byte(`[{"kind":1}]`)) {
		t.Fatalf("legacy JSON must not match binary magic")
	}

	out, err := DecodeAccountEffects(encoded)
	if err != nil {
		t.Fatalf("DecodeAccountEffects: %v", err)
	}
	if !reflect.DeepEqual(out, in) {
		t.Fatalf("roundtrip mismatch:\ngot:  %+v\nwant: %+v", out, in)
	}
}

func TestBinaryAccountEffectsZeroAllocHotPath(t *testing.T) {
	in := []BinaryAccountEffect{
		{
			Kind:      AccountEffectReserve,
			UserID:    1001,
			OrderID:   50001,
			Amount:    123456,
			Timestamp: 1_700_000_000_123,
			AssetID:   2,
		},
	}
	encBuf := make([]byte, 0, 128)
	decBuf := make([]BinaryAccountEffect, 0, 4)

	allocs := testing.AllocsPerRun(1000, func() {
		var err error
		encBuf, err = AppendAccountEffects(encBuf[:0], in)
		if err != nil {
			t.Fatal(err)
		}
		decBuf, err = DecodeAccountEffectsInto(decBuf[:0], encBuf)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("binary AccountEffects roundtrip allocs = %v, want 0", allocs)
	}
}

func TestBinaryAccountEffectsRejectsCorrupt(t *testing.T) {
	valid, err := EncodeAccountEffects([]BinaryAccountEffect{{Kind: AccountEffectEnsureAccount, UserID: 1, AssetID: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeAccountEffects(valid[:len(valid)-1]); err == nil {
		t.Fatalf("expected truncation error")
	}
	if _, err := DecodeAccountEffects(append(valid, 0x00)); err == nil {
		t.Fatalf("expected trailing bytes error")
	}
	bad := append([]byte(nil), valid...)
	bad[1] = 99
	if _, err := DecodeAccountEffects(bad); err == nil {
		t.Fatalf("expected unsupported version error")
	}
}

func TestBinaryAccountEffectsInsideTransaction(t *testing.T) {
	payload, err := EncodeAccountEffects([]BinaryAccountEffect{
		{
			Kind:      AccountEffectCreditDeposit,
			UserID:    7,
			AssetID:   2,
			Amount:    5000,
			Timestamp: 100,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeTransaction(Transaction{AccountEffects: payload})
	if err != nil {
		t.Fatalf("EncodeTransaction: %v", err)
	}
	tx, err := DecodeTransaction(raw)
	if err != nil {
		t.Fatalf("DecodeTransaction: %v", err)
	}
	if !IsBinaryAccountEffects(tx.AccountEffects) {
		t.Fatalf("expected decoded AccountEffects to preserve binary magic")
	}
	decoded, err := DecodeAccountEffects(tx.AccountEffects)
	if err != nil || len(decoded) != 1 || decoded[0].UserID != 7 || decoded[0].AssetID != 2 {
		t.Fatalf("unexpected decoded effect: %+v err=%v", decoded, err)
	}
}
