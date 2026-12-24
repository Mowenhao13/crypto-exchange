package command

import (
	"encoding/binary"
	"fmt"
)

const (
	// BinaryAccountEffectsMagic prefixes compact binary account-effect payloads
	// inside Transaction.AccountEffects. Legacy JSON payloads always begin with
	// '[' or '{', so detection is unambiguous and O(1).
	BinaryAccountEffectsMagic uint8 = 0xB1
	binaryAccountEffectsVer   uint8 = 1
	binaryAccountEffectFixed        = 1 + 1 + 1 + 8 + 8 + 8 + 8 + 8 // kind+flags+reserved+user+toUser+orderID+amount+ts
)

// AccountEffectKind mirrors hot-path account mutations without importing
// internal/account (preserving one-way package layering).
type AccountEffectKind uint8

const (
	AccountEffectEnsureAccount AccountEffectKind = iota + 1
	AccountEffectCreditDeposit
	AccountEffectReserve
	AccountEffectReleaseReservation
	AccountEffectSettleWithdrawal
	AccountEffectReleaseWithdrawal
	AccountEffectSettleReservation
)

// BinaryAccountEffect is the flat, JSON-free WAL representation of one account
// mutation. When AssetID != 0, Currency may be left empty on the hot path.
type BinaryAccountEffect struct {
	Kind          AccountEffectKind
	UserID        int64
	ToUserID      int64
	OrderID       uint64
	Amount        int64
	Timestamp     int64
	AssetID       uint16
	Currency      string
	Reference     string
	ReservationID string
}

const (
	accountEffectFlagAssetID uint8 = 1 << 0
)

// IsBinaryAccountEffects reports whether payload uses the compact binary format
// rather than legacy JSON.
func IsBinaryAccountEffects(payload []byte) bool {
	return len(payload) >= 4 && payload[0] == BinaryAccountEffectsMagic
}

// EncodeAccountEffects encodes effects into a newly allocated compact binary
// slice. Use AppendAccountEffects to reuse an existing buffer on hot paths.
func EncodeAccountEffects(effects []BinaryAccountEffect) ([]byte, error) {
	return AppendAccountEffects(nil, effects)
}

// AppendAccountEffects appends the compact binary representation of effects to
// dst and returns the extended slice.
func AppendAccountEffects(dst []byte, effects []BinaryAccountEffect) ([]byte, error) {
	if len(effects) == 0 {
		return dst, ErrInvalidCommand
	}
	if len(effects) > 1<<16-1 {
		return dst, fmt.Errorf("command: too many account effects: %d", len(effects))
	}
	start := len(dst)
	dst = append(dst, BinaryAccountEffectsMagic, binaryAccountEffectsVer, 0, 0)
	binary.LittleEndian.PutUint16(dst[start+2:start+4], uint16(len(effects)))

	var fixed [binaryAccountEffectFixed]byte
	for _, eff := range effects {
		if eff.Kind == 0 {
			return dst[:start], ErrInvalidCommand
		}
		if len(eff.Currency) > 1<<16-1 || len(eff.Reference) > 1<<16-1 || len(eff.ReservationID) > 1<<16-1 {
			return dst[:start], fmt.Errorf("command: account effect string too large")
		}
		var flags uint8
		if eff.AssetID != 0 {
			flags |= accountEffectFlagAssetID
		}
		fixed[0] = uint8(eff.Kind)
		fixed[1] = flags
		fixed[2] = 0
		binary.LittleEndian.PutUint64(fixed[3:11], uint64(eff.UserID))
		binary.LittleEndian.PutUint64(fixed[11:19], uint64(eff.ToUserID))
		binary.LittleEndian.PutUint64(fixed[19:27], eff.OrderID)
		binary.LittleEndian.PutUint64(fixed[27:35], uint64(eff.Amount))
		binary.LittleEndian.PutUint64(fixed[35:43], uint64(eff.Timestamp))
		dst = append(dst, fixed[:]...)
		if flags&accountEffectFlagAssetID != 0 {
			var aid [2]byte
			binary.LittleEndian.PutUint16(aid[:], eff.AssetID)
			dst = append(dst, aid[:]...)
		}
		dst = appendLenString(dst, eff.Currency)
		dst = appendLenString(dst, eff.Reference)
		dst = appendLenString(dst, eff.ReservationID)
	}
	return dst, nil
}

// DecodeAccountEffects decodes a compact binary AccountEffects payload into a
// newly allocated slice.
func DecodeAccountEffects(payload []byte) ([]BinaryAccountEffect, error) {
	return DecodeAccountEffectsInto(nil, payload)
}

// DecodeAccountEffectsInto appends decoded effects into dst[:0], allowing callers
// to reuse scratch slices on hot replay paths.
func DecodeAccountEffectsInto(dst []BinaryAccountEffect, payload []byte) ([]BinaryAccountEffect, error) {
	if len(payload) < 4 || payload[0] != BinaryAccountEffectsMagic || payload[1] != binaryAccountEffectsVer {
		return dst[:0], ErrInvalidEncoding
	}
	count := int(binary.LittleEndian.Uint16(payload[2:4]))
	if count == 0 {
		return dst[:0], ErrInvalidEncoding
	}
	if cap(dst) < count {
		dst = make([]BinaryAccountEffect, 0, count)
	} else {
		dst = dst[:0]
	}
	offset := 4
	readStr := func() (string, error) {
		if len(payload)-offset < 2 {
			return "", ErrInvalidEncoding
		}
		n := int(binary.LittleEndian.Uint16(payload[offset : offset+2]))
		offset += 2
		if len(payload)-offset < n {
			return "", ErrInvalidEncoding
		}
		if n == 0 {
			return "", nil
		}
		s := string(payload[offset : offset+n])
		offset += n
		return s, nil
	}
	for i := 0; i < count; i++ {
		if len(payload)-offset < binaryAccountEffectFixed {
			return dst[:0], ErrInvalidEncoding
		}
		kind := AccountEffectKind(payload[offset])
		flags := payload[offset+1]
		if kind == 0 || flags & ^accountEffectFlagAssetID != 0 {
			return dst[:0], ErrInvalidEncoding
		}
		eff := BinaryAccountEffect{
			Kind:      kind,
			UserID:    int64(binary.LittleEndian.Uint64(payload[offset+3 : offset+11])),
			ToUserID:  int64(binary.LittleEndian.Uint64(payload[offset+11 : offset+19])),
			OrderID:   binary.LittleEndian.Uint64(payload[offset+19 : offset+27]),
			Amount:    int64(binary.LittleEndian.Uint64(payload[offset+27 : offset+35])),
			Timestamp: int64(binary.LittleEndian.Uint64(payload[offset+35 : offset+43])),
		}
		offset += binaryAccountEffectFixed
		if flags&accountEffectFlagAssetID != 0 {
			if len(payload)-offset < 2 {
				return dst[:0], ErrInvalidEncoding
			}
			eff.AssetID = binary.LittleEndian.Uint16(payload[offset : offset+2])
			offset += 2
		}
		var err error
		if eff.Currency, err = readStr(); err != nil {
			return dst[:0], err
		}
		if eff.Reference, err = readStr(); err != nil {
			return dst[:0], err
		}
		if eff.ReservationID, err = readStr(); err != nil {
			return dst[:0], err
		}
		dst = append(dst, eff)
	}
	if offset != len(payload) {
		return dst[:0], ErrInvalidEncoding
	}
	return dst, nil
}

func appendLenString(dst []byte, s string) []byte {
	var n [2]byte
	binary.LittleEndian.PutUint16(n[:], uint16(len(s)))
	dst = append(dst, n[:]...)
	return append(dst, s...)
}
