package command

import (
	"encoding/binary"
	"fmt"
)

const (
	transactionVersionV1      uint8 = 0xf1
	transactionReservationBit uint8 = 1 << 0
	transactionHeaderSize           = 6
)

// ReservationEffect is the account reservation intent committed atomically
// with a command in the authoritative command WAL.
type ReservationEffect struct {
	ReservationID string
	UserID        int64
	Currency      string
	Amount        int64
	CreatedAt     int64
}

// Transaction is one deterministic state-machine transition. Settlement and
// terminal reservation release are derived from applying Command to the
// current orderbook and account state.
type Transaction struct {
	Command     Command
	Reservation *ReservationEffect
}

func EncodeTransaction(tx Transaction) ([]byte, error) {
	return AppendTransactionEncode(nil, tx)
}

// AppendTransactionEncode appends one validated transaction record to dst.
func AppendTransactionEncode(dst []byte, tx Transaction) ([]byte, error) {
	start := len(dst)
	dst = append(dst, make([]byte, transactionHeaderSize)...)
	commandStart := len(dst)
	var err error
	dst, err = AppendEncode(dst, tx.Command)
	if err != nil {
		return dst[:start], err
	}

	flags := uint8(0)
	if tx.Reservation != nil {
		flags |= transactionReservationBit
	}
	dst[start] = transactionVersionV1
	dst[start+1] = flags
	binary.LittleEndian.PutUint32(
		dst[start+2:start+transactionHeaderSize],
		uint32(len(dst)-commandStart),
	)
	if tx.Reservation == nil {
		return dst, nil
	}
	reservation := tx.Reservation
	if len(reservation.ReservationID) > 1<<16-1 ||
		len(reservation.Currency) > 1<<16-1 {
		return dst[:start], fmt.Errorf("command: transaction effect too large")
	}
	var scratch [8]byte
	binary.LittleEndian.PutUint16(scratch[:2], uint16(len(reservation.ReservationID)))
	dst = append(dst, scratch[:2]...)
	dst = append(dst, reservation.ReservationID...)
	binary.LittleEndian.PutUint64(scratch[:], uint64(reservation.UserID))
	dst = append(dst, scratch[:8]...)
	binary.LittleEndian.PutUint16(scratch[:2], uint16(len(reservation.Currency)))
	dst = append(dst, scratch[:2]...)
	dst = append(dst, reservation.Currency...)
	binary.LittleEndian.PutUint64(scratch[:], uint64(reservation.Amount))
	dst = append(dst, scratch[:8]...)
	binary.LittleEndian.PutUint64(scratch[:], uint64(reservation.CreatedAt))
	dst = append(dst, scratch[:8]...)
	return dst, nil
}

func DecodeTransaction(payload []byte) (Transaction, error) {
	return decodeTransaction(payload, true)
}

func DecodeTransactionTrusted(payload []byte) (Transaction, error) {
	return decodeTransaction(payload, false)
}

func decodeTransaction(payload []byte, validate bool) (Transaction, error) {
	if len(payload) < transactionHeaderSize || payload[0] != transactionVersionV1 {
		return Transaction{}, ErrInvalidEncoding
	}
	flags := payload[1]
	commandSize := int(binary.LittleEndian.Uint32(payload[2:transactionHeaderSize]))
	if commandSize <= 0 || commandSize > len(payload)-transactionHeaderSize {
		return Transaction{}, ErrInvalidEncoding
	}
	commandEnd := transactionHeaderSize + commandSize
	cmd, err := decode(payload[transactionHeaderSize:commandEnd], false, validate)
	if err != nil {
		return Transaction{}, err
	}
	tx := Transaction{Command: cmd}
	if flags&transactionReservationBit == 0 {
		if commandEnd != len(payload) {
			return Transaction{}, ErrInvalidEncoding
		}
		return tx, nil
	}
	offset := commandEnd
	readString := func() (string, error) {
		if len(payload)-offset < 2 {
			return "", ErrInvalidEncoding
		}
		size := int(binary.LittleEndian.Uint16(payload[offset : offset+2]))
		offset += 2
		if size < 0 || len(payload)-offset < size {
			return "", ErrInvalidEncoding
		}
		value := string(payload[offset : offset+size])
		offset += size
		return value, nil
	}
	readInt64 := func() (int64, error) {
		if len(payload)-offset < 8 {
			return 0, ErrInvalidEncoding
		}
		value := int64(binary.LittleEndian.Uint64(payload[offset : offset+8]))
		offset += 8
		return value, nil
	}
	reservationID, err := readString()
	if err != nil {
		return Transaction{}, err
	}
	userID, err := readInt64()
	if err != nil {
		return Transaction{}, err
	}
	currency, err := readString()
	if err != nil {
		return Transaction{}, err
	}
	amount, err := readInt64()
	if err != nil {
		return Transaction{}, err
	}
	createdAt, err := readInt64()
	if err != nil {
		return Transaction{}, err
	}
	if offset != len(payload) {
		return Transaction{}, ErrInvalidEncoding
	}
	tx.Reservation = &ReservationEffect{
		ReservationID: reservationID,
		UserID:        userID,
		Currency:      currency,
		Amount:        amount,
		CreatedAt:     createdAt,
	}
	return tx, nil
}

func TransactionEncodedSize(tx Transaction) (int, error) {
	commandSize, err := EncodedSize(tx.Command)
	if err != nil {
		return 0, err
	}
	size := transactionHeaderSize + commandSize
	if tx.Reservation == nil {
		return size, nil
	}
	if len(tx.Reservation.ReservationID) > 1<<16-1 ||
		len(tx.Reservation.Currency) > 1<<16-1 {
		return 0, fmt.Errorf("command: transaction effect too large")
	}
	return size + 2 + len(tx.Reservation.ReservationID) + 8 +
		2 + len(tx.Reservation.Currency) + 8 + 8, nil
}
