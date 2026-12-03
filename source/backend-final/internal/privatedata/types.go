package privatedata

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
)

const DefaultSubscriptionBuffer = 64

type MessageType string

const (
	MessageTypeReady      MessageType = "ready"
	MessageTypeOrder      MessageType = "order"
	MessageTypeTrade      MessageType = "trade"
	MessageTypeBalance    MessageType = "balance"
	MessageTypeWithdrawal MessageType = "withdrawal"
)

type TopicSet uint8

const (
	TopicOrders TopicSet = 1 << iota
	TopicTrades
	TopicBalances
	TopicWithdrawals

	TopicsAll = TopicOrders | TopicTrades | TopicBalances | TopicWithdrawals
)

type ReadyMessage struct {
	UserID int64    `json:"user_id"`
	Topics []string `json:"topics"`
}

type OrderUpdate struct {
	OrderID           engine.OrderID `json:"order_id"`
	Market            string         `json:"market"`
	Side              string         `json:"side"`
	Type              string         `json:"type"`
	Status            string         `json:"status"`
	Price             float64        `json:"price"`
	OriginalSize      float64        `json:"original_size"`
	RemainingSize     float64        `json:"remaining_size"`
	FilledSize        float64        `json:"filled_size"`
	QuantityUnit      string         `json:"quantity_unit"`
	TimeInForce       string         `json:"time_in_force"`
	TerminationReason string         `json:"termination_reason"`
	EngineSequence    uint64         `json:"engine_sequence"`
	CreatedAt         int64          `json:"created_at_unix_millis"`
	UpdatedAt         int64          `json:"updated_at_unix_millis"`
}

type TradeUpdate struct {
	TradeID        string         `json:"trade_id"`
	OrderID        engine.OrderID `json:"order_id"`
	Market         string         `json:"market"`
	Side           string         `json:"side"`
	LiquidityRole  string         `json:"liquidity_role"`
	Price          float64        `json:"price"`
	Size           float64        `json:"size"`
	EngineSequence uint64         `json:"engine_sequence"`
	Timestamp      int64          `json:"timestamp_unix_millis"`
}

type BalanceUpdate struct {
	Currency  string `json:"currency"`
	Available string `json:"available"`
	Frozen    string `json:"frozen"`
	Total     string `json:"total"`
	UpdatedAt int64  `json:"updated_at_unix_millis"`
}

type WithdrawalUpdate struct {
	RequestID         string `json:"request_id"`
	Currency          string `json:"currency"`
	Amount            string `json:"amount"`
	Network           string `json:"network"`
	Destination       string `json:"destination,omitempty"`
	Status            string `json:"status"`
	Provider          string `json:"provider"`
	ProviderReference string `json:"provider_reference,omitempty"`
	FailureReason     string `json:"failure_reason,omitempty"`
	CreatedAt         int64  `json:"created_at_unix_millis"`
	UpdatedAt         int64  `json:"updated_at_unix_millis"`
}

// Message is immutable after Publish. Exactly one payload pointer is populated
// according to Type.
type Message struct {
	Type       MessageType       `json:"type"`
	UserID     int64             `json:"user_id"`
	Sequence   uint64            `json:"sequence"`
	Timestamp  int64             `json:"timestamp_unix_millis"`
	Ready      *ReadyMessage     `json:"ready,omitempty"`
	Order      *OrderUpdate      `json:"order,omitempty"`
	Trade      *TradeUpdate      `json:"trade,omitempty"`
	Balance    *BalanceUpdate    `json:"balance,omitempty"`
	Withdrawal *WithdrawalUpdate `json:"withdrawal,omitempty"`
}

func ParseTopics(raw string) (TopicSet, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return TopicsAll, nil
	}

	var topics TopicSet
	for _, value := range strings.Split(raw, ",") {
		switch strings.ToLower(strings.TrimSpace(value)) {
		case "order", "orders":
			topics |= TopicOrders
		case "trade", "trades":
			topics |= TopicTrades
		case "balance", "balances":
			topics |= TopicBalances
		case "withdrawal", "withdrawals":
			topics |= TopicWithdrawals
		default:
			return 0, fmt.Errorf("unknown private-data topic %q", value)
		}
	}
	return topics, nil
}

func (s TopicSet) Contains(topic TopicSet) bool {
	return s&topic != 0
}

func (s TopicSet) Names() []string {
	names := make([]string, 0, 4)
	if s.Contains(TopicOrders) {
		names = append(names, "orders")
	}
	if s.Contains(TopicTrades) {
		names = append(names, "trades")
	}
	if s.Contains(TopicBalances) {
		names = append(names, "balances")
	}
	if s.Contains(TopicWithdrawals) {
		names = append(names, "withdrawals")
	}
	return names
}

func newOrderMessage(event engine.Event) OrderUpdate {
	order := event.Order.Order
	side := "sell"
	if order.Bid {
		side = "buy"
	}
	return OrderUpdate{
		OrderID:           order.ID,
		Market:            event.Market,
		Side:              side,
		Type:              order.Type.String(),
		Status:            order.Status.String(),
		Price:             order.Price,
		OriginalSize:      order.OriginalSize,
		RemainingSize:     order.Size,
		FilledSize:        order.FilledSize,
		QuantityUnit:      order.QuantityUnit.String(),
		TimeInForce:       order.TimeInForce.String(),
		TerminationReason: order.TerminationReason.String(),
		EngineSequence:    event.Sequence,
		CreatedAt:         order.Timestamp,
		UpdatedAt:         event.Order.Timestamp,
	}
}

func newBalanceMessage(balance account.BalanceSnapshot) BalanceUpdate {
	return BalanceUpdate{
		Currency:  balance.Currency,
		Available: strconv.FormatInt(int64(balance.Available), 10),
		Frozen:    strconv.FormatInt(int64(balance.Frozen), 10),
		Total:     strconv.FormatInt(int64(balance.Total()), 10),
		UpdatedAt: balance.UpdatedAt,
	}
}

func newWithdrawalMessage(request funding.Request) WithdrawalUpdate {
	return WithdrawalUpdate{
		RequestID:         request.ID,
		Currency:          request.Currency,
		Amount:            strconv.FormatInt(request.Amount, 10),
		Network:           request.Network,
		Destination:       request.Destination,
		Status:            string(request.Status),
		Provider:          request.Provider,
		ProviderReference: request.ProviderReference,
		FailureReason:     request.FailureReason,
		CreatedAt:         request.CreatedAt,
		UpdatedAt:         request.UpdatedAt,
	}
}
