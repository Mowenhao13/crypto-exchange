// Command mebenchadapter exposes the pure in-memory matching core through the
// matching-engine-benchmark C ABI.
package main

/*
#include <stdint.h>

typedef struct {
	uint64_t order_id;
	uint64_t sequence_number;
	int64_t  price_ticks;
	uint32_t quantity;
	uint8_t  side;
	uint8_t  ioc;
	uint8_t  _reserved[2];
} new_order_t;

typedef struct {
	uint64_t order_id;
	uint64_t sequence_number;
} cancel_t;

typedef struct {
	uint64_t order_id;
	uint64_t sequence_number;
	int64_t  new_price_ticks;
	uint32_t new_quantity;
	uint8_t  side;
	uint8_t  _reserved[3];
} modify_t;

typedef struct {
	uint8_t tag;
	uint8_t _pad[7];
	uint8_t payload[32];
} me_msg_t;

typedef struct {
	uint8_t  type;
	uint8_t  side;
	uint8_t  _reserved[6];
	uint64_t sequence_number;
	uint64_t order_id;
	int64_t  price_ticks;
	uint32_t quantity;
	uint32_t _reserved2;
	uint64_t maker_order_id;
	uint64_t taker_order_id;
	uint64_t _reserved3;
} me_report_t;

typedef struct {
	void*    (*create)(uint32_t capacity);
	int      (*push)(void* handle, const me_report_t* report);
	uint32_t (*drain)(void* handle, me_report_t* out, uint32_t max);
	void     (*flush)(void* handle);
	void     (*destroy)(void* handle);
} me_transport_t;

static inline void me_push_n(const me_transport_t* transport, void* sink,
                             const me_report_t* reports, uint32_t count) {
	for (uint32_t i = 0; i < count; i++) {
		while (!transport->push(sink, &reports[i])) {
		}
	}
}
*/
import "C"

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"strconv"
	"unsafe"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

const (
	orderAck     = C.uint8_t(0)
	tradeReport  = C.uint8_t(1)
	cancelAck    = C.uint8_t(2)
	modifyAck    = C.uint8_t(3)
	cancelReject = C.uint8_t(4)
	modifyReject = C.uint8_t(5)

	reportBufferCapacity = 8192
)

var (
	gTransport *C.me_transport_t
	gSink      unsafe.Pointer
	gBook      *engine.Orderbook
	gReports   []C.me_report_t
	gCPUFile   *os.File
)

func main() {}

//export engine_init
func engine_init(capacity C.uint64_t, transport *C.me_transport_t, reportSink unsafe.Pointer) {
	if transport == nil {
		panic("mebenchadapter: nil report transport")
	}
	activeCapacity := int(capacity)
	if activeCapacity <= 0 || uint64(activeCapacity) != uint64(capacity) ||
		activeCapacity == int(^uint(0)>>1) {
		panic(fmt.Sprintf("mebenchadapter: invalid order pool capacity %d", capacity))
	}
	poolCapacity := activeCapacity + 1

	configureRuntime()
	startProfiling()
	gTransport = transport
	gSink = reportSink
	gReports = make([]C.me_report_t, 0, reportBufferCapacity)
	gBook = engine.NewOrderbookWithOptions(engine.OrderbookOptions{
		KeepTrades:        false,
		OrderPoolCapacity: poolCapacity,
	})
	if err := gBook.SetMarketRules(engine.MarketRules{
		PriceTick:   1,
		BaseLotSize: 1,
		QuoteStep:   1,
	}); err != nil {
		panic(fmt.Sprintf("mebenchadapter: configure market rules: %v", err))
	}
}

//export engine_shutdown
func engine_shutdown() {
	flushReports()
	stopProfiling()
	logMemoryStats()
	gBook = nil
	gTransport = nil
	gSink = nil
	gReports = nil
}

//export engine_flush
func engine_flush() {
	flushReports()
}

//export engine_on_new_order
func engine_on_new_order(order *C.new_order_t) {
	handleNewOrder(order)
	flushReports()
}

//export engine_on_cancel
func engine_on_cancel(cancel *C.cancel_t) {
	handleCancel(cancel)
	flushReports()
}

//export engine_on_modify
func engine_on_modify(modify *C.modify_t) {
	handleModify(modify)
	flushReports()
}

//export engine_on_batch
func engine_on_batch(messages *C.me_msg_t, count C.uint32_t) {
	if messages == nil || count == 0 {
		return
	}

	size := unsafe.Sizeof(C.me_msg_t{})
	for i := uint32(0); i < uint32(count); i++ {
		message := (*C.me_msg_t)(unsafe.Add(
			unsafe.Pointer(messages),
			uintptr(i)*size,
		))
		payload := unsafe.Pointer(&message.payload[0])
		switch uint8(message.tag) {
		case 0:
			handleNewOrder((*C.new_order_t)(payload))
		case 1:
			handleCancel((*C.cancel_t)(payload))
		case 2:
			handleModify((*C.modify_t)(payload))
		default:
			panic(fmt.Sprintf("mebenchadapter: unknown message type %d", message.tag))
		}
	}
	flushReports()
}

//export engine_query_best_bid
func engine_query_best_bid() C.int64_t {
	price, ok := gBook.BestBidPrice()
	if !ok {
		return C.int64_t(math.MinInt64)
	}
	return C.int64_t(int64(math.Round(price)))
}

//export engine_query_best_ask
func engine_query_best_ask() C.int64_t {
	price, ok := gBook.BestAskPrice()
	if !ok {
		return C.int64_t(math.MaxInt64)
	}
	return C.int64_t(int64(math.Round(price)))
}

//export engine_query_depth_at
func engine_query_depth_at(priceTicks C.int64_t, side C.uint8_t) C.uint64_t {
	depth := gBook.DepthAtPrice(float64(priceTicks), uint8(side) == 0)
	if depth <= 0 {
		return 0
	}
	return C.uint64_t(uint64(math.Round(depth)))
}

func handleNewOrder(input *C.new_order_t) {
	if input == nil {
		panic("mebenchadapter: nil new order")
	}

	sequence := uint64(input.sequence_number)
	orderID := uint64(input.order_id)
	price := int64(input.price_ticks)
	quantity := uint32(input.quantity)
	bid := uint8(input.side) == 0
	timeInForce := engine.TimeInForceGTC
	if uint8(input.ioc) != 0 {
		timeInForce = engine.TimeInForceIOC
	}

	orderSpec := engine.OrderSpec{
		ID:           engine.OrderID(orderID),
		UserID:       1,
		Size:         float64(quantity),
		Bid:          bid,
		Timestamp:    eventTimestamp(sequence),
		Type:         engine.OrderTypeLimit,
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  timeInForce,
	}
	trades, err := gBook.PlaceLimitOrderSpec(float64(price), orderSpec)
	if err != nil {
		failOperation("new order", orderID, sequence, err)
	}

	appendAck(orderAck, sequence, orderID, input.side, price, quantity)
	appendTrades(sequence, trades)
	remaining := float64(quantity)
	for _, trade := range trades {
		remaining -= trade.Size
	}
	if timeInForce == engine.TimeInForceIOC && remaining > 0 {
		appendAck(cancelAck, sequence, orderID, input.side, price, quantityFromFloat(remaining))
	}
}

func handleCancel(input *C.cancel_t) {
	if input == nil {
		panic("mebenchadapter: nil cancel")
	}

	sequence := uint64(input.sequence_number)
	orderID := uint64(input.order_id)
	open, ok := gBook.OpenOrder(engine.OrderID(orderID))
	if !ok {
		appendAck(cancelReject, sequence, orderID, 0, 0, 0)
		return
	}
	if err := gBook.CancelOrderByIDAt(
		engine.OrderID(orderID),
		eventTimestamp(sequence),
	); err != nil {
		appendAck(cancelReject, sequence, orderID, 0, 0, 0)
		return
	}

	appendAck(
		cancelAck,
		sequence,
		orderID,
		sideValue(open.Bid),
		priceFromFloat(open.Price),
		quantityFromFloat(open.Size),
	)
}

func handleModify(input *C.modify_t) {
	if input == nil {
		panic("mebenchadapter: nil modify")
	}

	sequence := uint64(input.sequence_number)
	orderID := uint64(input.order_id)
	newPrice := int64(input.new_price_ticks)
	newQuantity := uint32(input.new_quantity)
	open, ok := gBook.OpenOrder(engine.OrderID(orderID))
	if !ok {
		appendAck(modifyReject, sequence, orderID, 0, 0, 0)
		return
	}
	bid := open.Bid
	if err := gBook.CancelOrderByIDAt(
		engine.OrderID(orderID),
		eventTimestamp(sequence),
	); err != nil {
		appendAck(modifyReject, sequence, orderID, 0, 0, 0)
		return
	}

	orderSpec := engine.OrderSpec{
		ID:           engine.OrderID(orderID),
		UserID:       1,
		Size:         float64(newQuantity),
		Bid:          bid,
		Timestamp:    eventTimestamp(sequence),
		Type:         engine.OrderTypeLimit,
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  engine.TimeInForceGTC,
	}
	trades, err := gBook.PlaceLimitOrderSpec(float64(newPrice), orderSpec)
	if err != nil {
		failOperation("modify reinsert", orderID, sequence, err)
	}

	appendAck(modifyAck, sequence, orderID, sideValue(bid), newPrice, newQuantity)
	appendTrades(sequence, trades)
}

func appendTrades(sequence uint64, trades []engine.TradeEvent) {
	for _, trade := range trades {
		var makerID, takerID engine.OrderID
		takerSide := uint8(0)
		if trade.AggressorBid {
			makerID = trade.AskOrder.ID
			takerID = trade.BidOrder.ID
		} else {
			makerID = trade.BidOrder.ID
			takerID = trade.AskOrder.ID
			takerSide = 1
		}

		var report C.me_report_t
		report._type = tradeReport
		report.side = C.uint8_t(takerSide)
		report.sequence_number = C.uint64_t(sequence)
		report.order_id = C.uint64_t(makerID)
		report.price_ticks = C.int64_t(priceFromFloat(trade.Price))
		report.quantity = C.uint32_t(quantityFromFloat(trade.Size))
		report.maker_order_id = C.uint64_t(makerID)
		report.taker_order_id = C.uint64_t(takerID)
		appendReport(report)
	}
}

func appendAck(
	reportType C.uint8_t,
	sequence uint64,
	orderID uint64,
	side C.uint8_t,
	price int64,
	quantity uint32,
) {
	var report C.me_report_t
	report._type = reportType
	report.side = side
	report.sequence_number = C.uint64_t(sequence)
	report.order_id = C.uint64_t(orderID)
	report.price_ticks = C.int64_t(price)
	report.quantity = C.uint32_t(quantity)
	appendReport(report)
}

func appendReport(report C.me_report_t) {
	gReports = append(gReports, report)
	if len(gReports) == cap(gReports) {
		flushReports()
	}
}

func flushReports() {
	if len(gReports) == 0 || gTransport == nil {
		return
	}
	C.me_push_n(gTransport, gSink, &gReports[0], C.uint32_t(len(gReports)))
	gReports = gReports[:0]
}

func configureRuntime() {
	if value := os.Getenv("ME_GOMAXPROCS"); value != "" {
		procs, err := strconv.Atoi(value)
		if err != nil || procs < 1 {
			panic(fmt.Sprintf("mebenchadapter: invalid ME_GOMAXPROCS=%q", value))
		}
		runtime.GOMAXPROCS(procs)
	}
	if value := os.Getenv("ME_GOGC"); value != "" {
		percent, err := strconv.Atoi(value)
		if err != nil || percent < -1 {
			panic(fmt.Sprintf("mebenchadapter: invalid ME_GOGC=%q", value))
		}
		debug.SetGCPercent(percent)
	}
}

func startProfiling() {
	path := os.Getenv("ME_CPUPROFILE")
	if path == "" {
		return
	}

	file, err := os.Create(path)
	if err != nil {
		panic(fmt.Sprintf("mebenchadapter: create CPU profile %q: %v", path, err))
	}
	if err := pprof.StartCPUProfile(file); err != nil {
		_ = file.Close()
		panic(fmt.Sprintf("mebenchadapter: start CPU profile %q: %v", path, err))
	}
	gCPUFile = file
}

func stopProfiling() {
	if gCPUFile != nil {
		pprof.StopCPUProfile()
		if err := gCPUFile.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "mebenchadapter: close CPU profile: %v\n", err)
		}
		gCPUFile = nil
	}

	path := os.Getenv("ME_MEMPROFILE")
	if path == "" {
		return
	}
	file, err := os.Create(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mebenchadapter: create heap profile %q: %v\n", path, err)
		return
	}
	if err := pprof.WriteHeapProfile(file); err != nil {
		fmt.Fprintf(os.Stderr, "mebenchadapter: write heap profile %q: %v\n", path, err)
	}
	if err := file.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "mebenchadapter: close heap profile %q: %v\n", path, err)
	}
}

func logMemoryStats() {
	if os.Getenv("ME_MEMSTATS") == "" {
		return
	}

	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	line := struct {
		HeapAlloc     uint64  `json:"heap_alloc"`
		HeapSys       uint64  `json:"heap_sys"`
		HeapIdle      uint64  `json:"heap_idle"`
		HeapInuse     uint64  `json:"heap_inuse"`
		HeapReleased  uint64  `json:"heap_released"`
		HeapObjects   uint64  `json:"heap_objects"`
		StackInuse    uint64  `json:"stack_inuse"`
		Sys           uint64  `json:"sys"`
		Mallocs       uint64  `json:"mallocs"`
		Frees         uint64  `json:"frees"`
		NumGC         uint32  `json:"num_gc"`
		PauseTotalNS  uint64  `json:"pause_total_ns"`
		GCCPUFraction float64 `json:"gc_cpu_fraction"`
		ActiveOrders  int     `json:"active_orders"`
		AskLevels     int     `json:"ask_levels"`
		BidLevels     int     `json:"bid_levels"`
	}{
		HeapAlloc:     stats.HeapAlloc,
		HeapSys:       stats.HeapSys,
		HeapIdle:      stats.HeapIdle,
		HeapInuse:     stats.HeapInuse,
		HeapReleased:  stats.HeapReleased,
		HeapObjects:   stats.HeapObjects,
		StackInuse:    stats.StackInuse,
		Sys:           stats.Sys,
		Mallocs:       stats.Mallocs,
		Frees:         stats.Frees,
		NumGC:         stats.NumGC,
		PauseTotalNS:  stats.PauseTotalNs,
		GCCPUFraction: stats.GCCPUFraction,
		ActiveOrders:  gBook.ActiveOrderCount(),
		AskLevels:     gBook.AskLevelCount(),
		BidLevels:     gBook.BidLevelCount(),
	}
	encoded, err := json.Marshal(line)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mebenchadapter: encode memstats: %v\n", err)
		return
	}
	fmt.Fprintf(os.Stderr, "mebenchadapter memstats: %s\n", encoded)
}

func eventTimestamp(sequence uint64) int64 {
	if sequence >= math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(sequence) + 1
}

func priceFromFloat(price float64) int64 {
	return int64(math.Round(price))
}

func quantityFromFloat(quantity float64) uint32 {
	if quantity <= 0 {
		return 0
	}
	if quantity >= math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(math.Round(quantity))
}

func sideValue(bid bool) C.uint8_t {
	if bid {
		return 0
	}
	return 1
}

func failOperation(operation string, orderID, sequence uint64, err error) {
	panic(fmt.Sprintf(
		"mebenchadapter: %s failed: order=%d sequence=%d: %v",
		operation,
		orderID,
		sequence,
		err,
	))
}
