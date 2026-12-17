package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replication"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
	"github.com/sirupsen/logrus"
)

func main() {
	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shardID := envOrDefault("MATCHING_SHARD_ID", "shard-0")
	podName := envOrDefault("K8S_POD_NAME", envOrDefault("MATCHING_NODE_ID", "matching-s0-0"))
	rpcAddr := envOrDefault("MATCHING_RPC_ADDR", "0.0.0.0:41001")
	replAddr := envOrDefault("MATCHING_REPL_ADDR", "0.0.0.0:42001")
	marketAddr := envOrDefault("MATCHING_MARKET_ADDR", "0.0.0.0:43001")
	metricsAddr := envOrDefault("MATCHING_METRICS_ADDR", "0.0.0.0:39191")
	walDir := envOrDefault("MATCHING_WAL_DIR", filepath.Join("data", "matching-core", shardID, podName, "wal"))
	symbols := parseCSV(envOrDefault("MATCHING_SYMBOLS", "BTC-USDT,ETH-USDT"))

	telemetry, err := observability.Setup(appCtx, observability.Config{
		ServiceName:    "crypto-exchange-matching-core",
		ServiceVersion: os.Getenv("BUILD_VERSION"),
		MetricsAddr:    metricsAddr,
		PprofEnabled:   true,
	})
	if err != nil {
		log.Fatalf("initialize telemetry: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = telemetry.Shutdown(ctx)
	}()

	if err := os.MkdirAll(walDir, 0o750); err != nil {
		log.Fatalf("create wal dir %s: %v", walDir, err)
	}
	journal, err := command.Open(walDir, wal.Options{})
	if err != nil {
		log.Fatalf("open command journal: %v", err)
	}
	defer journal.Close()

	marketStream := marketdata.NewStream()
	books := make(map[string]*engine.Orderbook, len(symbols))
	for _, sym := range symbols {
		events := engine.NewEventQueue(8192)
		books[sym] = engine.NewOrderbookWithEventQueue(sym, events)
		go func(queue *engine.EventQueue) {
			for {
				event, ok := queue.Next(appCtx)
				if !ok {
					return
				}
				if err := marketStream.PublishFromEngine(event); err != nil {
					logrus.WithError(err).Error("publish market event")
				}
			}
		}(events)
	}
	marketServer := marketdata.NewMarketServer(marketStream)
	marketLn, err := net.Listen("tcp", marketAddr)
	if err != nil {
		log.Fatalf("listen market stream %s: %v", marketAddr, err)
	}
	go func() {
		if err := marketServer.Serve(marketLn); err != nil {
			logrus.WithError(err).Error("market stream server stopped")
		}
	}()
	defer marketServer.Close()

	seq, err := sequencer.New(journal, books, sequencer.Options{})
	if err != nil {
		log.Fatalf("create sequencer: %v", err)
	}
	defer seq.Close()

	idGen, err := engine.NewOrderIDSequencer(1)
	if err != nil {
		log.Fatalf("create order id sequencer: %v", err)
	}

	var control *cpEtcd.ControlPlane
	if !strings.EqualFold(os.Getenv("CONTROL_PLANE_DISABLED"), "true") {
		control, err = cpEtcd.NewControlPlane(appCtx, cpEtcd.ConfigFromEnv())
		if err != nil {
			log.Fatalf("connect etcd business control plane: %v", err)
		}
		defer control.Close()
	}

	var ready atomic.Bool
	var idemMu sync.Mutex
	idemCache := make(map[string]matchingrpc.Response)

	broadcaster := replication.NewBroadcaster()
	replLn, err := net.Listen("tcp", replAddr)
	if err != nil {
		log.Fatalf("listen replication %s: %v", replAddr, err)
	}
	go func() {
		if err := broadcaster.Serve(replLn); err != nil {
			logrus.WithError(err).Error("replication broadcaster stopped")
		}
	}()
	defer broadcaster.Close()

	var rpcServer *matchingrpc.Server
	rpcServer = matchingrpc.NewServer(4096, func(ctx context.Context, req matchingrpc.Request) matchingrpc.Response {
		if control != nil {
			mode := control.TradingMode()
			if mode == controlplane.TradingModeHalted {
				return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: "trading halted by control plane"}
			}
			if mode == controlplane.TradingModeCancelOnly && req.Type != matchingrpc.CmdCancelOrder {
				return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: "cancel-only mode active"}
			}
		}

		if req.ClientOrderID != "" {
			idemMu.Lock()
			if cached, ok := idemCache[req.Symbol+":"+req.ClientOrderID]; ok {
				idemMu.Unlock()
				return cached
			}
			idemMu.Unlock()
		}

		if _, ok := books[req.Symbol]; !ok {
			return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: "unknown symbol on shard"}
		}

		cmd := command.Command{
			Market: req.Symbol,
			UserID: req.UserID,
			Bid:    req.Bid,
			Size:   engine.QtyLots(req.QtyLots),
			Price:  engine.PriceTicks(req.PriceTicks),
		}
		switch req.Type {
		case matchingrpc.CmdPlaceLimit:
			cmd.Kind = command.KindPlaceLimit
			if req.OrderID == 0 {
				oid, err := idGen.NextOrderID()
				if err != nil {
					return matchingrpc.Response{Status: matchingrpc.StatusInternalError, Error: err.Error()}
				}
				cmd.OrderID = oid
			} else {
				cmd.OrderID = engine.OrderID(req.OrderID)
			}
		case matchingrpc.CmdPlaceMarket:
			cmd.Kind = command.KindPlaceMarket
			if req.OrderID == 0 {
				oid, err := idGen.NextOrderID()
				if err != nil {
					return matchingrpc.Response{Status: matchingrpc.StatusInternalError, Error: err.Error()}
				}
				cmd.OrderID = oid
			} else {
				cmd.OrderID = engine.OrderID(req.OrderID)
			}
		case matchingrpc.CmdCancelOrder:
			cmd.Kind = command.KindCancel
			cmd.OrderID = engine.OrderID(req.OrderID)
		default:
			return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: "unsupported command type"}
		}

		res, err := seq.Submit(ctx, cmd)
		if err != nil {
			if errors.Is(err, sequencer.ErrOverloaded) {
				return matchingrpc.Response{Status: matchingrpc.StatusOverloaded, Error: err.Error()}
			}
			return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: err.Error()}
		}

		fills := make([]matchingrpc.FillEvent, 0, len(res.Trades))
		for _, tr := range res.Trades {
			makerID := uint64(tr.AskOrder.ID)
			takerID := uint64(tr.BidOrder.ID)
			if !tr.AggressorBid {
				makerID = uint64(tr.BidOrder.ID)
				takerID = uint64(tr.AskOrder.ID)
			}
			fills = append(fills, matchingrpc.FillEvent{
				TradeID:    tr.TradeID,
				MakerID:    makerID,
				TakerID:    takerID,
				PriceTicks: int64(tr.Price),
				QtyLots:    int64(tr.Size),
			})
		}

		out := matchingrpc.Response{
			Status:        matchingrpc.StatusOK,
			SequenceIndex: res.Index,
			OrderID:       uint64(cmd.OrderID),
			Fills:         fills,
		}
		if req.ClientOrderID != "" {
			idemMu.Lock()
			idemCache[req.Symbol+":"+req.ClientOrderID] = out
			idemMu.Unlock()
		}
		broadcaster.Publish(replication.Record{
			Epoch:      rpcServer.CurrentEpoch(),
			SeqIndex:   res.Index,
			Symbol:     cmd.Market,
			Kind:       cmd.Kind,
			OrderID:    uint64(cmd.OrderID),
			UserID:     cmd.UserID,
			Bid:        cmd.Bid,
			PriceTicks: int64(cmd.Price),
			QtyLots:    int64(cmd.Size),
		})
		return out
	})

	ln, err := net.Listen("tcp", rpcAddr)
	if err != nil {
		log.Fatalf("listen matchingrpc %s: %v", rpcAddr, err)
	}
	go func() {
		if err := rpcServer.Serve(ln); err != nil {
			logrus.WithError(err).Error("matchingrpc server stopped")
		}
	}()
	defer rpcServer.Close()

	telemetry.SetChecks(
		func() error { return nil },
		func() error {
			if !ready.Load() {
				return errors.New("matching-core not elected leader yet")
			}
			return nil
		},
	)

	if control == nil {
		rpcServer.SetLeadership(true, 1)
		ready.Store(true)
		logrus.WithFields(logrus.Fields{"shard": shardID, "pod": podName, "rpc": rpcAddr}).Info("matching-core running standalone (CONTROL_PLANE_DISABLED=true)")
		<-appCtx.Done()
		return
	}

	var standbyCancelMu sync.Mutex
	var standbyCancel context.CancelFunc

	startStandby := func() {
		standbyCancelMu.Lock()
		defer standbyCancelMu.Unlock()
		if standbyCancel != nil {
			return
		}
		sCtx, cancel := context.WithCancel(appCtx)
		standbyCancel = cancel
		go func() {
			applier := replication.NewEpochApplier(func(rec replication.Record) error {
				_, err := seq.Submit(sCtx, command.Command{
					Kind:    rec.Kind,
					Market:  rec.Symbol,
					OrderID: engine.OrderID(rec.OrderID),
					UserID:  rec.UserID,
					Bid:     rec.Bid,
					Size:    engine.QtyLots(rec.QtyLots),
					Price:   engine.PriceTicks(rec.PriceTicks),
				})
				return err
			})
			for sCtx.Err() == nil {
				route, ok := control.LookupShard(shardID)
				if ok && route.ReplEndpoint != "" && route.PrimaryID != podName {
					_ = replication.Follow(sCtx, route.ReplEndpoint, applier)
				}
				select {
				case <-sCtx.Done():
					return
				case <-time.After(500 * time.Millisecond):
				}
			}
		}()
	}

	stopStandby := func() {
		standbyCancelMu.Lock()
		if standbyCancel != nil {
			standbyCancel()
			standbyCancel = nil
		}
		standbyCancelMu.Unlock()
	}

	startStandby()

	leadership, err := control.Campaign(shardID, podName, rpcAddr, replAddr, 10*time.Second)
	if err != nil {
		log.Fatalf("campaign shard %s through etcd: %v", shardID, err)
	}
	stopStandby()
	for _, book := range books {
		book.SetEpoch(leadership.Epoch())
	}
	rpcServer.SetLeadership(true, leadership.Epoch())
	ready.Store(true)
	logrus.WithFields(logrus.Fields{
		"shard":   shardID,
		"pod":     podName,
		"epoch":   leadership.Epoch(),
		"rpc":     rpcAddr,
		"repl":    replAddr,
		"symbols": strings.Join(symbols, ","),
	}).Info("matching-core elected shard primary through etcd control plane")

	select {
	case <-appCtx.Done():
	case <-leadership.Lost():
		logrus.Error("etcd leadership lease lost; stepping down to prevent split-brain")
	}
	rpcServer.SetLeadership(false, leadership.Epoch())
	for _, book := range books {
		book.SetEpoch(0)
	}
	ready.Store(false)
	_ = leadership.Resign()
}

func parseCSV(raw string) []string {
	var out []string
	for _, p := range strings.Split(raw, ",") {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
