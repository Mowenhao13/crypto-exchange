package main

import (
	"context"
	"encoding/json"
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

	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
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
	nodeID := envOrDefault("MATCHING_NODE_ID", shardID+"-node-1")
	rpcAddr := envOrDefault("MATCHING_RPC_ADDR", "127.0.0.1:41001")
	replAddr := envOrDefault("MATCHING_REPL_ADDR", "127.0.0.1:42001")
	metricsAddr := envOrDefault("MATCHING_METRICS_ADDR", "127.0.0.1:39191")
	walDir := envOrDefault("MATCHING_WAL_DIR", filepath.Join("data", "matching-core", shardID, nodeID, "wal"))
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

	books := make(map[string]*engine.Orderbook, len(symbols))
	for _, sym := range symbols {
		books[sym] = engine.NewOrderbook()
	}

	seq, err := sequencer.New(journal, books, sequencer.Options{})
	if err != nil {
		log.Fatalf("create sequencer: %v", err)
	}
	defer seq.Close()

	idGen, err := engine.NewOrderIDSequencer(1)
	if err != nil {
		log.Fatalf("create order id sequencer: %v", err)
	}

	var routeCache *cpEtcd.RouteCache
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
		if routeCache != nil {
			mode := routeCache.TradingMode()
			if mode == cpEtcd.TradingModeHalted {
				return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: "trading halted by control plane"}
			}
			if mode == cpEtcd.TradingModeCancelOnly && req.Type != matchingrpc.CmdCancelOrder {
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

	if strings.EqualFold(os.Getenv("ETCD_DISABLED"), "true") {
		rpcServer.SetLeadership(true, 1)
		ready.Store(true)
		logrus.WithFields(logrus.Fields{"shard": shardID, "rpc": rpcAddr}).Info("matching-core running standalone (etcd disabled)")
		<-appCtx.Done()
		return
	}

	cli, err := cpEtcd.NewClient(cpEtcd.ConfigFromEnv())
	if err != nil {
		log.Fatalf("connect etcd control plane: %v", err)
	}
	defer cli.Close()

	routeCache = cpEtcd.NewRouteCache(cli)
	if err := routeCache.Start(appCtx); err != nil {
		log.Fatalf("start route cache: %v", err)
	}
	defer routeCache.Close()

	// Publish static symbol -> shard metadata (idempotent control-plane metadata).
	for _, sym := range symbols {
		metaBytes, _ := json.Marshal(cpEtcd.MarketMeta{
			Symbol:  sym,
			ShardID: shardID,
			Status:  "ACTIVE",
		})
		if _, err := cli.Raw().Put(appCtx, cpEtcd.MarketMetaKey(sym), string(metaBytes)); err != nil {
			log.Fatalf("publish market meta %s: %v", sym, err)
		}
	}

	reg := cpEtcd.NewServiceRegistry(cli)
	svcLease, err := reg.Register(appCtx, cpEtcd.ServiceInfo{
		Role:       "matching",
		InstanceID: nodeID,
		Endpoint:   rpcAddr,
		Metadata:   map[string]string{"shard_id": shardID},
	}, 10)
	if err != nil {
		log.Fatalf("register matching service: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = svcLease.Deregister(ctx)
	}()

	standbyCtx, stopStandby := context.WithCancel(appCtx)
	standbyDone := make(chan struct{})
	go func() {
		defer close(standbyDone)
		applier := replication.NewEpochApplier(func(rec replication.Record) error {
			cmd := command.Command{
				Kind:    rec.Kind,
				Market:  rec.Symbol,
				OrderID: engine.OrderID(rec.OrderID),
				UserID:  rec.UserID,
				Bid:     rec.Bid,
				Size:    engine.QtyLots(rec.QtyLots),
				Price:   engine.PriceTicks(rec.PriceTicks),
			}
			_, err := seq.Submit(standbyCtx, cmd)
			return err
		})
		for {
			if standbyCtx.Err() != nil {
				return
			}
			route, ok := routeCache.LookupShard(shardID)
			if ok && route.ReplEndpoint != "" && route.PrimaryID != nodeID {
				_ = replication.Follow(standbyCtx, route.ReplEndpoint, applier)
			}
			select {
			case <-standbyCtx.Done():
				return
			case <-time.After(150 * time.Millisecond):
			}
		}
	}()

	elector := cpEtcd.NewShardElector(cli)
	leadership, err := elector.CampaignWithRepl(appCtx, shardID, nodeID, rpcAddr, replAddr, 10)
	stopStandby()
	<-standbyDone
	if err != nil {
		log.Fatalf("campaign shard %s: %v", shardID, err)
	}
	rpcServer.SetLeadership(true, leadership.Epoch())
	ready.Store(true)
	logrus.WithFields(logrus.Fields{
		"shard":   shardID,
		"node":    nodeID,
		"epoch":   leadership.Epoch(),
		"rpc":     rpcAddr,
		"repl":    replAddr,
		"symbols": strings.Join(symbols, ","),
	}).Info("matching-core elected shard primary")

	select {
	case <-appCtx.Done():
		rpcServer.SetLeadership(false, leadership.Epoch())
		ready.Store(false)
		resignCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = leadership.Resign(resignCtx)
	case <-leadership.Lost():
		rpcServer.SetLeadership(false, 0)
		ready.Store(false)
		logrus.Error("etcd leadership lease lost; stepped down to prevent split-brain")
	}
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
