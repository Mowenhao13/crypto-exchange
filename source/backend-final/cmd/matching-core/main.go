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

	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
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
	podName := envOrDefault("K8S_POD_NAME", envOrDefault("MATCHING_NODE_ID", "matching-s0-0"))
	namespace := envOrDefault("K8S_NAMESPACE", "crypto-exchange")
	leaseName := envOrDefault("K8S_LEASE_NAME", "matching-"+shardID+"-leader")
	rpcAddr := envOrDefault("MATCHING_RPC_ADDR", "0.0.0.0:41001")
	replAddr := envOrDefault("MATCHING_REPL_ADDR", "0.0.0.0:42001")
	metricsAddr := envOrDefault("MATCHING_METRICS_ADDR", "0.0.0.0:39191")
	walDir := envOrDefault("MATCHING_WAL_DIR", filepath.Join("data", "matching-core", shardID, podName, "wal"))
	symbols := parseCSV(envOrDefault("MATCHING_SYMBOLS", "BTC-USDT,ETH-USDT"))
	configPath := strings.TrimSpace(os.Getenv("EXCHANGE_CONFIG_PATH"))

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

	cfgStore := cpK8s.NewConfigStore(nil)
	if configPath != "" {
		if err := cfgStore.StartFileWatcher(appCtx, configPath, time.Second); err != nil {
			log.Fatalf("start config file watcher (%s): %v", configPath, err)
		}
		defer cfgStore.Close()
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
		mode := cfgStore.TradingMode()
		if mode == cpK8s.TradingModeHalted {
			return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: "trading halted by control plane"}
		}
		if mode == cpK8s.TradingModeCancelOnly && req.Type != matchingrpc.CmdCancelOrder {
			return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: "cancel-only mode active"}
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

	if strings.EqualFold(os.Getenv("K8S_DISABLED"), "true") {
		rpcServer.SetLeadership(true, 1)
		ready.Store(true)
		logrus.WithFields(logrus.Fields{"shard": shardID, "pod": podName, "rpc": rpcAddr}).Info("matching-core running standalone (K8S_DISABLED=true)")
		<-appCtx.Done()
		return
	}

	k8sClient, err := cpK8s.NewClientFromEnv()
	if err != nil {
		log.Fatalf("initialize k8s client: %v", err)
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
				sc, ok := cfgStore.LookupShard(shardID)
				if ok {
					holder, _, err := cpK8s.LookupLeaseHolder(sCtx, k8sClient, namespace, leaseName)
					if err == nil && holder != "" && holder != podName {
						if replEndpoint := sc.PodReplEndpoint(holder); replEndpoint != "" {
							_ = replication.Follow(sCtx, replEndpoint, applier)
						}
					}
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

	err = cpK8s.RunLeaderElection(appCtx, k8sClient, cpK8s.LeaseConfig{
		Namespace: namespace,
		LeaseName: leaseName,
		Identity:  podName,
	}, func(_ context.Context, epoch uint64) {
		stopStandby()
		rpcServer.SetLeadership(true, epoch)
		ready.Store(true)
		logrus.WithFields(logrus.Fields{
			"shard":   shardID,
			"pod":     podName,
			"epoch":   epoch,
			"rpc":     rpcAddr,
			"repl":    replAddr,
			"symbols": strings.Join(symbols, ","),
		}).Info("matching-core elected shard primary via K8s Lease")
	}, func() {
		rpcServer.SetLeadership(false, 0)
		ready.Store(false)
		logrus.Warn("K8s Lease leadership lost; stepped down to standby")
	})
	if err != nil {
		log.Fatalf("leader election failed: %v", err)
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
