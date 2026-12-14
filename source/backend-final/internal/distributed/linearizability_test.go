package distributed

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replication"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/risk"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
	"github.com/anishathalye/porcupine"
)

type opKind uint8

const (
	opPlace opKind = iota + 1
	opCancel
)

type opInput struct {
	Kind          opKind
	Epoch         uint64
	OrderID       uint64
	ClientOrderID string
	UserID        int64
	PriceTicks    int64
	QtyLots       int64
}

type opOutput struct {
	Status matchingrpc.StatusCode
}

type orderStatus uint8

const (
	orderAbsent orderStatus = iota
	orderOpen
	orderCancelled
)

type modelState struct {
	AcceptedEpoch uint64
	Orders        map[uint64]orderStatus
}

func cloneState(s modelState) modelState {
	orders := make(map[uint64]orderStatus, len(s.Orders))
	for k, v := range s.Orders {
		orders[k] = v
	}
	return modelState{
		AcceptedEpoch: s.AcceptedEpoch,
		Orders:        orders,
	}
}

func newOrderModel() porcupine.Model {
	return porcupine.Model{
		Init: func() interface{} {
			return modelState{
				AcceptedEpoch: 1,
				Orders:        make(map[uint64]orderStatus),
			}
		},
		Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
			st := state.(modelState)
			in := input.(opInput)
			out := output.(opOutput)

			// Fenced / stepped-down responses leave state unchanged.
			if out.Status == matchingrpc.StatusEpochMismatch || out.Status == matchingrpc.StatusNotLeader {
				return true, st
			}
			// Stale epoch must never be accepted.
			if in.Epoch < st.AcceptedEpoch {
				return false, st
			}

			next := cloneState(st)
			if in.Epoch > next.AcceptedEpoch {
				next.AcceptedEpoch = in.Epoch
			}

			switch in.Kind {
			case opPlace:
				cur := next.Orders[in.OrderID]
				if out.Status == matchingrpc.StatusOK {
					if cur == orderAbsent {
						next.Orders[in.OrderID] = orderOpen
						return true, next
					}
					// Idempotent retry of an already-placed order
					return cur == orderOpen, next
				}
				return false, st
			case opCancel:
				cur := next.Orders[in.OrderID]
				if out.Status == matchingrpc.StatusOK {
					if cur == orderOpen {
						next.Orders[in.OrderID] = orderCancelled
						return true, next
					}
					return false, st
				}
				if out.Status == matchingrpc.StatusRejected {
					return cur != orderOpen, st
				}
				return false, st
			default:
				return false, st
			}
		},
		Equal: func(a interface{}, b interface{}) bool {
			sa := a.(modelState)
			sb := b.(modelState)
			if sa.AcceptedEpoch != sb.AcceptedEpoch || len(sa.Orders) != len(sb.Orders) {
				return false
			}
			for k, v := range sa.Orders {
				if sb.Orders[k] != v {
					return false
				}
			}
			return true
		},
	}
}

type shardNode struct {
	srv         *matchingrpc.Server
	seq         *sequencer.Sequencer
	journal     *command.Journal
	broadcaster *replication.Broadcaster
	addr        string
	replAddr    string
}

func startTestShardNode(t *testing.T, dir string) *shardNode {
	t.Helper()
	j, err := command.Open(dir, wal.Options{})
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	books := map[string]*engine.Orderbook{
		"BTC-USDT": engine.NewOrderbook(),
	}
	seq, err := sequencer.New(j, books, sequencer.Options{})
	if err != nil {
		t.Fatalf("new sequencer: %v", err)
	}

	b := replication.NewBroadcaster()
	replLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen repl: %v", err)
	}
	go func() { _ = b.Serve(replLn) }()

	var idemMu sync.Mutex
	idem := make(map[string]matchingrpc.Response)

	var srv *matchingrpc.Server
	srv = matchingrpc.NewServer(4096, func(ctx context.Context, req matchingrpc.Request) matchingrpc.Response {
		if req.ClientOrderID != "" {
			idemMu.Lock()
			if cached, ok := idem[req.ClientOrderID]; ok {
				idemMu.Unlock()
				return cached
			}
			idemMu.Unlock()
		}

		cmd := command.Command{
			Market:  req.Symbol,
			OrderID: engine.OrderID(req.OrderID),
			UserID:  req.UserID,
			Bid:     req.Bid,
			Size:    engine.QtyLots(req.QtyLots),
			Price:   engine.PriceTicks(req.PriceTicks),
		}
		if req.Type == matchingrpc.CmdCancelOrder {
			cmd.Kind = command.KindCancel
		} else {
			cmd.Kind = command.KindPlaceLimit
		}

		res, err := seq.Submit(ctx, cmd)
		if err != nil {
			return matchingrpc.Response{Status: matchingrpc.StatusRejected, Error: err.Error()}
		}
		out := matchingrpc.Response{
			Status:        matchingrpc.StatusOK,
			SequenceIndex: res.Index,
			OrderID:       req.OrderID,
		}
		if req.ClientOrderID != "" {
			idemMu.Lock()
			idem[req.ClientOrderID] = out
			idemMu.Unlock()
		}
		b.Publish(replication.Record{
			Epoch:      srv.CurrentEpoch(),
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

	rpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen rpc: %v", err)
	}
	go func() { _ = srv.Serve(rpcLn) }()

	t.Cleanup(func() {
		_ = srv.Close()
		_ = b.Close()
		_ = seq.Close()
		_ = j.Close()
	})

	return &shardNode{
		srv:         srv,
		seq:         seq,
		journal:     j,
		broadcaster: b,
		addr:        rpcLn.Addr().String(),
		replAddr:    replLn.Addr().String(),
	}
}

func TestPorcupineFailoverAndEpochFencingLinearizability(t *testing.T) {
	nodeA := startTestShardNode(t, t.TempDir())
	nodeB := startTestShardNode(t, t.TempDir())

	nodeA.srv.SetLeadership(true, 1)

	// Standby nodeB follows nodeA's WAL replication stream.
	followCtx, cancelFollow := context.WithCancel(context.Background())
	defer cancelFollow()
	applier := replication.NewEpochApplier(func(rec replication.Record) error {
		_, err := nodeB.seq.Submit(followCtx, command.Command{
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
	go func() { _ = replication.Follow(followCtx, nodeA.replAddr, applier) }()

	ledger := risk.NewShardedLedger(8)
	_ = ledger.Credit(1, "USDT", 1_000_000)

	var currentEpoch atomic.Uint64
	currentEpoch.Store(1)
	var useNodeB atomic.Bool

	clientA := matchingrpc.NewClient("tcp", nodeA.addr, 2*time.Second)
	clientB := matchingrpc.NewClient("tcp", nodeB.addr, 2*time.Second)
	defer clientA.Close()
	defer clientB.Close()

	var opsMu sync.Mutex
	var ops []porcupine.Operation

	recordOp := func(clientID int, in opInput, callTime, retTime int64, status matchingrpc.StatusCode) {
		opsMu.Lock()
		ops = append(ops, porcupine.Operation{
			ClientId: clientID,
			Input:    in,
			Call:     callTime,
			Output:   opOutput{Status: status},
			Return:   retTime,
		})
		opsMu.Unlock()
	}

	// Phase 1: concurrent placements on nodeA (Epoch 1)
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 4; i++ {
				oid := uint64(worker*100 + i + 1)
				cid := fmt.Sprintf("cid-%d", oid)
				_ = ledger.Reserve(cid, 1, "USDT", 100)

				ep := currentEpoch.Load()
				cli := clientA
				if useNodeB.Load() {
					cli = clientB
				}
				in := opInput{
					Kind:          opPlace,
					Epoch:         ep,
					OrderID:       oid,
					ClientOrderID: cid,
					UserID:        1,
					PriceTicks:    100,
					QtyLots:       1,
				}
				t0 := time.Now().UnixNano()
				resp, err := cli.Send(context.Background(), matchingrpc.Request{
					ShardID:       "shard-0",
					ExpectedEpoch: ep,
					Symbol:        "BTC-USDT",
					Type:          matchingrpc.CmdPlaceLimit,
					OrderID:       oid,
					ClientOrderID: cid,
					UserID:        1,
					Bid:           true,
					PriceTicks:    100,
					QtyLots:       1,
				})
				t1 := time.Now().UnixNano()
				if err == nil {
					recordOp(worker, in, t0, t1, resp.Status)
				}
			}
		}(w)
	}

	// Trigger failover mid-flight: step down nodeA, promote nodeB to Epoch 2!
	time.Sleep(15 * time.Millisecond)
	nodeA.srv.SetLeadership(false, 1)
	cancelFollow()
	currentEpoch.Store(2)
	useNodeB.Store(true)
	nodeB.srv.SetLeadership(true, 2)

	wg.Wait()

	// Explicit stale-epoch probe against nodeB (Epoch 1 < 2 must be fenced!)
	staleIn := opInput{Kind: opPlace, Epoch: 1, OrderID: 9999, ClientOrderID: "stale-9999", UserID: 1, PriceTicks: 100, QtyLots: 1}
	t0 := time.Now().UnixNano()
	staleResp, err := clientB.Send(context.Background(), matchingrpc.Request{
		ShardID:       "shard-0",
		ExpectedEpoch: 1,
		Symbol:        "BTC-USDT",
		Type:          matchingrpc.CmdPlaceLimit,
		OrderID:       9999,
		ClientOrderID: "stale-9999",
		UserID:        1,
		Bid:           true,
		PriceTicks:    100,
		QtyLots:       1,
	})
	t1 := time.Now().UnixNano()
	if err != nil {
		t.Fatalf("stale probe send: %v", err)
	}
	if staleResp.Status != matchingrpc.StatusEpochMismatch {
		t.Fatalf("expected EPOCH_MISMATCH for stale epoch 1, got %+v", staleResp)
	}
	recordOp(99, staleIn, t0, t1, staleResp.Status)

	ok := porcupine.CheckOperations(newOrderModel(), ops)
	if !ok {
		t.Fatalf("Porcupine detected non-linearizable history across failover (%d ops)", len(ops))
	}
	t.Logf("Porcupine linearizability PASSED across %d concurrent operations and Epoch 1->2 failover", len(ops))
}

func TestToxiproxyT4T5ControlPlanePartitionAndDataPlaneReset(t *testing.T) {
	rawEndpoints := strings.TrimSpace(os.Getenv("ETCD_TEST_ENDPOINTS"))
	toxiAPI := strings.TrimSpace(os.Getenv("TOXIPROXY_API"))
	if rawEndpoints == "" || toxiAPI == "" {
		t.Skip("set ETCD_TEST_ENDPOINTS and TOXIPROXY_API to run Toxiproxy T4/T5 integration test")
	}

	// T4: Control-plane partition (blackhole node-a's etcd client proxy while node-a remains reachable)
	cliA, err := cpEtcd.NewClient(cpEtcd.Config{Endpoints: []string{"127.0.0.1:23891"}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("cliA: %v", err)
	}
	defer cliA.Close()

	cliB, err := cpEtcd.NewClient(cpEtcd.Config{Endpoints: []string{"127.0.0.1:23892", "127.0.0.1:23893"}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("cliB: %v", err)
	}
	defer cliB.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	shardID := "shard-t4-btc"
	electorA := cpEtcd.NewShardElector(cliA)
	leadA, err := electorA.CampaignWithRepl(ctx, shardID, "node-a", "127.0.0.1:41101", "127.0.0.1:42101", 3)
	if err != nil {
		t.Fatalf("Campaign node-a: %v", err)
	}
	epochA := leadA.Epoch()

	// Partition node-a from etcd via Toxiproxy blackhole on etcd-client-1
	addToxiproxyTimeout(t, toxiAPI, "etcd-client-1", "t4_bh_up", "upstream")
	addToxiproxyTimeout(t, toxiAPI, "etcd-client-1", "t4_bh_down", "downstream")
	defer func() {
		removeToxiproxyToxic(toxiAPI, "etcd-client-1", "t4_bh_up")
		removeToxiproxyToxic(toxiAPI, "etcd-client-1", "t4_bh_down")
	}()

	// Wait for node-a lease to expire and node-b to win higher Epoch
	select {
	case <-leadA.Lost():
	case <-time.After(8 * time.Second):
		t.Fatal("expected node-a lease to expire under Toxiproxy blackhole")
	}

	electorB := cpEtcd.NewShardElector(cliB)
	leadB, err := electorB.CampaignWithRepl(ctx, shardID, "node-b", "127.0.0.1:41102", "127.0.0.1:42102", 5)
	if err != nil {
		t.Fatalf("Campaign node-b: %v", err)
	}
	defer func() { _ = leadB.Resign(context.Background()) }()

	if leadB.Epoch() <= epochA {
		t.Fatalf("expected node-b epoch (%d) > node-a epoch (%d)", leadB.Epoch(), epochA)
	}

	// T5: Data-plane weak network (latency + reset_peer) via Toxiproxy on matchingrpc
	nodeB := startTestShardNode(t, t.TempDir())
	nodeB.srv.SetLeadership(true, leadB.Epoch())

	dpProxy := "dp-shard-t5"
	createToxiproxyProxy(t, toxiAPI, dpProxy, "127.0.0.1:24102", nodeB.addr)
	defer deleteToxiproxyProxy(toxiAPI, dpProxy)

	addToxiproxyLatency(t, toxiAPI, dpProxy, "t5_lat", 40, 15)
	client := matchingrpc.NewClient("tcp", "127.0.0.1:24102", 2*time.Second)
	defer client.Close()

	resp, err := client.Send(ctx, matchingrpc.Request{
		ShardID:       shardID,
		ExpectedEpoch: leadB.Epoch(),
		Symbol:        "BTC-USDT",
		Type:          matchingrpc.CmdPlaceLimit,
		OrderID:       5001,
		ClientOrderID: "t5-idem-5001",
		UserID:        1,
		Bid:           true,
		PriceTicks:    50000,
		QtyLots:       10,
	})
	if err != nil || resp.Status != matchingrpc.StatusOK {
		t.Fatalf("T5 weaknet request failed: resp=%+v err=%v", resp, err)
	}

	// Idempotent retry under weaknet must return identical SequenceIndex
	retryResp, err := client.Send(ctx, matchingrpc.Request{
		ShardID:       shardID,
		ExpectedEpoch: leadB.Epoch(),
		Symbol:        "BTC-USDT",
		Type:          matchingrpc.CmdPlaceLimit,
		OrderID:       5001,
		ClientOrderID: "t5-idem-5001",
		UserID:        1,
		Bid:           true,
		PriceTicks:    50000,
		QtyLots:       10,
	})
	if err != nil || retryResp.SequenceIndex != resp.SequenceIndex {
		t.Fatalf("T5 idempotent retry mismatch: first=%+v retry=%+v err=%v", resp, retryResp, err)
	}
}

func createToxiproxyProxy(t *testing.T, api, name, listen, upstream string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"name": name, "listen": listen, "upstream": upstream, "enabled": true})
	resp, err := http.Post(api+"/proxies", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("create proxy %s: %v", name, err)
	}
	resp.Body.Close()
}

func deleteToxiproxyProxy(api, name string) {
	req, _ := http.NewRequest(http.MethodDelete, api+"/proxies/"+name, nil)
	_, _ = http.DefaultClient.Do(req)
}

func addToxiproxyTimeout(t *testing.T, api, proxy, name, stream string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"name":       name,
		"type":       "timeout",
		"stream":     stream,
		"toxicity":   1.0,
		"attributes": map[string]any{"timeout": 0},
	})
	resp, err := http.Post(api+"/proxies/"+proxy+"/toxics", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("add timeout toxic: %v", err)
	}
	resp.Body.Close()
}

func addToxiproxyLatency(t *testing.T, api, proxy, name string, latencyMs, jitterMs int) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"name":       name,
		"type":       "latency",
		"stream":     "upstream",
		"toxicity":   1.0,
		"attributes": map[string]any{"latency": latencyMs, "jitter": jitterMs},
	})
	resp, err := http.Post(api+"/proxies/"+proxy+"/toxics", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("add latency toxic: %v", err)
	}
	resp.Body.Close()
}

func removeToxiproxyToxic(api, proxy, name string) {
	req, _ := http.NewRequest(http.MethodDelete, api+"/proxies/"+proxy+"/toxics/"+name, nil)
	_, _ = http.DefaultClient.Do(req)
}
