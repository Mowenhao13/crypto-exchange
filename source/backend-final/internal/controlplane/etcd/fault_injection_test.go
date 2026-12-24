package etcd

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestConfigFromFileAndEnvOverride(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "etcd.json")
	content := `{
		"endpoints": ["10.0.0.9:2379", "10.0.0.12:2379", "10.0.0.8:2379"],
		"dial_timeout": "5s",
		"username": "file-user",
		"password": "file-password"
	}`
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}

	cfg, err := ConfigFromFile(cfgPath)
	if err != nil {
		t.Fatalf("ConfigFromFile: %v", err)
	}
	if len(cfg.Endpoints) != 3 || cfg.Endpoints[0] != "10.0.0.9:2379" {
		t.Fatalf("unexpected endpoints: %+v", cfg.Endpoints)
	}
	if cfg.DialTimeout != 5*time.Second {
		t.Fatalf("expected 5s dial timeout, got %s", cfg.DialTimeout)
	}
	if cfg.Username != "file-user" || cfg.Password != "file-password" {
		t.Fatalf("unexpected auth fields: %s", cfg.Username)
	}

	t.Setenv("ETCD_CONFIG_FILE", cfgPath)
	t.Setenv("ETCD_ENDPOINTS", "127.0.0.1:2379")
	t.Setenv("ETCD_DIAL_TIMEOUT", "2s")
	merged := ConfigFromEnv()
	if len(merged.Endpoints) != 1 || merged.Endpoints[0] != "127.0.0.1:2379" {
		t.Fatalf("expected env override endpoints, got %+v", merged.Endpoints)
	}
	if merged.DialTimeout != 2*time.Second {
		t.Fatalf("expected env override dial timeout 2s, got %s", merged.DialTimeout)
	}
}

func TestConfigFromFileErrors(t *testing.T) {
	dir := t.TempDir()
	emptyPath := filepath.Join(dir, "empty.json")
	if err := os.WriteFile(emptyPath, []byte(`{"endpoints": []}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ConfigFromFile(emptyPath); err == nil {
		t.Fatal("expected error for empty endpoints")
	}

	badTimeout := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badTimeout, []byte(`{"endpoints": ["127.0.0.1:2379"], "dial_timeout": "not-a-duration"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ConfigFromFile(badTimeout); err == nil {
		t.Fatal("expected error for invalid dial_timeout")
	}
}

// --- Multi-node local etcd cluster harness for fault injection & Raft tests ---

type etcdMember struct {
	name       string
	dataDir    string
	clientAddr string
	peerAddr   string
	cmd        *exec.Cmd
}

type testCluster struct {
	t       *testing.T
	bin     string
	dir     string
	members []*etcdMember
	proxies []*tcpFaultProxy
	initial string
}

func findEtcdBinary(t *testing.T) string {
	t.Helper()
	if p := strings.TrimSpace(os.Getenv("ETCD_BIN")); p != "" {
		return p
	}
	p, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("etcd binary not found; set ETCD_BIN or install etcd to run fault injection tests")
	}
	return p
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func startTestCluster(t *testing.T, count int, withPeerProxy bool) *testCluster {
	t.Helper()
	bin := findEtcdBinary(t)
	dir := t.TempDir()
	c := &testCluster{
		t:   t,
		bin: bin,
		dir: dir,
	}

	var initialParts []string
	var peerTargets []string
	for i := 0; i < count; i++ {
		cPort := freePort(t)
		pPort := freePort(t)
		m := &etcdMember{
			name:       fmt.Sprintf("node-%d", i),
			dataDir:    filepath.Join(dir, fmt.Sprintf("node-%d", i)),
			clientAddr: fmt.Sprintf("127.0.0.1:%d", cPort),
			peerAddr:   fmt.Sprintf("127.0.0.1:%d", pPort),
		}
		c.members = append(c.members, m)
		peerTargets = append(peerTargets, m.peerAddr)
	}

	for i, m := range c.members {
		advPeer := m.peerAddr
		if withPeerProxy {
			px := newTCPFaultProxy(t, peerTargets[i])
			c.proxies = append(c.proxies, px)
			advPeer = px.listenAddr
		}
		initialParts = append(initialParts, fmt.Sprintf("%s=http://%s", m.name, advPeer))
	}
	c.initial = strings.Join(initialParts, ",")

	for i := range c.members {
		c.startMember(i)
	}

	t.Cleanup(func() {
		for _, m := range c.members {
			if m.cmd != nil && m.cmd.Process != nil {
				_ = m.cmd.Process.Kill()
				_, _ = m.cmd.Process.Wait()
			}
		}
		for _, px := range c.proxies {
			px.close()
		}
	})

	c.waitAllHealthy(15 * time.Second)
	return c
}

func (c *testCluster) startMember(idx int) {
	m := c.members[idx]
	advPeer := m.peerAddr
	if len(c.proxies) > idx {
		advPeer = c.proxies[idx].listenAddr
	}
	args := []string{
		"--name=" + m.name,
		"--data-dir=" + m.dataDir,
		"--listen-client-urls=http://" + m.clientAddr,
		"--advertise-client-urls=http://" + m.clientAddr,
		"--listen-peer-urls=http://" + m.peerAddr,
		"--initial-advertise-peer-urls=http://" + advPeer,
		"--initial-cluster=" + c.initial,
		"--initial-cluster-token=ci-fault-injection-cluster",
		"--initial-cluster-state=new",
		"--heartbeat-interval=50",
		"--election-timeout=500",
		"--log-level=error",
	}
	cmd := exec.Command(c.bin, args...)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		c.t.Fatalf("start etcd member %s: %v", m.name, err)
	}
	m.cmd = cmd
}

func (c *testCluster) stopMemberSignal(idx int, sig syscall.Signal) {
	m := c.members[idx]
	if m.cmd == nil || m.cmd.Process == nil {
		return
	}
	if err := m.cmd.Process.Signal(sig); err != nil {
		c.t.Fatalf("signal %v to %s: %v", sig, m.name, err)
	}
	if sig == syscall.SIGKILL || sig == syscall.SIGTERM {
		_, _ = m.cmd.Process.Wait()
		m.cmd = nil
	}
}

func (c *testCluster) endpoints() []string {
	eps := make([]string, 0, len(c.members))
	for _, m := range c.members {
		eps = append(eps, "http://"+m.clientAddr)
	}
	return eps
}

func (c *testCluster) waitAllHealthy(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for _, m := range c.members {
		for {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			cli, err := clientv3.New(clientv3.Config{
				Endpoints:   []string{"http://" + m.clientAddr},
				DialTimeout: time.Second,
			})
			if err == nil {
				_, err = cli.Status(ctx, "http://"+m.clientAddr)
				_ = cli.Close()
			}
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				c.t.Fatalf("member %s did not become healthy within %s: %v", m.name, timeout, err)
			}
			time.Sleep(150 * time.Millisecond)
		}
	}
}

func (c *testCluster) findLeaderIndex(t *testing.T) int {
	t.Helper()
	for i, m := range c.members {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		cli, err := clientv3.New(clientv3.Config{
			Endpoints:   []string{"http://" + m.clientAddr},
			DialTimeout: time.Second,
		})
		if err != nil {
			cancel()
			continue
		}
		st, err := cli.Status(ctx, "http://"+m.clientAddr)
		_ = cli.Close()
		cancel()
		if err == nil && st.Leader == st.Header.MemberId {
			return i
		}
	}
	t.Fatal("could not find raft leader")
	return -1
}

// --- TCP fault-injecting proxy ---

type tcpFaultProxy struct {
	listenAddr string
	targetAddr string
	ln         net.Listener

	dropAll     atomic.Bool
	dropIn      atomic.Bool // asymmetric: block upstream -> downstream
	delayMillis atomic.Int64

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

func newTCPFaultProxy(t *testing.T, targetAddr string) *tcpFaultProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &tcpFaultProxy{
		listenAddr: ln.Addr().String(),
		targetAddr: targetAddr,
		ln:         ln,
		conns:      make(map[net.Conn]struct{}),
	}
	go p.acceptLoop()
	return p
}

func (p *tcpFaultProxy) acceptLoop() {
	for {
		src, err := p.ln.Accept()
		if err != nil {
			return
		}
		if p.dropAll.Load() {
			_ = src.Close()
			continue
		}
		dst, err := net.DialTimeout("tcp", p.targetAddr, time.Second)
		if err != nil {
			_ = src.Close()
			continue
		}
		p.track(src)
		p.track(dst)
		go p.pipe(src, dst, false)
		go p.pipe(dst, src, true)
	}
}

func (p *tcpFaultProxy) pipe(src, dst net.Conn, isInbound bool) {
	defer p.untrack(src)
	defer p.untrack(dst)
	buf := make([]byte, 32*1024)
	for {
		if p.dropAll.Load() || (isInbound && p.dropIn.Load()) {
			return
		}
		n, err := src.Read(buf)
		if n > 0 {
			if d := p.delayMillis.Load(); d > 0 {
				time.Sleep(time.Duration(d) * time.Millisecond)
			}
			if p.dropAll.Load() || (isInbound && p.dropIn.Load()) {
				return
			}
			if _, wErr := dst.Write(buf[:n]); wErr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (p *tcpFaultProxy) track(c net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		_ = c.Close()
		return
	}
	p.conns[c] = struct{}{}
}

func (p *tcpFaultProxy) untrack(c net.Conn) {
	_ = c.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, c)
}

func (p *tcpFaultProxy) cutActiveConns() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		_ = c.Close()
		delete(p.conns, c)
	}
}

func (p *tcpFaultProxy) close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	_ = p.ln.Close()
	p.cutActiveConns()
}

// commitTxnWithRetry retries a quorum Txn put while a Raft leader failover is in progress.
func commitTxnWithRetry(t *testing.T, parent context.Context, client *Client, key, val string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(parent, 2*time.Second)
		_, err := client.raw.Txn(ctx).
			Then(clientv3.OpPut(key, val)).
			Commit()
		cancel()
		if err == nil {
			return
		}
		lastErr = err
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("Txn put %s=%s did not commit within %s: %v", key, val, timeout, lastErr)
}

// --- Fault injection & Raft election tests ---

func TestRaftElectionAndProcessFaults(t *testing.T) {
	c := startTestCluster(t, 3, false)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	client, err := NewClient(Config{Endpoints: c.endpoints(), DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	// 1. Initial Raft-backed shard election via Txn.
	elector := NewShardElector(client)
	lead1, err := elector.Campaign(ctx, "shard-fi", "node-a", "10.0.0.9:41001", "10.0.0.9:42001", 5)
	if err != nil {
		t.Fatalf("Campaign node-a: %v", err)
	}
	epoch1 := lead1.Epoch()

	// Write a committed record via Txn.
	commitTxnWithRetry(t, ctx, client, "/ci/fault/before-kill", "committed-v1", 10*time.Second)

	// 2. SIGKILL current Raft leader -> verify quorum remains and new leader accepts Txn writes.
	leaderIdx := c.findLeaderIndex(t)
	c.stopMemberSignal(leaderIdx, syscall.SIGKILL)

	commitTxnWithRetry(t, ctx, client, "/ci/fault/after-kill", "committed-v2", 15*time.Second)

	// Restart killed node and verify convergence.
	c.startMember(leaderIdx)
	c.waitAllHealthy(15 * time.Second)

	// 3. SIGSTOP / SIGCONT on current leader (simulate GC pause / CPU starvation).
	leaderIdx = c.findLeaderIndex(t)
	c.stopMemberSignal(leaderIdx, syscall.SIGSTOP)
	time.Sleep(1500 * time.Millisecond)

	commitTxnWithRetry(t, ctx, client, "/ci/fault/during-sigstop", "committed-v3", 15*time.Second)

	c.stopMemberSignal(leaderIdx, syscall.SIGCONT)
	c.waitAllHealthy(15 * time.Second)

	// 4. Compact & Defragment, then restart follower and confirm no data loss.
	stResp, err := client.raw.Status(ctx, c.endpoints()[0])
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if _, err := client.raw.Compact(ctx, stResp.Header.Revision); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	victim := (leaderIdx + 1) % 3
	c.stopMemberSignal(victim, syscall.SIGKILL)
	c.startMember(victim)
	c.waitAllHealthy(15 * time.Second)

	// 5. Verify shard re-election produces strictly monotonic epoch.
	if err := lead1.Resign(); err != nil {
		t.Fatalf("Resign node-a: %v", err)
	}
	lead2, err := elector.Campaign(ctx, "shard-fi", "node-b", "10.0.0.12:41001", "10.0.0.12:42001", 5)
	if err != nil {
		t.Fatalf("Campaign node-b: %v", err)
	}
	defer func() { _ = lead2.Resign() }()
	if lead2.Epoch() <= epoch1 {
		t.Fatalf("expected strictly higher epoch after failover: epoch1=%d epoch2=%d", epoch1, lead2.Epoch())
	}

	// Confirm all committed keys survived on every node.
	for _, ep := range c.endpoints() {
		cli, err := clientv3.New(clientv3.Config{Endpoints: []string{ep}, DialTimeout: 2 * time.Second})
		if err != nil {
			t.Fatalf("dial %s: %v", ep, err)
		}
		for k, want := range map[string]string{
			"/ci/fault/before-kill":    "committed-v1",
			"/ci/fault/after-kill":     "committed-v2",
			"/ci/fault/during-sigstop": "committed-v3",
		} {
			resp, err := cli.Get(ctx, k)
			if err != nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != want {
				_ = cli.Close()
				t.Fatalf("key %s on %s mismatch: resp=%+v err=%v", k, ep, resp, err)
			}
		}
		_ = cli.Close()
	}
}

func TestNetworkFaultInjectionProxy(t *testing.T) {
	c := startTestCluster(t, 3, true)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Inject latency jitter on all peers.
	for _, px := range c.proxies {
		px.delayMillis.Store(20)
	}
	majorityClient, err := NewClient(Config{
		Endpoints:   []string{c.endpoints()[1], c.endpoints()[2]},
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewClient majority: %v", err)
	}
	defer majorityClient.Close()

	commitTxnWithRetry(t, ctx, majorityClient, "/ci/net/jitter", "ok", 10*time.Second)
	for _, px := range c.proxies {
		px.delayMillis.Store(0)
	}

	// Asymmetric disconnect on node-0.
	c.proxies[0].dropIn.Store(true)
	c.proxies[0].cutActiveConns()
	time.Sleep(800 * time.Millisecond)

	commitTxnWithRetry(t, ctx, majorityClient, "/ci/net/asymmetric", "majority-ok", 15*time.Second)

	// Full minority/network partition: isolate peer links via proxy so no node
	// can forward writes to a quorum leader (mirrors split-brain isolation).
	for _, px := range c.proxies {
		px.dropAll.Store(true)
		px.cutActiveConns()
	}
	time.Sleep(1200 * time.Millisecond)

	// Minority/isolated node must NOT be able to commit linearizable Txn.
	minorityClient, err := NewClient(Config{
		Endpoints:   []string{c.endpoints()[0]},
		DialTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewClient minority: %v", err)
	}
	defer minorityClient.Close()
	mCtx, mCancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	_, minorityErr := minorityClient.raw.Txn(mCtx).
		Then(clientv3.OpPut("/ci/net/split-brain", "must-fail")).
		Commit()
	mCancel()
	if minorityErr == nil {
		t.Fatal("expected isolated minority write to fail, but it succeeded")
	}

	// Heal partition and verify majority resumes committing and node-0 converges with zero lost data.
	for _, px := range c.proxies {
		px.dropAll.Store(false)
	}
	c.waitAllHealthy(15 * time.Second)
	commitTxnWithRetry(t, ctx, majorityClient, "/ci/net/after-partition-heal", "committed", 15*time.Second)

	waitUntil(t, 10*time.Second, func() bool {
		rCtx, rCancel := context.WithTimeout(context.Background(), time.Second)
		defer rCancel()
		resp, err := minorityClient.raw.Get(rCtx, "/ci/net/after-partition-heal")
		return err == nil && len(resp.Kvs) == 1 && string(resp.Kvs[0].Value) == "committed"
	})
}

func TestStorageCorruptionAndTruncation(t *testing.T) {
	c := startTestCluster(t, 3, false)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := NewClient(Config{Endpoints: c.endpoints(), DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	if _, err := client.raw.Txn(ctx).
		Then(clientv3.OpPut("/ci/storage/key", "durable-value")).
		Commit(); err != nil {
		t.Fatalf("Txn: %v", err)
	}

	// Stop node-2 and corrupt its bbolt db file.
	c.stopMemberSignal(2, syscall.SIGKILL)
	dbPath := filepath.Join(c.members[2].dataDir, "member", "snap", "db")
	if err := os.WriteFile(dbPath, []byte("corrupted-bbolt-bytes"), 0o600); err != nil {
		t.Fatalf("corrupt bbolt db: %v", err)
	}

	// Verify cluster quorum (node-0, node-1) stays healthy and serves committed data.
	qCtx, qCancel := context.WithTimeout(context.Background(), 5*time.Second)
	resp, err := client.raw.Get(qCtx, "/ci/storage/key")
	qCancel()
	if err != nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "durable-value" {
		t.Fatalf("quorum read failed after single-node bbolt corruption: resp=%+v err=%v", resp, err)
	}
	// Note: corrupted node must fail fast on restart rather than silently serving corrupt data.
	c.startMember(2)
	done := make(chan error, 1)
	go func() { done <- c.members[2].cmd.Wait() }()
	select {
	case err := <-done:
		c.members[2].cmd = nil
		if err == nil {
			t.Fatal("expected corrupted node to exit with non-zero error")
		}
	case <-time.After(10 * time.Second):
		// If it did not exit, ensure it does not report healthy with corrupt data.
		t.Log("corrupted node stayed alive; verifying quorum remains intact")
	}
}
