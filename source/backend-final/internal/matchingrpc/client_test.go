package matchingrpc

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestMatchingRPCEpochFencingAndBoundedAdmission(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	srv := NewServer(2, func(ctx context.Context, req Request) Response {
		return Response{
			Status:        StatusOK,
			SequenceIndex: 42,
			OrderID:       1001,
		}
	})
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	cli := NewClient("tcp", ln.Addr().String(), 2*time.Second)
	defer cli.Close()

	// 1. Not leader yet
	resp, err := cli.Send(context.Background(), Request{
		ShardID:       "shard-0",
		ExpectedEpoch: 1,
		Symbol:        "BTC-USDT",
		Type:          CmdPlaceLimit,
	})
	if err != nil {
		t.Fatalf("Send not-leader: %v", err)
	}
	if resp.Status != StatusNotLeader {
		t.Fatalf("expected NOT_LEADER, got %s", resp.Status)
	}

	// 2. Become leader at epoch 5
	srv.SetLeadership(true, 5)

	// Stale epoch 4 must be fenced
	resp, err = cli.Send(context.Background(), Request{
		ShardID:       "shard-0",
		ExpectedEpoch: 4,
		Symbol:        "BTC-USDT",
		Type:          CmdPlaceLimit,
	})
	if err != nil {
		t.Fatalf("Send stale-epoch: %v", err)
	}
	if resp.Status != StatusEpochMismatch || resp.CurrentEpoch != 5 {
		t.Fatalf("expected EPOCH_MISMATCH with current_epoch=5, got %+v", resp)
	}

	// Matching epoch 5 succeeds
	resp, err = cli.Send(context.Background(), Request{
		ShardID:       "shard-0",
		ExpectedEpoch: 5,
		Symbol:        "BTC-USDT",
		Type:          CmdPlaceLimit,
		UserID:        8,
		PriceTicks:    50000,
		QtyLots:       100,
	})
	if err != nil {
		t.Fatalf("Send valid: %v", err)
	}
	if resp.Status != StatusOK || resp.SequenceIndex != 42 || resp.OrderID != 1001 {
		t.Fatalf("unexpected ok response: %+v", resp)
	}
}
