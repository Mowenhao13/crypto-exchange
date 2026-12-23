package main

import "testing"

func TestAssignMarketsLPTSpreadsHotMarkets(t *testing.T) {
	markets, err := ParseMarkets("BTC-USDT:100,ETH-USDT:90,SOL-USDT:80,DOGE-USDT:10,XRP-USDT:10,ADA-USDT:10")
	if err != nil {
		t.Fatalf("ParseMarkets failed: %v", err)
	}

	const totalPods = 3
	pod0, err := AssignMarketsLPT(markets, 0, totalPods)
	if err != nil {
		t.Fatalf("AssignMarketsLPT pod 0 failed: %v", err)
	}
	pod1, err := AssignMarketsLPT(markets, 1, totalPods)
	if err != nil {
		t.Fatalf("AssignMarketsLPT pod 1 failed: %v", err)
	}
	pod2, err := AssignMarketsLPT(markets, 2, totalPods)
	if err != nil {
		t.Fatalf("AssignMarketsLPT pod 2 failed: %v", err)
	}

	if pod0[0].Symbol != "BTC-USDT" || pod1[0].Symbol != "ETH-USDT" || pod2[0].Symbol != "SOL-USDT" {
		t.Fatalf("expected top 3 hot markets on separate pods, got pod0=%v pod1=%v pod2=%v", pod0, pod1, pod2)
	}
}
