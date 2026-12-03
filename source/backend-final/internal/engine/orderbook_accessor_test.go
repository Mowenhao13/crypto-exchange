package engine

import "testing"

func TestOrderbookDirectBookAccessors(t *testing.T) {
	book := NewOrderbook()
	if _, ok := book.BestBidPrice(); ok {
		t.Fatal("empty book has a best bid")
	}
	if _, ok := book.BestAskPrice(); ok {
		t.Fatal("empty book has a best ask")
	}
	if got := book.DepthAtPrice(100, true); got != 0 {
		t.Fatalf("empty bid depth = %v, want 0", got)
	}

	placeLimit(t, book, 99, NewOrderWithID(1, 1, 4, true, 1))
	placeLimit(t, book, 101, NewOrderWithID(2, 1, 7, false, 2))
	placeLimit(t, book, 99, NewOrderWithID(3, 1, 6, true, 3))

	if got, ok := book.BestBidPrice(); !ok || got != 99 {
		t.Fatalf("best bid = (%v, %v), want (99, true)", got, ok)
	}
	if got, ok := book.BestAskPrice(); !ok || got != 101 {
		t.Fatalf("best ask = (%v, %v), want (101, true)", got, ok)
	}
	if got := book.DepthAtPrice(99, true); got != 10 {
		t.Fatalf("bid depth = %v, want 10", got)
	}
	if got := book.DepthAtPrice(101, false); got != 7 {
		t.Fatalf("ask depth = %v, want 7", got)
	}

	if err := book.CancelOrderByIDAt(1, 4); err != nil {
		t.Fatal(err)
	}
	if got := book.DepthAtPrice(99, true); got != 6 {
		t.Fatalf("bid depth after cancel = %v, want 6", got)
	}
}

func TestOrderbookCanRunWithoutTradeHistoryRetention(t *testing.T) {
	book := NewOrderbookWithTradeHistory(false)
	placeLimit(t, book, 100, NewOrderWithID(1, 1, 5, false, 1))

	trades := placeLimit(t, book, 100, NewOrderWithID(2, 1, 5, true, 2))
	if len(trades) != 1 {
		t.Fatalf("returned trades = %d, want 1", len(trades))
	}
	if got := len(book.TradesSnapshot()); got != 0 {
		t.Fatalf("retained trades = %d, want 0", got)
	}
}
