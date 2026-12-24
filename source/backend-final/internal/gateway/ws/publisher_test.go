package ws

import (
	"encoding/json"
	"testing"
)

func TestPublisherSerializesOnceAndEvictsSlowSubscriber(t *testing.T) {
	pub := NewPublisher[map[string]int]()
	fast, err := pub.Subscribe(2)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.Close()
	slow, err := pub.Subscribe(1)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := pub.Publish(map[string]int{"sequence": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := pub.Publish(map[string]int{"sequence": 2}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-slow.Done():
	default:
		t.Fatal("slow subscriber was not evicted")
	}
	first := <-fast.Messages()
	second := <-fast.Messages()
	var a, b map[string]int
	if err := json.Unmarshal(first, &a); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(second, &b); err != nil {
		t.Fatal(err)
	}
	if a["sequence"] != 1 || b["sequence"] != 2 {
		t.Fatalf("unexpected frames: %s %s", first, second)
	}
}
