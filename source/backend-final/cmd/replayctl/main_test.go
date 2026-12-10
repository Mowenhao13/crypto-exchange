package main

import (
	"net/http/httptest"
	"testing"
	"time"
)

func TestSameOrigin(t *testing.T) {
	request := httptest.NewRequest("POST", "http://127.0.0.1:39092/start", nil)
	request.Host = "127.0.0.1:39092"
	request.Header.Set("Origin", "http://127.0.0.1:39092")
	if !sameOrigin(request) {
		t.Fatal("same-origin request was rejected")
	}
	request.Header.Set("Origin", "http://evil.example")
	if sameOrigin(request) {
		t.Fatal("cross-origin request was accepted")
	}
}

func TestOperationState(t *testing.T) {
	ctl := &server{}
	if !ctl.beginOperation("start") {
		t.Fatal("first operation was rejected")
	}
	if ctl.beginOperation("stop") {
		t.Fatal("concurrent operation was accepted")
	}
	ctl.setOperationError(nil)
	ctl.endOperation()
	if ctl.lastOp != "start" {
		t.Fatalf("last operation=%q want=start", ctl.lastOp)
	}
	if ctl.lastErr != "" {
		t.Fatalf("last error=%q want empty", ctl.lastErr)
	}
	if time.Since(ctl.lastOpAt) > time.Minute {
		t.Fatal("operation timestamp was not recorded")
	}
}
