package server

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/cloudwego/hertz/pkg/network/standard"
)

func TestProbesUseReadinessCheck(t *testing.T) {
	h := New(Config{Addr: "127.0.0.1:0"})
	RegisterProbes(h, func() error { return context.DeadlineExceeded })
	resp := ut.PerformRequest(h.Engine, http.MethodGet, "/livez", nil)
	if resp.Code != http.StatusOK {
		t.Fatalf("livez status=%d", resp.Code)
	}
	resp = ut.PerformRequest(h.Engine, http.MethodGet, "/readyz", nil)
	if resp.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz status=%d", resp.Code)
	}
}

func TestServeShutsDownOnContextCancel(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := server.New(server.WithListener(ln), server.WithTransport(standard.NewTransporter), server.WithExitWaitTime(time.Second))
	h.GET("/livez", func(_ context.Context, ctx *app.RequestContext) { ctx.String(200, "ok") })
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- Serve(ctx, h) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down")
	}
}
