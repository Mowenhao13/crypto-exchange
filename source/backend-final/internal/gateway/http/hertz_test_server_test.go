package httpapi

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/network/standard"
)

type hertzTestServer struct {
	URL     string
	closeFn func()
}

// startHertzTestServer creates a listener-backed Hertz instance and copies the
// caller's routes into it. Hertz binds WithListener only at construction time,
// so reusing an engine built with the default host/port is not sufficient.
func startHertzTestServer(t *testing.T, register func(*server.Hertz)) *hertzTestServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := server.New(
		server.WithListener(ln),
		server.WithTransport(standard.NewTransporter),
		server.WithExitWaitTime(time.Second),
	)
	h.NoHijackConnPool = true
	h.KeepHijackedConns = true
	register(h)

	errCh := make(chan error, 1)
	go func() { errCh <- h.Run() }()
	return &hertzTestServer{
		URL: "http://" + ln.Addr().String(),
		closeFn: func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = h.Shutdown(ctx)
			select {
			case <-errCh:
			case <-time.After(time.Second):
				_ = h.Engine.Close()
			}
		},
	}
}

func performAuthenticatedRequestOnServer(t *testing.T, srv *hertzTestServer, ex *Exchange, userID int64, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	token := issueTestBearerToken(t, ex, userID)
	req, err := http.NewRequest(method, srv.URL+target, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	rec := httptest.NewRecorder()
	rec.Code = resp.StatusCode
	rec.Body.Write(data)
	return rec
}
