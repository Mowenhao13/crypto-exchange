package httpapi

import (
	"bytes"
	"net/http/httptest"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
)

func newHertzTestEngine() *server.Hertz { return server.New() }

func performHertzRequest(e *server.Hertz, method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	var payload *ut.Body
	if body != "" {
		payload = &ut.Body{Body: bytes.NewBufferString(body), Len: len(body)}
	}
	var hs []ut.Header
	for k, v := range headers {
		hs = append(hs, ut.Header{Key: k, Value: v})
	}
	resp := ut.PerformRequest(e.Engine, method, target, payload, hs...)
	rec := httptest.NewRecorder()
	rec.Code = resp.Code
	rec.Body.Write(resp.Body.Bytes())
	return rec
}
