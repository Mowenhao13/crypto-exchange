package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
)

type Context interface {
	Request() *http.Request
	Response() http.ResponseWriter
	Param(name string) string
	QueryParam(name string) string
	Bind(target any) error
	JSON(code int, value any) error
	String(code int, body string) error
	NoContent(code int) error
	Set(key string, value any)
	Get(key string) any
	Reject(code int, message string)
}

type HandlerFunc func(Context) error

// errResponseWritten signals that a middleware already wrote the response and
// the remaining handler chain must stop.
var errResponseWritten = errors.New("response already written")

func HertzHandler(next HandlerFunc) app.HandlerFunc {
	return func(c context.Context, ctx *app.RequestContext) {
		adapter, err := newHertzContext(c, ctx)
		if err != nil {
			ctx.AbortWithStatusJSON(http.StatusBadRequest, APIError{Error: err.Error()})
			return
		}
		if err := next(adapter); err != nil && !adapter.wrote {
			ctx.AbortWithStatusJSON(http.StatusInternalServerError, APIError{Error: err.Error()})
		}
	}
}

// HertzWebSocketHandler adapts a Context handler through Hertz's standard
// http.Handler bridge. Unlike HertzHandler, the writer is the adaptor's
// hijack-capable ResponseWriter required by gorilla/websocket.
func HertzWebSocketHandler(next HandlerFunc, paramNames ...string) app.HandlerFunc {
	return func(c context.Context, hctx *app.RequestContext) {
		params := make(map[string]string, len(paramNames))
		for _, name := range paramNames {
			params[name] = hctx.Param(name)
		}
		std := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := &stdContext{req: r, writer: w, params: params}
			if err := next(ctx); err != nil {
				if ctx.status == 0 {
					http.Error(w, err.Error(), http.StatusInternalServerError)
				}
			}
		})
		adaptor.HertzHandler(std)(c, hctx)
	}
}

type stdContext struct {
	req    *http.Request
	writer http.ResponseWriter
	params map[string]string
	values map[string]any
	status int
}

func (s *stdContext) Request() *http.Request        { return s.req }
func (s *stdContext) Response() http.ResponseWriter { return s.writer }
func (s *stdContext) Param(name string) string      { return s.params[name] }
func (s *stdContext) QueryParam(name string) string { return s.req.URL.Query().Get(name) }
func (s *stdContext) Bind(target any) error         { return json.NewDecoder(s.req.Body).Decode(target) }
func (s *stdContext) JSON(code int, value any) error {
	s.status = code
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	s.writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	s.writer.Header().Set("Content-Length", strconv.Itoa(len(data)))
	s.writer.WriteHeader(code)
	_, err = s.writer.Write(data)
	return err
}
func (s *stdContext) String(code int, body string) error {
	s.status = code
	s.writer.WriteHeader(code)
	_, err := s.writer.Write([]byte(body))
	return err
}
func (s *stdContext) NoContent(code int) error {
	s.status = code
	s.writer.WriteHeader(code)
	return nil
}
func (s *stdContext) Set(key string, value any) {
	if s.values == nil {
		s.values = make(map[string]any)
	}
	s.values[key] = value
}
func (s *stdContext) Get(key string) any { return s.values[key] }
func (s *stdContext) Reject(code int, message string) {
	s.status = code
	http.Error(s.writer, message, code)
}

type hertzContext struct {
	ctx   *app.RequestContext
	req   *http.Request
	wrote bool
}

func newHertzContext(c context.Context, ctx *app.RequestContext) (*hertzContext, error) {
	body, err := ctx.Body()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(c, string(ctx.Method()), ctx.URI().String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	ctx.Request.Header.VisitAll(func(k, v []byte) { req.Header.Add(string(k), string(v)) })
	return &hertzContext{ctx: ctx, req: req}, nil
}
func (h *hertzContext) Request() *http.Request { return h.req }
func (h *hertzContext) Response() http.ResponseWriter {
	return adaptor.GetCompatResponseWriter(&h.ctx.Response)
}
func (h *hertzContext) Param(name string) string      { return h.ctx.Param(name) }
func (h *hertzContext) QueryParam(name string) string { return h.ctx.Query(name) }
func (h *hertzContext) Bind(target any) error {
	body, err := h.ctx.Body()
	if err != nil {
		return err
	}
	return json.Unmarshal(body, target)
}
func (h *hertzContext) JSON(code int, value any) error {
	h.wrote = true
	h.ctx.AbortWithStatusJSON(code, value)
	return nil
}
func (h *hertzContext) String(code int, body string) error {
	h.wrote = true
	h.ctx.Abort()
	h.ctx.SetStatusCode(code)
	h.ctx.Response.Header.SetContentType("text/plain; charset=utf-8")
	h.ctx.Response.SetBodyString(body)
	return nil
}
func (h *hertzContext) NoContent(code int) error {
	h.wrote = true
	h.ctx.SetStatusCode(code)
	return nil
}
func (h *hertzContext) Set(key string, value any) { h.ctx.Set(key, value) }
func (h *hertzContext) Get(key string) any        { value, _ := h.ctx.Get(key); return value }
func (h *hertzContext) Reject(code int, message string) {
	h.wrote = true
	h.ctx.AbortWithStatusJSON(code, APIError{Error: message})
}
