package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
	"github.com/labstack/echo/v4"
)

// Context is the framework-neutral request surface used by gateway handlers.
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
}

type HandlerFunc func(Context) error

// EchoAdapter keeps the transitional Echo path compiling while handlers are
// migrated to the neutral Context contract.
type EchoAdapter struct{}

func (EchoAdapter) Wrap(next HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error { return next(&echoContext{c: c}) }
}

type echoContext struct{ c echo.Context }

func (e *echoContext) Request() *http.Request             { return e.c.Request() }
func (e *echoContext) Response() http.ResponseWriter      { return e.c.Response() }
func (e *echoContext) Param(name string) string           { return e.c.Param(name) }
func (e *echoContext) QueryParam(name string) string      { return e.c.QueryParam(name) }
func (e *echoContext) Bind(target any) error              { return e.c.Bind(target) }
func (e *echoContext) JSON(code int, value any) error     { return e.c.JSON(code, value) }
func (e *echoContext) String(code int, body string) error { return e.c.String(code, body) }
func (e *echoContext) NoContent(code int) error           { return e.c.NoContent(code) }
func (e *echoContext) Set(key string, value any)          { e.c.Set(key, value) }
func (e *echoContext) Get(key string) any                 { return e.c.Get(key) }

// HertzHandler adapts a neutral handler to Hertz.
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
	h.ctx.JSON(code, value)
	return nil
}
func (h *hertzContext) String(code int, body string) error {
	h.wrote = true
	h.ctx.String(code, "%s", body)
	return nil
}
func (h *hertzContext) NoContent(code int) error {
	h.wrote = true
	h.ctx.SetStatusCode(code)
	return nil
}
func (h *hertzContext) Set(key string, value any) { h.ctx.Set(key, value) }
func (h *hertzContext) Get(key string) any        { value, _ := h.ctx.Get(key); return value }
