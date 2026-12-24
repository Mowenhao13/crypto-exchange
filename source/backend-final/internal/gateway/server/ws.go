package server

import (
	"net/http"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
)

// UpgradeHandler adapts a standard net/http WebSocket handshake to Hertz.
func UpgradeHandler(handler http.Handler) app.HandlerFunc {
	return adaptor.HertzHandler(handler)
}
