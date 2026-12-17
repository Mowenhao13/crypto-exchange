package marketdata

import (
	"net/http"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
)

// HertzAdapter is the standard-handler bridge used for WebSocket upgrades.
func HertzAdapter(handler http.Handler) app.HandlerFunc {
	return adaptor.HertzHandler(handler)
}
