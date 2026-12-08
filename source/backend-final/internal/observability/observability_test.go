package observability

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestSetupServesMetricsAndHealth(t *testing.T) {
	provider, err := Setup(context.Background(), Config{
		ServiceName: "observability-test",
		MetricsAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := provider.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	}()

	provider.SetChecks(
		func() error { return nil },
		func() error { return nil },
	)

	baseURL := "http://" + provider.MetricsAddr()
	for _, path := range []string{"/metrics", "/livez", "/readyz", "/status"} {
		response, err := http.Get(baseURL + path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil {
			t.Fatalf("%s: read: %v", path, readErr)
		}
		if response.StatusCode != http.StatusOK {
			t.Fatalf("%s: status=%d body=%s", path, response.StatusCode, body)
		}
		if path == "/metrics" && !strings.Contains(string(body), "go_goroutine_count") {
			t.Fatalf("/metrics does not contain OpenTelemetry runtime metrics: %s", body[:min(len(body), 512)])
		}
	}
}
