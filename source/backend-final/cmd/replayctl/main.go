package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	defaultAddr        = "127.0.0.1:39092"
	defaultStateRoot   = "/var/lib/crypto-exchange/nasdaq-multisymbol-soak"
	defaultStartScript = "/usr/local/libexec/crypto-exchange-replay-safe-start"
	defaultStopScript  = "/usr/local/libexec/crypto-exchange-replay-stop"
)

type unitStatus struct {
	Active   string `json:"active"`
	Sub      string `json:"sub"`
	Result   string `json:"result"`
	MainPID  string `json:"main_pid"`
	Restarts string `json:"restarts"`
}

type statusResponse struct {
	Units           map[string]unitStatus `json:"units"`
	CurrentRun      string                `json:"current_run,omitempty"`
	Busy            bool                  `json:"busy"`
	LastOperation   string                `json:"last_operation,omitempty"`
	LastOperationAt string                `json:"last_operation_at,omitempty"`
	LastError       string                `json:"last_error,omitempty"`
}

type server struct {
	addr        string
	stateRoot   string
	startScript string
	stopScript  string

	opMu     sync.Mutex
	busy     bool
	lastOp   string
	lastOpAt time.Time
	lastErr  string
}

func main() {
	ctl := &server{
		addr:        envOrDefault("REPLAYCTL_ADDR", defaultAddr),
		stateRoot:   envOrDefault("REPLAYCTL_STATE_ROOT", defaultStateRoot),
		startScript: envOrDefault("REPLAYCTL_START_SCRIPT", defaultStartScript),
		stopScript:  envOrDefault("REPLAYCTL_STOP_SCRIPT", defaultStopScript),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", ctl.handleIndex)
	mux.HandleFunc("/healthz", ctl.handleHealth)
	mux.HandleFunc("/status", ctl.handleStatus)
	mux.HandleFunc("/metrics", ctl.handleMetrics)
	mux.HandleFunc("/start", ctl.handleStart)
	mux.HandleFunc("/stop", ctl.handleStop)

	httpServer := &http.Server{
		Addr:              ctl.addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func envOrDefault(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func (s *server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	status := s.status()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(status)
}

func (s *server) status() statusResponse {
	units := make(map[string]unitStatus)
	for _, unit := range []string{
		"crypto-exchange.service",
		"crypto-exchange-itchreplay.service",
		"crypto-exchange-itch-observer.service",
	} {
		units[unit] = readUnitStatus(unit)
	}
	currentRun := ""
	if target, err := filepath.EvalSymlinks(filepath.Join(s.stateRoot, "current")); err == nil {
		currentRun = target
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()
	status := statusResponse{
		Units:         units,
		CurrentRun:    currentRun,
		Busy:          s.busy,
		LastOperation: s.lastOp,
		LastError:     s.lastErr,
	}
	if !s.lastOpAt.IsZero() {
		status.LastOperationAt = s.lastOpAt.Format(time.RFC3339)
	}
	return status
}

func readUnitStatus(unit string) unitStatus {
	output, err := exec.Command(
		"systemctl",
		"show",
		unit,
		"-p",
		"ActiveState",
		"-p",
		"SubState",
		"-p",
		"Result",
		"-p",
		"MainPID",
		"-p",
		"NRestarts",
	).Output()
	status := unitStatus{}
	if err != nil {
		status.Result = err.Error()
		return status
	}
	for _, line := range strings.Split(string(output), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		switch key {
		case "ActiveState":
			status.Active = value
		case "SubState":
			status.Sub = value
		case "Result":
			status.Result = value
		case "MainPID":
			status.MainPID = value
		case "NRestarts":
			status.Restarts = value
		}
	}
	return status
}

func (s *server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	status := s.status()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = fmt.Fprintln(w, "# HELP crypto_exchange_replay_control_ready Replay control HTTP service is ready.")
	_, _ = fmt.Fprintln(w, "# TYPE crypto_exchange_replay_control_ready gauge")
	_, _ = fmt.Fprintln(w, "crypto_exchange_replay_control_ready 1")
	_, _ = fmt.Fprintln(w, "# HELP crypto_exchange_replay_control_busy Replay control operation is running.")
	_, _ = fmt.Fprintln(w, "# TYPE crypto_exchange_replay_control_busy gauge")
	_, _ = fmt.Fprintf(w, "crypto_exchange_replay_control_busy %d\n", boolFloat(status.Busy))
	_, _ = fmt.Fprintln(w, "# HELP crypto_exchange_replay_control_unit_active Systemd unit is active.")
	_, _ = fmt.Fprintln(w, "# TYPE crypto_exchange_replay_control_unit_active gauge")
	for unit, unitStatus := range status.Units {
		_, _ = fmt.Fprintf(
			w,
			"crypto_exchange_replay_control_unit_active{unit=%q} %d\n",
			unit,
			boolFloat(unitStatus.Active == "active"),
		)
	}
	_, _ = fmt.Fprintln(w, "# HELP crypto_exchange_replay_control_last_operation_timestamp Unix timestamp of the last control operation.")
	_, _ = fmt.Fprintln(w, "# TYPE crypto_exchange_replay_control_last_operation_timestamp gauge")
	timestamp := int64(0)
	if !s.lastOpAt.IsZero() {
		timestamp = s.lastOpAt.Unix()
	}
	_, _ = fmt.Fprintf(w, "crypto_exchange_replay_control_last_operation_timestamp %d\n", timestamp)
}

func boolFloat(value bool) int {
	if value {
		return 1
	}
	return 0
}

func (s *server) handleIndex(w http.ResponseWriter, _ *http.Request) {
	status := s.status()
	var body strings.Builder
	body.WriteString("<h1>NASDAQ Replay Control</h1>")
	body.WriteString("<p>Start rotates the Exchange state, starts Exchange, the full one-round ITCH replay, then the observer.</p>")
	body.WriteString("<p><a href=\"/start\">Start replay</a> | <a href=\"/stop\">Stop replay</a></p>")
	body.WriteString("<table><tr><th>Unit</th><th>State</th><th>Result</th><th>PID</th><th>Restarts</th></tr>")
	for unit, unitStatus := range status.Units {
		fmt.Fprintf(
			&body,
			"<tr><td>%s</td><td>%s/%s</td><td>%s</td><td>%s</td><td>%s</td></tr>",
			html.EscapeString(unit),
			html.EscapeString(unitStatus.Active),
			html.EscapeString(unitStatus.Sub),
			html.EscapeString(unitStatus.Result),
			html.EscapeString(unitStatus.MainPID),
			html.EscapeString(unitStatus.Restarts),
		)
	}
	body.WriteString("</table>")
	if status.CurrentRun != "" {
		fmt.Fprintf(&body, "<p>Current run: <code>%s</code></p>", html.EscapeString(status.CurrentRun))
	}
	if status.LastOperation != "" {
		fmt.Fprintf(
			&body,
			"<p>Last operation: %s at %s</p>",
			html.EscapeString(status.LastOperation),
			html.EscapeString(status.LastOperationAt),
		)
	}
	if status.LastError != "" {
		fmt.Fprintf(&body, "<p class=\"error\">Last error: %s</p>", html.EscapeString(status.LastError))
	}
	writeHTML(w, http.StatusOK, "NASDAQ Replay Control", body.String())
}

func (s *server) handleStart(w http.ResponseWriter, r *http.Request) {
	s.handleOperation(w, r, "start", s.startScript, 10*time.Minute)
}

func (s *server) handleStop(w http.ResponseWriter, r *http.Request) {
	s.handleOperation(w, r, "stop", s.stopScript, 2*time.Minute)
}

func (s *server) handleOperation(
	w http.ResponseWriter,
	r *http.Request,
	name string,
	script string,
	timeout time.Duration,
) {
	if r.Method == http.MethodGet {
		body := fmt.Sprintf(
			"<h1>Confirm replay %s</h1><p>%s</p><form method=\"post\" action=\"/%s\"><button type=\"submit\">Confirm %s</button></form><p><a href=\"/\">Cancel</a></p>",
			html.EscapeString(name),
			html.EscapeString(operationDescription(name)),
			html.EscapeString(name),
			html.EscapeString(name),
		)
		writeHTML(w, http.StatusOK, "Confirm replay "+name, body)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !sameOrigin(r) {
		http.Error(w, "cross-origin request rejected", http.StatusForbidden)
		return
	}
	if !s.beginOperation(name) {
		http.Error(w, "another replay operation is running", http.StatusConflict)
		return
	}
	defer s.endOperation()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, script)
	output, err := cmd.CombinedOutput()
	if err != nil {
		s.setOperationError(err)
		body := fmt.Sprintf(
			"<h1>Replay %s failed</h1><p>%s</p><pre>%s</pre><p><a href=\"/\">Back</a></p>",
			html.EscapeString(name),
			html.EscapeString(err.Error()),
			html.EscapeString(string(output)),
		)
		writeHTML(w, http.StatusInternalServerError, "Replay operation failed", body)
		return
	}
	body := fmt.Sprintf(
		"<h1>Replay %s complete</h1><pre>%s</pre><p><a href=\"/\">Back to status</a></p>",
		html.EscapeString(name),
		html.EscapeString(string(output)),
	)
	writeHTML(w, http.StatusOK, "Replay operation complete", body)
}

func operationDescription(name string) string {
	if name == "start" {
		return "This stops active replay services, archives the existing Exchange state, starts a fresh Exchange and a single full ITCH replay, then starts the observer."
	}
	return "This stops the replay and observer services. Exchange remains available for monitoring."
}

func sameOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	parsed, err := url.Parse(origin)
	return err == nil && strings.EqualFold(parsed.Host, r.Host)
}

func (s *server) beginOperation(name string) bool {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.busy {
		return false
	}
	s.busy = true
	s.lastOp = name
	s.lastOpAt = time.Now()
	s.lastErr = ""
	return true
}

func (s *server) endOperation() {
	s.opMu.Lock()
	s.busy = false
	s.opMu.Unlock()
}

func (s *server) setOperationError(err error) {
	s.opMu.Lock()
	if err == nil {
		s.lastErr = ""
	} else {
		s.lastErr = err.Error()
	}
	s.opMu.Unlock()
}

func writeHTML(w http.ResponseWriter, status int, title, body string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(
		w,
		"<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>%s</title><style>body{font-family:system-ui,sans-serif;max-width:980px;margin:40px auto;padding:0 20px;background:#111827;color:#e5e7eb}a{color:#7dd3fc}table{border-collapse:collapse;width:100%%}th,td{border:1px solid #374151;padding:8px;text-align:left}th{background:#1f2937}button{padding:10px 18px;font-size:16px;cursor:pointer}pre{white-space:pre-wrap;background:#1f2937;padding:16px;border-radius:8px}.error{color:#f87171}</style></head><body>%s</body></html>",
		html.EscapeString(title),
		body,
	)
}
