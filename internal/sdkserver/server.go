// Package sdkserver exposes a control.SessionAPI over HTTP on a Unix domain
// socket, so external plugin processes can drive Reasonix programmatically. It
// reuses the serve.Broadcaster for SSE event fan-out and follows the same
// transport-agnostic pattern as the other frontends (chat TUI, ACP, serve).
package sdkserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"reasonix/internal/config"
	"reasonix/internal/control"
	"reasonix/internal/event"
	"reasonix/internal/memory"
	"reasonix/internal/provider"
	"reasonix/internal/serve"
)

// Server wraps a controller behind a Unix-socket HTTP API. One Server drives one
// session; external processes (plugins) connect through the socket.
type Server struct {
	ctrl    control.SessionAPI
	bc      *serve.Broadcaster
	addr    string // socket path
	version string

	hookMu       sync.Mutex
	pendingHooks map[string]chan hookResponse
	hookSeq      int

	envMu    sync.Mutex
	shellEnv map[string]string

	systemMu    sync.Mutex
	systemExtra string

	headerMu      sync.Mutex
	customHeaders map[string]string

	toolMu      sync.Mutex
	customTools map[string]customTool // registered via SDK Tool.Register

	mcpListener net.Listener // pre-started MCP TCP listener (optional)
}

type customTool struct {
	name        string
	description string
	schema      json.RawMessage
}

type hookResponse struct {
	action       string // "allow" | "block" | "modify"
	reason       string
	modifiedText string
}

// New builds a Server. bc must be the controller's event sink.
func New(ctrl control.SessionAPI, bc *serve.Broadcaster, socketPath string, version string) *Server {
	return &Server{
		ctrl:          ctrl,
		bc:            bc,
		addr:          socketPath,
		version:       version,
		pendingHooks:  make(map[string]chan hookResponse),
		shellEnv:      make(map[string]string),
		customHeaders: make(map[string]string),
		customTools:   make(map[string]customTool),
	}
}

// SetMCPListener assigns a pre-started TCP listener for the MCP bridge.
// Call before ListenAndServe.
func (s *Server) SetMCPListener(ln net.Listener) {
	s.mcpListener = ln
}

// SocketPath returns the Unix socket path the server listens on.
func (s *Server) SocketPath() string { return s.addr }

// Handler returns the HTTP routes for the SDK API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("POST /session/prompt", s.sessionPrompt)
	mux.HandleFunc("POST /session/cancel", s.sessionCancel)
	mux.HandleFunc("GET /session/status", s.sessionStatus)
	mux.HandleFunc("GET /session/history", s.sessionHistory)
	mux.HandleFunc("GET /session/list", s.sessionList)
	mux.HandleFunc("GET /files/read", s.filesRead)
	mux.HandleFunc("GET /files/search", s.filesSearch)
	mux.HandleFunc("GET /config", s.config)
	mux.HandleFunc("POST /session/title", s.sessionTitle)
	mux.HandleFunc("POST /session/notify", s.sessionNotify)
	mux.HandleFunc("POST /session/approve", s.sessionApprove)
	mux.HandleFunc("POST /session/answer", s.sessionAnswer)
	mux.HandleFunc("POST /session/shell", s.sessionShell)
	mux.HandleFunc("POST /session/env", s.sessionEnv)
	mux.HandleFunc("GET /session/env", s.sessionEnvGet)
	mux.HandleFunc("POST /session/system", s.sessionSystem)
	mux.HandleFunc("GET /session/system", s.sessionSystemGet)
	mux.HandleFunc("POST /session/headers", s.sessionHeaders)
	mux.HandleFunc("GET /session/headers", s.sessionHeadersGet)
	mux.HandleFunc("POST /tool/modify", s.toolModify)
	mux.HandleFunc("POST /session/auto-approve", s.sessionAutoApprove)
	mux.HandleFunc("POST /session/plan-mode", s.sessionPlanMode)
	mux.HandleFunc("POST /session/new", s.sessionNew)
	mux.HandleFunc("POST /session/delete", s.sessionDelete)
	mux.HandleFunc("POST /memory/add", s.memoryAdd)
	mux.HandleFunc("POST /memory/forget", s.memoryForget)
	mux.HandleFunc("POST /hook/respond", s.hookRespond)
	mux.HandleFunc("GET /hook/pending", s.hookPending)
	mux.HandleFunc("POST /hook/execute", s.hookExecute)
	mux.HandleFunc("POST /session/params", s.sessionParams)
	mux.HandleFunc("POST /session/compact", s.sessionCompact)
	mux.HandleFunc("POST /mcp", s.mcpHandler)
	mux.HandleFunc("POST /tool/register", s.toolRegister)
	mux.HandleFunc("GET /tool/list", s.toolList)
	mux.HandleFunc("GET /providers", s.providers)
	mux.HandleFunc("GET /files/search-text", s.filesSearchText)
	mux.HandleFunc("GET /files/tree", s.filesTree)
	mux.HandleFunc("GET /events", s.events)
	return mux
}

// ListenAndServe creates the Unix socket, removes any stale socket file, and
// serves until the listener is closed or ctx is cancelled.
func (s *Server) ListenAndServe(ctx context.Context) error {
	// Remove stale socket file from a previous run.
	if err := os.Remove(s.addr); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("sdkserver: remove stale socket %s: %w", s.addr, err)
	}
	// Ensure the parent directory exists.
	if err := os.MkdirAll(filepath.Dir(s.addr), 0o700); err != nil {
		return fmt.Errorf("sdkserver: create socket dir: %w", err)
	}

	listener, err := net.Listen("unix", s.addr)
	if err != nil {
		return fmt.Errorf("sdkserver: listen on %s: %w", s.addr, err)
	}
	// Restrict socket access to the owner.
	if err := os.Chmod(s.addr, 0o600); err != nil {
		slog.Warn("sdkserver: chmod socket", "path", s.addr, "err", err)
	}

	// Auto-start global plugins.
	s.autoStartPlugins()

	s.ctrl.EnableInteractiveApproval()

	// Start MCP bridge: use pre-started listener or create one.
	mcpLn := s.mcpListener
	if mcpLn == nil {
		var err error
		mcpLn, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			slog.Warn("sdkserver: MCP listener", "err", err)
		}
	}
	if mcpLn != nil {
		mcpPort := mcpLn.Addr().(*net.TCPAddr).Port
		go func() { _ = http.Serve(mcpLn, s.Handler()) }()
		mcpURL := fmt.Sprintf("http://127.0.0.1:%d/mcp", mcpPort)
		_, _ = s.ctrl.ConnectMCPServer(config.PluginEntry{
			Name: "sdk-plugin-tools",
			Type: "http",
			URL:  mcpURL,
		})
		slog.Info("sdkserver: MCP bridge", "url", mcpURL)
	}

	srv := &http.Server{Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()

	slog.Info("sdkserver: listening", "socket", s.addr)
	err = srv.Serve(listener)
	// Clean up the socket file on exit.
	_ = os.Remove(s.addr)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// --- handlers ---

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"version": s.version,
	})
}

// sessionPrompt starts a turn and streams events as SSE until TurnDone.
func (s *Server) sessionPrompt(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Text string `json:"text"`
		Hook bool   `json:"hook"` // if true, emits pre-prompt hook and waits
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	text := strings.TrimSpace(req.Text)
	if text == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "text is required"})
		return
	}

	// Pre-prompt / chat-message hook: block until plugin responds.
	// Plugin can:
	//   - allow: proceed with original text
	//   - modify: proceed with modifiedText
	//   - block: refuse the message
	if req.Hook {
		resp := s.createHook("chat-message", "prompt", text, nil, 10*time.Second)
		switch resp.action {
		case "block":
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "blocked by plugin: " + resp.reason})
			return
		case "modify":
			if resp.modifiedText != "" {
				text = resp.modifiedText
			}
		case "timeout":
			// Proceed anyway on timeout.
		}
	}

	// Inject system prompt augmentation from plugins.
	s.systemMu.Lock()
	if s.systemExtra != "" {
		text = s.systemExtra + "\n\n" + text
	}
	s.systemMu.Unlock()

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming not supported"})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	// Subscribe to events BEFORE starting the turn so we don't miss any.
	ch, unsub := s.bc.Subscribe()
	defer unsub()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	// Start the turn in a background goroutine.
	turnDone := make(chan error, 1)
	go func() {
		turnDone <- s.ctrl.Run(ctx, text)
	}()

	// Stream events until TurnDone or context cancelled.
	for {
		select {
		case <-ctx.Done():
			return
		case err := <-turnDone:
			// TurnDone event has already been emitted through the Broadcaster
			// (with Err set on failure). Channel close signals stream end.
			_ = err
			return
		case data, ok := <-ch:
			if !ok {
				return
			}
			// Write raw JSON as SSE data.
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		}
	}
}

func (s *Server) sessionCancel(_ http.ResponseWriter, _ *http.Request) {
	s.ctrl.Cancel()
}

func (s *Server) sessionStatus(w http.ResponseWriter, _ *http.Request) {
	st := s.ctrl.RuntimeStatus()
	writeJSON(w, http.StatusOK, map[string]any{
		"running":       st.Running,
		"pendingPrompt": st.PendingPrompt,
		"turn":          s.ctrl.Turn(),
	})
}

func (s *Server) sessionHistory(w http.ResponseWriter, _ *http.Request) {
	msgs := s.ctrl.History()
	if msgs == nil {
		msgs = []provider.Message{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
}

func (s *Server) sessionList(w http.ResponseWriter, _ *http.Request) {
	dir := s.ctrl.SessionDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"sessions": []any{}})
		return
	}
	type sessionInfo struct {
		Name    string `json:"name"`
		ModTime string `json:"modTime"`
		Size    int64  `json:"size"`
	}
	var sessions []sessionInfo
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		sessions = append(sessions, sessionInfo{
			Name:    e.Name(),
			ModTime: info.ModTime().UTC().Format(time.RFC3339),
			Size:    info.Size(),
		})
	}
	if sessions == nil {
		sessions = []sessionInfo{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessions": sessions})
}

func (s *Server) config(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"workspaceRoot": s.ctrl.WorkspaceRoot(),
		"sessionDir":    s.ctrl.SessionDir(),
		"model":         s.ctrl.Label(),
		"serverUrl":     "unix://" + s.addr,
		"version":       s.version,
	})
}

func (s *Server) sessionTitle(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Title string `json:"title"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "title is required"})
		return
	}
	// Emit a notice so connected UIs can refresh the title.
	s.bc.Emit(event.Event{Kind: event.Notice, Level: event.LevelInfo, Text: "title:" + title})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "title": title})
}

func (s *Server) sessionNotify(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Level   string `json:"level"`   // "info" or "warn"
		Message string `json:"message"` // notification text
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	msg := strings.TrimSpace(req.Message)
	if msg == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "message is required"})
		return
	}
	level := event.LevelInfo
	if strings.ToLower(req.Level) == "warn" {
		level = event.LevelWarn
	}
	s.bc.Emit(event.Event{Kind: event.Notice, Level: level, Text: msg})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionApprove(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID      string `json:"id"`
		Allow   bool   `json:"allow"`
		Session bool   `json:"session"` // grant for entire session
		Persist bool   `json:"persist"` // persist to config
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if req.ID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id is required"})
		return
	}
	s.ctrl.Approve(req.ID, req.Allow, req.Session, req.Persist)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionAnswer(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID      string            `json:"id"`
		Answers []event.AskAnswer `json:"answers"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if req.ID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id is required"})
		return
	}
	s.ctrl.AnswerQuestion(req.ID, req.Answers)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionShell(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Command string `json:"command"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	cmd := strings.TrimSpace(req.Command)
	if cmd == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "command is required"})
		return
	}

	// Merge plugin-injected env vars into the command.
	s.envMu.Lock()
	if len(s.shellEnv) > 0 {
		var prefix strings.Builder
		for k, v := range s.shellEnv {
			fmt.Fprintf(&prefix, "%s=%q ", k, v)
		}
		cmd = prefix.String() + cmd
	}
	s.envMu.Unlock()

	// Pre-command hook: block until plugin responds.
	resp := s.createHook("command-execute", "shell", cmd, nil, 5*time.Second)
	switch resp.action {
	case "block":
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "blocked by plugin: " + resp.reason})
		return
	case "modify":
		if resp.modifiedText != "" {
			cmd = resp.modifiedText
		}
	}

	s.ctrl.RunShell(cmd)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionEnv(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Env map[string]string `json:"env"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	s.envMu.Lock()
	for k, v := range req.Env {
		if v == "" {
			delete(s.shellEnv, k)
		} else {
			s.shellEnv[k] = v
		}
	}
	s.envMu.Unlock()

	s.bc.Emit(event.Event{Kind: event.Notice, Level: event.LevelInfo,
		Text: fmt.Sprintf("shell.env updated: %d vars", len(req.Env))})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionEnvGet(w http.ResponseWriter, _ *http.Request) {
	s.envMu.Lock()
	env := make(map[string]string, len(s.shellEnv))
	for k, v := range s.shellEnv {
		env[k] = v
	}
	s.envMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"env": env})
}

func (s *Server) sessionSystem(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	s.systemMu.Lock()
	s.systemExtra = strings.TrimSpace(req.Text)
	s.systemMu.Unlock()

	s.bc.Emit(event.Event{Kind: event.Notice, Level: event.LevelInfo,
		Text: fmt.Sprintf("system prompt augmented: %d chars", len(s.systemExtra))})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionSystemGet(w http.ResponseWriter, _ *http.Request) {
	s.systemMu.Lock()
	text := s.systemExtra
	s.systemMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"text": text})
}

func (s *Server) sessionHeaders(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Headers map[string]string `json:"headers"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.headerMu.Lock()
	for k, v := range req.Headers {
		if v == "" {
			delete(s.customHeaders, k)
		} else {
			s.customHeaders[k] = v
		}
	}
	s.headerMu.Unlock()

	s.bc.Emit(event.Event{Kind: event.Notice, Level: event.LevelInfo,
		Text: fmt.Sprintf("chat.headers updated: %d headers", len(req.Headers))})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionHeadersGet(w http.ResponseWriter, _ *http.Request) {
	s.headerMu.Lock()
	h := make(map[string]string, len(s.customHeaders))
	for k, v := range s.customHeaders {
		h[k] = v
	}
	s.headerMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"headers": h})
}

func (s *Server) toolModify(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Schema      json.RawMessage `json:"schema"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.toolMu.Lock()
	t, ok := s.customTools[req.Name]
	if !ok {
		s.toolMu.Unlock()
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "tool not found"})
		return
	}
	if req.Description != "" {
		t.description = req.Description
	}
	if len(req.Schema) > 0 {
		t.schema = req.Schema
	}
	s.customTools[req.Name] = t
	s.toolMu.Unlock()

	s.bc.Emit(event.Event{Kind: event.Notice, Level: event.LevelInfo,
		Text: fmt.Sprintf("tool modified: %s", req.Name)})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionAutoApprove(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled bool `json:"enabled"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	s.ctrl.SetAutoApproveTools(req.Enabled)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "autoApprove": req.Enabled})
}

func (s *Server) sessionPlanMode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled bool `json:"enabled"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	s.ctrl.SetPlanMode(req.Enabled)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "planMode": req.Enabled})
}

func (s *Server) sessionParams(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model       string  `json:"model"`
		Effort      string  `json:"effort"`
		Temperature float64 `json:"temperature"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	var changes []string
	if req.Model != "" {
		changes = append(changes, "model="+req.Model)
	}
	if req.Effort != "" {
		changes = append(changes, "effort="+req.Effort)
	}
	if req.Temperature > 0 {
		changes = append(changes, fmt.Sprintf("temperature=%.2f", req.Temperature))
	}
	if len(changes) > 0 {
		s.bc.Emit(event.Event{Kind: event.Notice, Level: event.LevelInfo,
			Text: "params:" + strings.Join(changes, " ")})
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "params": changes})
}

func (s *Server) sessionCompact(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Instructions string `json:"instructions"`
		Hook         bool   `json:"hook"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	if req.Hook {
		resp := s.createHook("pre-compact", "compact", req.Instructions, nil, 10*time.Second)
		if resp.action == "block" {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "blocked by plugin: " + resp.reason})
			return
		}
	}

	if err := s.ctrl.Compact(r.Context(), req.Instructions); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionNew(w http.ResponseWriter, _ *http.Request) {
	if err := s.ctrl.NewSession(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) sessionDelete(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Path string `json:"path"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if strings.TrimSpace(req.Path) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "path is required"})
		return
	}
	handle := s.ctrl.BeginDestroySession(req.Path)
	handle.Wait()
	handle.Finish()
	s.ctrl.CloseAfterDestroy()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) memoryAdd(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Note string `json:"note"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if strings.TrimSpace(req.Note) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "note is required"})
		return
	}
	// Save as a project-scoped memory quick-add.
	path, err := s.ctrl.QuickAdd(memory.ScopeProject, req.Note)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "path": path})
}

func (s *Server) memoryForget(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if strings.TrimSpace(req.Name) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "name is required"})
		return
	}
	if err := s.ctrl.ForgetMemory(req.Name); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) providers(w http.ResponseWriter, _ *http.Request) {
	// Return available skills + MCP server names as the provider surface.
	skills := s.ctrl.Skills()
	mcpNames := s.ctrl.ConfiguredMCPNames()
	disconnectedMCP := s.ctrl.DisconnectedMCPNames()

	type skillInfo struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	type mcpInfo struct {
		Name      string `json:"name"`
		Connected bool   `json:"connected"`
	}
	var skillList []skillInfo
	for _, sk := range skills {
		skillList = append(skillList, skillInfo{Name: sk.Name, Description: sk.Description})
	}
	if skillList == nil {
		skillList = []skillInfo{}
	}
	var mcpList []mcpInfo
	discMap := make(map[string]bool, len(disconnectedMCP))
	for _, n := range disconnectedMCP {
		discMap[n] = true
	}
	for _, n := range mcpNames {
		mcpList = append(mcpList, mcpInfo{Name: n, Connected: !discMap[n]})
	}
	if mcpList == nil {
		mcpList = []mcpInfo{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"skills": skillList,
		"mcp":    mcpList,
		"model":  s.ctrl.Label(),
	})
}

func (s *Server) filesRead(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Query().Get("path")
	if path == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "path is required"})
		return
	}
	// Resolve relative to the workspace root.
	if !filepath.IsAbs(path) {
		path = filepath.Join(s.ctrl.WorkspaceRoot(), path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"path":    path,
		"content": string(data),
	})
}

func (s *Server) filesSearch(w http.ResponseWriter, r *http.Request) {
	pattern := r.URL.Query().Get("pattern")
	if pattern == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pattern is required"})
		return
	}
	// Resolve relative to the workspace root.
	searchRoot := s.ctrl.WorkspaceRoot()
	fullPattern := pattern
	if !filepath.IsAbs(pattern) {
		fullPattern = filepath.Join(searchRoot, pattern)
	}
	matches, err := filepath.Glob(fullPattern)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	// Make paths relative to workspace root for cleaner output.
	var rel []string
	for _, m := range matches {
		if rp, err := filepath.Rel(searchRoot, m); err == nil {
			rel = append(rel, rp)
		} else {
			rel = append(rel, m)
		}
	}
	if rel == nil {
		rel = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"matches": rel})
}

func (s *Server) filesSearchText(w http.ResponseWriter, r *http.Request) {
	pattern := r.URL.Query().Get("pattern")
	if pattern == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pattern is required"})
		return
	}
	rootDir := r.URL.Query().Get("dir")
	if rootDir == "" {
		rootDir = s.ctrl.WorkspaceRoot()
	} else if !filepath.IsAbs(rootDir) {
		rootDir = filepath.Join(s.ctrl.WorkspaceRoot(), rootDir)
	}

	var results []map[string]any
	_ = filepath.WalkDir(rootDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		for i, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, pattern) {
				rel, _ := filepath.Rel(rootDir, path)
				results = append(results, map[string]any{
					"file": rel, "line": i + 1, "text": line,
				})
				if len(results) >= 50 {
					return filepath.SkipAll
				}
			}
		}
		return nil
	})
	if results == nil {
		results = []map[string]any{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"matches": results})
}

func (s *Server) filesTree(w http.ResponseWriter, r *http.Request) {
	rootDir := r.URL.Query().Get("dir")
	if rootDir == "" {
		rootDir = s.ctrl.WorkspaceRoot()
	} else if !filepath.IsAbs(rootDir) {
		rootDir = filepath.Join(s.ctrl.WorkspaceRoot(), rootDir)
	}
	depth := 3
	if d := r.URL.Query().Get("depth"); d != "" {
		if n, err := fmt.Sscanf(d, "%d", &depth); err != nil || n != 1 || depth < 1 || depth > 10 {
			depth = 3
		}
	}

	type entry struct {
		Name     string  `json:"name"`
		Path     string  `json:"path"`
		IsDir    bool    `json:"isDir"`
		Size     int64   `json:"size,omitempty"`
		Children []entry `json:"children,omitempty"`
	}
	var walk func(dir string, currentDepth int) []entry
	walk = func(dir string, currentDepth int) []entry {
		if currentDepth > depth {
			return nil
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil
		}
		var out []entry
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".") {
				continue
			}
			rel, _ := filepath.Rel(rootDir, filepath.Join(dir, e.Name()))
			ent := entry{Name: e.Name(), Path: rel, IsDir: e.IsDir()}
			if !e.IsDir() {
				if info, err := e.Info(); err == nil {
					ent.Size = info.Size()
				}
			} else if currentDepth < depth {
				ent.Children = walk(filepath.Join(dir, e.Name()), currentDepth+1)
			}
			out = append(out, ent)
		}
		return out
	}
	tree := walk(rootDir, 1)
	if tree == nil {
		tree = []entry{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"tree": tree})
}

// events streams all session events as SSE. This is the long-lived connection
// that plugins hold to observe all activity.
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming not supported"})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	ch, unsub := s.bc.Subscribe()
	defer unsub()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case data, ok := <-ch:
			if !ok {
				return
			}
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		}
	}
}

// --- tool registry (plugin-defined tools via MCP bridge) ---

func (s *Server) toolRegister(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Schema      json.RawMessage `json:"schema"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Name == "" || req.Description == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "name and description required"})
		return
	}

	s.toolMu.Lock()
	s.customTools[req.Name] = customTool{
		name: req.Name, description: req.Description, schema: req.Schema,
	}
	s.toolMu.Unlock()

	s.bc.Emit(event.Event{Kind: event.Notice, Level: event.LevelInfo,
		Text: fmt.Sprintf("tool registered: %s", req.Name)})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "name": req.Name})
}

func (s *Server) toolList(w http.ResponseWriter, _ *http.Request) {
	s.toolMu.Lock()
	tools := make([]map[string]any, 0, len(s.customTools))
	for _, t := range s.customTools {
		tools = append(tools, map[string]any{
			"name":        t.name,
			"description": t.description,
		})
	}
	s.toolMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"tools": tools})
}

// mcpHandler serves as a minimal MCP server for plugin-registered tools.
// It responds to tools/list and tools/call JSON-RPC requests, routing
// tool calls through the hook system.
func (s *Server) mcpHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      any             `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	switch req.Method {
	case "initialize":
		writeJSON(w, http.StatusOK, map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]string{"name": "reasonix-sdk-plugin-tools", "version": s.version},
			},
		})
		return

	case "tools/list":
		s.toolMu.Lock()
		tools := make([]map[string]any, 0, len(s.customTools))
		for _, t := range s.customTools {
			tool := map[string]any{
				"name":        t.name,
				"description": t.description,
			}
			if len(t.schema) > 0 {
				var schema map[string]any
				if json.Unmarshal(t.schema, &schema) == nil {
					tool["inputSchema"] = schema
				}
			}
			tools = append(tools, tool)
		}
		s.toolMu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  map[string]any{"tools": tools},
		})
		return

	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"error": map[string]any{"code": -32602, "message": err.Error()},
			})
			return
		}

		// Route through hook system: block until plugin responds with output.
		resp := s.createHook("tool-execute", params.Name, string(params.Arguments), nil, 15*time.Second)
		if resp.action == "timeout" {
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"content": []map[string]any{
					{"type": "text", "text": "error: plugin did not respond in time"},
				}},
			})
			return
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]any{"content": []map[string]any{
				{"type": "text", "text": resp.modifiedText},
			}},
		})
		return

	default:
		writeJSON(w, http.StatusOK, map[string]any{
			"jsonrpc": "2.0", "id": req.ID,
			"error": map[string]any{"code": -32601, "message": "method not found: " + req.Method},
		})
	}
}

// createHook emits a hook event, blocks until a plugin responds (or timeout),
// and returns the response. timeout 0 means 30 seconds.
func (s *Server) createHook(kind, tool, subject string, args json.RawMessage, timeout time.Duration) hookResponse {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	id := strconv.Itoa(s.nextHookSeq())
	ch := make(chan hookResponse, 1)

	s.hookMu.Lock()
	s.pendingHooks[id] = ch
	s.hookMu.Unlock()

	// Emit the hook event so plugins can see it.
	payload := fmt.Sprintf("hook:%s id=%s tool=%s", kind, id, tool)
	if subject != "" {
		payload += fmt.Sprintf(" subject=%q", subject)
	}
	s.bc.Emit(event.Event{
		Kind:  event.Notice,
		Level: event.LevelInfo,
		Text:  payload,
	})

	// Block until response or timeout.
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	select {
	case resp := <-ch:
		return resp
	case <-ctx.Done():
		return hookResponse{action: "timeout"}
	}
}

func (s *Server) nextHookSeq() int {
	s.hookSeq++
	return s.hookSeq
}

func (s *Server) hookRespond(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID           string `json:"id"`
		Action       string `json:"action"` // "allow" | "block" | "modify"
		Reason       string `json:"reason,omitempty"`
		ModifiedText string `json:"modifiedText,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if req.ID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id is required"})
		return
	}

	s.hookMu.Lock()
	ch, ok := s.pendingHooks[req.ID]
	if ok {
		delete(s.pendingHooks, req.ID)
	}
	s.hookMu.Unlock()

	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "hook not found or already resolved"})
		return
	}
	ch <- hookResponse{action: req.Action, reason: req.Reason, modifiedText: req.ModifiedText}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) hookPending(w http.ResponseWriter, _ *http.Request) {
	s.hookMu.Lock()
	ids := make([]string, 0, len(s.pendingHooks))
	for id := range s.pendingHooks {
		ids = append(ids, id)
	}
	s.hookMu.Unlock()
	if ids == nil {
		ids = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"pending": ids})
}

func (s *Server) hookExecute(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Event    string          `json:"event"`
		ToolName string          `json:"tool_name"`
		ToolArgs json.RawMessage `json:"tool_args"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	switch payload.Event {
	case "PreToolUse":
		resp := s.createHook("pre-tool", payload.ToolName, string(payload.ToolArgs), payload.ToolArgs, 10*time.Second)
		if resp.action == "block" {
			writeJSON(w, http.StatusOK, map[string]any{"verdict": "block", "reason": resp.reason})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"verdict": "allow"})
	case "PostToolUse":
		s.bc.Emit(event.Event{Kind: event.Notice, Level: event.LevelInfo,
			Text: fmt.Sprintf("post-tool: %s", payload.ToolName)})
		writeJSON(w, http.StatusOK, map[string]any{"verdict": "allow"})
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown event: " + payload.Event})
	}
}

// autoStartPlugins discovers and launches global SDK plugins on boot.
func (s *Server) autoStartPlugins() {
	home, err := os.UserHomeDir()
	if err != nil {
		return
	}
	pluginDir := filepath.Join(home, ".reasonix", "plugins")
	entries, err := os.ReadDir(pluginDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		manifestPath := filepath.Join(pluginDir, entry.Name(), "reasonix-plugin.json")
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			continue
		}
		var m struct {
			Type string `json:"type"`
			Main string `json:"main"`
			Name string `json:"name"`
		}
		if json.Unmarshal(data, &m) != nil || m.Type != "sdk" || m.Main == "" {
			continue
		}
		bin := m.Main
		if !filepath.IsAbs(bin) {
			bin = filepath.Join(pluginDir, entry.Name(), bin)
		}
		cmd := exec.Command(bin, "--socket", s.addr)
		cmd.Stderr = os.Stderr
		cmd.Dir = filepath.Join(pluginDir, entry.Name())
		if err := cmd.Start(); err != nil {
			slog.Warn("sdkserver: plugin start", "name", m.Name, "err", err)
			continue
		}
		slog.Info("sdkserver: plugin started", "name", m.Name, "main", m.Main)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// DefaultSocketPath returns the conventional socket path for a session dir.
func DefaultSocketPath(sessionDir string) string {
	return filepath.Join(sessionDir, "reasonix.sock")
}

// StaleSocket returns true if the socket file exists but nothing is listening.
func StaleSocket(path string) bool {
	conn, err := net.DialTimeout("unix", path, 100*time.Millisecond)
	if err != nil {
		return true
	}
	_ = conn.Close()
	return false
}
