// Package reasonixsdk provides a Go client for the Reasonix SDK server.
// Connect to a Reasonix instance running with --sdk and drive it programmatically.
//
// Usage:
//
//	client, err := reasonixsdk.Dial(ctx, "/path/to/reasonix.sock")
//	if err != nil { ... }
//	defer client.Close()
//
//	events, err := client.Session.Prompt(ctx, "Write a hello world in Go")
package reasonixsdk

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"reasonix/sdk/go/types"
)

// Client is a connection to a Reasonix SDK server.
type Client struct {
	http    *http.Client
	baseURL string

	Session *SessionAPI
	Files   *FilesAPI
	Events  *EventsAPI
	Health  *HealthAPI
	Config  *ConfigAPI
	Memory  *MemoryAPI
	Hook    *HookAPI
	Tool    *ToolAPI

	onClose func() error
}

// Dial connects to a Reasonix SDK server over a Unix socket at the given path.
func Dial(ctx context.Context, socketPath string) (*Client, error) {
	return DialWithOptions(ctx, socketPath, DialOptions{})
}

// DialOptions configure the client connection.
type DialOptions struct {
	// Timeout for individual HTTP requests. Zero means 30 seconds.
	Timeout time.Duration
}

// DialWithOptions connects to a Reasonix SDK server with custom options.
func DialWithOptions(ctx context.Context, socketPath string, opts DialOptions) (*Client, error) {
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}

	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return net.DialTimeout("unix", socketPath, timeout)
		},
	}
	hc := &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}

	baseURL := "http://unix"

	c := &Client{
		http:    hc,
		baseURL: baseURL,
	}
	c.Session = &SessionAPI{client: c}
	c.Files = &FilesAPI{client: c}
	c.Events = &EventsAPI{client: c}
	c.Health = &HealthAPI{client: c}
	c.Config = &ConfigAPI{client: c}
	c.Memory = &MemoryAPI{client: c}
	c.Hook = &HookAPI{client: c}
	c.Tool = &ToolAPI{client: c}

	// Verify connectivity.
	if _, err := c.Health.Check(ctx); err != nil {
		return nil, fmt.Errorf("reasonixsdk: health check failed: %w", err)
	}
	return c, nil
}

// Close releases resources associated with the client.
func (c *Client) Close() error {
	c.http.CloseIdleConnections()
	if c.onClose != nil {
		return c.onClose()
	}
	return nil
}

// Notify posts a notification to the Reasonix event stream, visible in the UI.
// level is "info" or "warn".
func (c *Client) Notify(ctx context.Context, level, message string) error {
	return c.postJSON(ctx, "/session/notify", map[string]string{
		"level":   level,
		"message": message,
	}, nil)
}

func (c *Client) do(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.http.Do(req)
}

func (c *Client) getJSON(ctx context.Context, path string, v any) error {
	resp, err := c.do(ctx, "GET", path, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeError(resp)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

func (c *Client) postJSON(ctx context.Context, path string, reqBody, v any) error {
	var body io.Reader
	if reqBody != nil {
		data, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		body = strings.NewReader(string(data))
	}
	resp, err := c.do(ctx, "POST", path, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeError(resp)
	}
	if v != nil {
		return json.NewDecoder(resp.Body).Decode(v)
	}
	return nil
}

func decodeError(resp *http.Response) error {
	var e struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&e); err == nil && e.Error != "" {
		return fmt.Errorf("reasonixsdk: %s (status %d)", e.Error, resp.StatusCode)
	}
	return fmt.Errorf("reasonixsdk: HTTP %d", resp.StatusCode)
}

// --- Session API ---

// SessionAPI manages the Reasonix session lifecycle.
type SessionAPI struct {
	client *Client
}

// Prompt sends text to the agent and returns a channel of events. The channel
// closes when the turn completes. Events include reasoning, text, tool calls,
// and usage telemetry.
func (s *SessionAPI) Prompt(ctx context.Context, text string) (<-chan types.Event, error) {
	reqData, _ := json.Marshal(map[string]string{"text": text})
	body := strings.NewReader(string(reqData))
	req, err := http.NewRequestWithContext(ctx, "POST", s.client.baseURL+"/session/prompt", body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")

	resp, err := s.client.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, decodeError(resp)
	}

	ch := make(chan types.Event, 64)
	go func() {
		defer resp.Body.Close()
		defer close(ch)
		_ = readSSE(ctx, resp.Body, ch)
	}()
	return ch, nil
}

// Cancel aborts the currently running turn.
func (s *SessionAPI) Cancel(ctx context.Context) error {
	return s.client.postJSON(ctx, "/session/cancel", nil, nil)
}

// PromptText sends a prompt and returns the full response text. This is a
// convenience wrapper around Prompt + CollectText.
func (s *SessionAPI) PromptText(ctx context.Context, text string) (string, error) {
	events, err := s.Prompt(ctx, text)
	if err != nil {
		return "", err
	}
	result := types.CollectText(events)
	return result, nil
}

// PromptJSON sends a prompt with a JSON schema and returns structured output.
// The raw response text is returned; callers unmarshal it with their own type.
func (s *SessionAPI) PromptJSON(ctx context.Context, text string) (string, error) {
	// Inject a system instruction for JSON output.
	augmented := text + "\n\nRespond with valid JSON only. No markdown fences, no commentary."
	return s.PromptText(ctx, augmented)
}

// PromptWithHook sends a prompt with pre-prompt hook interception. The server
// emits a hook event and blocks until the plugin responds before running the
// prompt. This enables plugins to modify or block prompts.
func (s *SessionAPI) PromptWithHook(ctx context.Context, text string) (<-chan types.Event, error) {
	reqData, _ := json.Marshal(map[string]any{"text": text, "hook": true})
	body := strings.NewReader(string(reqData))
	req, err := http.NewRequestWithContext(ctx, "POST", s.client.baseURL+"/session/prompt", body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")

	resp, err := s.client.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, decodeError(resp)
	}

	ch := make(chan types.Event, 64)
	go func() {
		defer resp.Body.Close()
		defer close(ch)
		_ = readSSE(ctx, resp.Body, ch)
	}()
	return ch, nil
}

// Status returns the current session's run state.
func (s *SessionAPI) Status(ctx context.Context) (*types.SessionStatus, error) {
	var result types.SessionStatus
	if err := s.client.getJSON(ctx, "/session/status", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// History returns the conversation history.
func (s *SessionAPI) History(ctx context.Context) (*types.SessionHistoryResult, error) {
	var result types.SessionHistoryResult
	if err := s.client.getJSON(ctx, "/session/history", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// List returns available sessions.
func (s *SessionAPI) List(ctx context.Context) (*types.SessionListResult, error) {
	var result types.SessionListResult
	if err := s.client.getJSON(ctx, "/session/list", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// SetTitle sets the current session's title.
func (s *SessionAPI) SetTitle(ctx context.Context, title string) error {
	return s.client.postJSON(ctx, "/session/title", map[string]string{"title": title}, nil)
}

// Approve resolves a pending tool-approval request. id comes from the
// ApprovalRequest event. session=true grants the tool for the rest of the
// session; persist=true writes an "always allow" rule to config.
func (s *SessionAPI) Approve(ctx context.Context, id string, allow, session, persist bool) error {
	return s.client.postJSON(ctx, "/session/approve", map[string]any{
		"id": id, "allow": allow, "session": session, "persist": persist,
	}, nil)
}

// Answer responds to an AskRequest from the agent. id comes from the AskRequest
// event; answers is the user's selection.
func (s *SessionAPI) Answer(ctx context.Context, id string, answers []types.AskAnswer) error {
	return s.client.postJSON(ctx, "/session/answer", map[string]any{
		"id": id, "answers": answers,
	}, nil)
}

// Shell runs a shell command through the agent's sandbox.
func (s *SessionAPI) Shell(ctx context.Context, command string) error {
	return s.client.postJSON(ctx, "/session/shell", map[string]string{"command": command}, nil)
}

// SetEnv injects environment variables into all subsequent shell commands.
// Set a value to "" to remove it.
func (s *SessionAPI) SetEnv(ctx context.Context, env map[string]string) error {
	return s.client.postJSON(ctx, "/session/env", map[string]any{"env": env}, nil)
}

// GetEnv returns the current shell environment overrides.
func (s *SessionAPI) GetEnv(ctx context.Context) (map[string]string, error) {
	var result struct {
		Env map[string]string `json:"env"`
	}
	if err := s.client.getJSON(ctx, "/session/env", &result); err != nil {
		return nil, err
	}
	return result.Env, nil
}

// SetSystem augments the system prompt for all subsequent turns. Set to "" to clear.
func (s *SessionAPI) SetSystem(ctx context.Context, text string) error {
	return s.client.postJSON(ctx, "/session/system", map[string]string{"text": text}, nil)
}

// GetSystem returns the current system prompt augmentation.
func (s *SessionAPI) GetSystem(ctx context.Context) (string, error) {
	var result struct {
		Text string `json:"text"`
	}
	if err := s.client.getJSON(ctx, "/session/system", &result); err != nil {
		return "", err
	}
	return result.Text, nil
}

// SetHeaders injects HTTP headers for LLM provider requests.
// Set a value to "" to remove it.
func (s *SessionAPI) SetHeaders(ctx context.Context, headers map[string]string) error {
	return s.client.postJSON(ctx, "/session/headers", map[string]any{"headers": headers}, nil)
}

// GetHeaders returns the current LLM request headers.
func (s *SessionAPI) GetHeaders(ctx context.Context) (map[string]string, error) {
	var result struct {
		Headers map[string]string `json:"headers"`
	}
	if err := s.client.getJSON(ctx, "/session/headers", &result); err != nil {
		return nil, err
	}
	return result.Headers, nil
}

// SetAutoApprove toggles auto-approval of all tool calls. When enabled, tools
// run without prompting — useful for headless/CI operation.
func (s *SessionAPI) SetAutoApprove(ctx context.Context, enabled bool) error {
	return s.client.postJSON(ctx, "/session/auto-approve", map[string]bool{"enabled": enabled}, nil)
}

// SetPlanMode toggles plan-only mode. In plan mode, the agent reads and plans
// but does not execute writes.
func (s *SessionAPI) SetPlanMode(ctx context.Context, enabled bool) error {
	return s.client.postJSON(ctx, "/session/plan-mode", map[string]bool{"enabled": enabled}, nil)
}

// SetParams sends chat parameter hints (model, effort, temperature) for the
// next turn. These are advisory — the server may not support runtime switching.
func (s *SessionAPI) SetParams(ctx context.Context, model, effort string, temperature float64) error {
	body := map[string]any{}
	if model != "" {
		body["model"] = model
	}
	if effort != "" {
		body["effort"] = effort
	}
	if temperature > 0 {
		body["temperature"] = temperature
	}
	if len(body) == 0 {
		return nil
	}
	return s.client.postJSON(ctx, "/session/params", body, nil)
}

// NewSession creates a fresh session, clearing the current conversation.
func (s *SessionAPI) NewSession(ctx context.Context) error {
	return s.client.postJSON(ctx, "/session/new", nil, nil)
}

// DeleteSession deletes a session by its file path (from Session.List).
func (s *SessionAPI) DeleteSession(ctx context.Context, path string) error {
	return s.client.postJSON(ctx, "/session/delete", map[string]string{"path": path}, nil)
}

// Compact triggers context compaction with optional instructions. When hook is
// true, a pre-compact hook is emitted and the server blocks until a plugin
// responds.
func (s *SessionAPI) Compact(ctx context.Context, instructions string, hook bool) error {
	body := map[string]any{"instructions": instructions}
	if hook {
		body["hook"] = true
	}
	return s.client.postJSON(ctx, "/session/compact", body, nil)
}

// --- Files API ---

// FilesAPI provides read-only file access scoped to the workspace root.
type FilesAPI struct {
	client *Client
}

// Read reads the contents of a file at the given path (relative to workspace root).
func (f *FilesAPI) Read(ctx context.Context, path string) (*types.FileReadResult, error) {
	var result types.FileReadResult
	if err := f.client.getJSON(ctx, "/files/read?path="+path, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// Search returns files matching the given glob pattern (relative to workspace root).
func (f *FilesAPI) Search(ctx context.Context, pattern string) (*types.FileSearchResult, error) {
	var result types.FileSearchResult
	if err := f.client.getJSON(ctx, "/files/search?pattern="+pattern, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// SearchText finds files containing the given text pattern. dir restricts the
// search scope (empty = workspace root). Max 50 results.
func (f *FilesAPI) SearchText(ctx context.Context, pattern, dir string) (*types.TextSearchResult, error) {
	query := "/files/search-text?pattern=" + pattern
	if dir != "" {
		query += "&dir=" + dir
	}
	var result types.TextSearchResult
	if err := f.client.getJSON(ctx, query, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// Tree returns a directory tree rooted at dir (empty = workspace root) with
// the given max depth (1-10, default 3).
func (f *FilesAPI) Tree(ctx context.Context, dir string, depth int) (*types.FileTreeResult, error) {
	query := "/files/tree"
	if dir != "" {
		query += "?dir=" + dir
	}
	if depth > 0 {
		if dir != "" {
			query += "&depth="
		} else {
			query += "?depth="
		}
		query += fmt.Sprintf("%d", depth)
	}
	var result types.FileTreeResult
	if err := f.client.getJSON(ctx, query, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// --- Events API ---

// EventsAPI provides a long-lived SSE connection to observe all session activity.
type EventsAPI struct {
	client *Client
}

// Subscribe opens an SSE connection and returns a channel of events. The channel
// closes when the context is cancelled or the connection drops.
func (e *EventsAPI) Subscribe(ctx context.Context) (<-chan types.Event, error) {
	return e.SubscribeWithRetry(ctx, 0)
}

// SubscribeWithRetry opens an SSE connection with automatic reconnection on
// disconnect. maxRetries=0 means keep retrying until ctx is cancelled.
// Backoff starts at 100ms and doubles each attempt, capped at 5s.
func (e *EventsAPI) SubscribeWithRetry(ctx context.Context, maxRetries int) (<-chan types.Event, error) {
	ch := make(chan types.Event, 64)
	go func() {
		defer close(ch)
		var attempt int
		backoff := 100 * time.Millisecond
		const maxBackoff = 5 * time.Second

		for {
			if err := e.streamEvents(ctx, ch); err != nil {
				if ctx.Err() != nil {
					return
				}
				attempt++
				if maxRetries > 0 && attempt >= maxRetries {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			} else {
				return // clean disconnect
			}
		}
	}()
	return ch, nil
}

func (e *EventsAPI) streamEvents(ctx context.Context, ch chan<- types.Event) error {
	req, err := http.NewRequestWithContext(ctx, "GET", e.client.baseURL+"/events", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")

	resp, err := e.client.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeError(resp)
	}

	return readSSE(ctx, resp.Body, ch)
}

// readSSE is shared by streamEvents and Prompt for parsing SSE responses.
func readSSE(ctx context.Context, r io.Reader, ch chan<- types.Event) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var evt types.Event
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &evt); err != nil {
			continue
		}
		if evt.Kind == "" {
			continue
		}
		select {
		case ch <- evt:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return scanner.Err()
}

// --- Health API ---

// HealthAPI checks server connectivity.
type HealthAPI struct {
	client *Client
}

// Check verifies the server is responding.
func (h *HealthAPI) Check(ctx context.Context) (*types.HealthResult, error) {
	var result types.HealthResult
	if err := h.client.getJSON(ctx, "/health", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// --- Config API ---

// ConfigAPI provides read-only access to session configuration.
type ConfigAPI struct {
	client *Client
}

// Get returns the current session config.
func (c *ConfigAPI) Get(ctx context.Context) (*types.ConfigResult, error) {
	var result types.ConfigResult
	if err := c.client.getJSON(ctx, "/config", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// Providers returns available skills, MCP servers, and current model.
func (c *ConfigAPI) Providers(ctx context.Context) (*types.ProviderInfo, error) {
	var result types.ProviderInfo
	if err := c.client.getJSON(ctx, "/providers", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// --- Memory API ---

// MemoryAPI manages persistent project memories.
type MemoryAPI struct {
	client *Client
}

// Add saves a quick memory note scoped to the project.
func (m *MemoryAPI) Add(ctx context.Context, note string) (string, error) {
	var result struct {
		OK   bool   `json:"ok"`
		Path string `json:"path"`
	}
	if err := m.client.postJSON(ctx, "/memory/add", map[string]string{"note": note}, &result); err != nil {
		return "", err
	}
	return result.Path, nil
}

// Forget removes a memory by name.
func (m *MemoryAPI) Forget(ctx context.Context, name string) error {
	return m.client.postJSON(ctx, "/memory/forget", map[string]string{"name": name}, nil)
}

// --- Hook API ---

// HookAPI lets plugins intercept and respond to hook events. When a hook fires,
// the server blocks until the plugin responds via Respond().
type HookAPI struct {
	client *Client
}

// HookResponse is the plugin's answer to a pending hook.
type HookResponse struct {
	Action       string `json:"action"` // "allow" | "block" | "modify"
	Reason       string `json:"reason,omitempty"`
	ModifiedText string `json:"modifiedText,omitempty"` // set when action="modify"
}

// Respond answers a pending hook by its ID (from the hook event's text field).
func (h *HookAPI) Respond(ctx context.Context, id, action, reason string) error {
	return h.client.postJSON(ctx, "/hook/respond", HookResponse{
		Action: action,
		Reason: reason,
	}, nil)
}

// Modify responds to a hook with modified text. The server will use the
// modified text in place of the original. Used for chat-message hooks.
func (h *HookAPI) Modify(ctx context.Context, id, modifiedText, reason string) error {
	return h.client.postJSON(ctx, "/hook/respond", HookResponse{
		Action:       "modify",
		Reason:       reason,
		ModifiedText: modifiedText,
	}, nil)
}

// Pending returns the list of pending hook IDs.
func (h *HookAPI) Pending(ctx context.Context) ([]string, error) {
	var result struct {
		Pending []string `json:"pending"`
	}
	if err := h.client.getJSON(ctx, "/hook/pending", &result); err != nil {
		return nil, err
	}
	return result.Pending, nil
}

// --- Tool API ---

// ToolAPI lets plugins register custom tools that the agent can call.
// Registered tools are exposed to the agent via an in-process MCP bridge.
type ToolAPI struct {
	client *Client
}

// Register adds a custom tool definition. The agent will be able to call
// this tool. When called, the server emits a hook:tool-execute event.
// The plugin must respond via Hook.Respond with the tool output.
func (t *ToolAPI) Register(ctx context.Context, name, description string, schema json.RawMessage) error {
	return t.client.postJSON(ctx, "/tool/register", map[string]any{
		"name":        name,
		"description": description,
		"schema":      schema,
	}, nil)
}

// List returns all registered custom tools.
func (t *ToolAPI) List(ctx context.Context) ([]map[string]any, error) {
	var result struct {
		Tools []map[string]any `json:"tools"`
	}
	if err := t.client.getJSON(ctx, "/tool/list", &result); err != nil {
		return nil, err
	}
	return result.Tools, nil
}

// Modify updates a registered tool's description and/or schema.
func (t *ToolAPI) Modify(ctx context.Context, name, description string, schema json.RawMessage) error {
	return t.client.postJSON(ctx, "/tool/modify", map[string]any{
		"name":        name,
		"description": description,
		"schema":      schema,
	}, nil)
}
