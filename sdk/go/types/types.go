// Package types defines the shared data structures used by the Reasonix SDK.
package types

// Event is a single event from the Reasonix event stream, as delivered over SSE.
// It matches the wire format produced by eventwire.ToWire.
type Event struct {
	Kind            string           `json:"kind"`
	Text            string           `json:"text,omitempty"`
	Reasoning       string           `json:"reasoning,omitempty"`
	MemoryCitations []MemoryCitation `json:"memoryCitations,omitempty"`
	MemoryCompiler  *MemoryCompiler  `json:"memoryCompiler,omitempty"`
	Level           string           `json:"level,omitempty"`
	Tool            *Tool            `json:"tool,omitempty"`
	Usage           *Usage           `json:"usage,omitempty"`
	Approval        *Approval        `json:"approval,omitempty"`
	Ask             *Ask             `json:"ask,omitempty"`
	Compaction      *Compaction      `json:"compaction,omitempty"`
	Guardian        *Guardian        `json:"guardian,omitempty"`
	Err             string           `json:"err,omitempty"`
	RetryAttempt    int              `json:"retryAttempt,omitempty"`
	RetryMax        int              `json:"retryMax,omitempty"`
}

// MemoryCitation is a reference to a memory source.
type MemoryCitation struct {
	Source string `json:"source"`
	Text   string `json:"text,omitempty"`
}

// MemoryCompiler carries content-free memory usage counters.
type MemoryCompiler struct {
	Injected         bool `json:"injected"`
	UsefulIR         bool `json:"usefulIR"`
	CompiledTokens   int  `json:"compiledTokens"`
	IROverheadTokens int  `json:"irOverheadTokens"`
	MemoryReferences int  `json:"memoryReferences"`
}

// Tool describes a tool call dispatch or result.
type Tool struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	Args       string   `json:"args,omitempty"`
	Output     string   `json:"output,omitempty"`
	Err        string   `json:"err,omitempty"`
	ReadOnly   bool     `json:"readOnly"`
	Truncated  bool     `json:"truncated"`
	DurationMs int64    `json:"durationMs,omitempty"`
	Partial    bool     `json:"partial"`
	ParentID   string   `json:"parentID,omitempty"`
	Profile    *Profile `json:"profile,omitempty"`
	Diff       string   `json:"diff,omitempty"`
	Added      int      `json:"added"`
	Removed    int      `json:"removed"`
}

// Profile carries the subagent model/effort.
type Profile struct {
	Model  string `json:"model"`
	Effort string `json:"effort"`
}

// Usage carries per-turn token telemetry.
type Usage struct {
	PromptTokens     int     `json:"promptTokens"`
	CompletionTokens int     `json:"completionTokens"`
	TotalTokens      int     `json:"totalTokens"`
	CacheHitTokens   int     `json:"cacheHitTokens,omitempty"`
	CacheMissTokens  int     `json:"cacheMissTokens,omitempty"`
	ReasoningTokens  int     `json:"reasoningTokens,omitempty"`
	Cost             float64 `json:"cost,omitempty"`
}

// Approval identifies a pending tool-call approval.
type Approval struct {
	ID      string `json:"id"`
	Tool    string `json:"tool"`
	Subject string `json:"subject"`
	Reason  string `json:"reason,omitempty"`
}

// AskOption is one choice in an AskRequest.
type AskOption struct {
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

// AskQuestion is one question in an AskRequest.
type AskQuestion struct {
	ID      string      `json:"id"`
	Header  string      `json:"header"`
	Prompt  string      `json:"prompt"`
	Options []AskOption `json:"options"`
	Multi   bool        `json:"multi"`
}

// Ask carries a batch of questions.
type Ask struct {
	ID        string        `json:"id"`
	Questions []AskQuestion `json:"questions"`
}

// Compaction describes a context-compaction pass.
type Compaction struct {
	Trigger  string `json:"trigger"`
	Messages int    `json:"messages"`
	Summary  string `json:"summary,omitempty"`
	Archive  string `json:"archive,omitempty"`
}

// Guardian carries a guardian safety assessment.
type Guardian struct {
	Outcome   string `json:"outcome"`
	RiskLevel string `json:"riskLevel"`
	Rationale string `json:"rationale,omitempty"`
}

// SessionStatus is the response from GET /session/status.
type SessionStatus struct {
	Running       bool `json:"running"`
	PendingPrompt bool `json:"pendingPrompt"`
	Turn          int  `json:"turn"`
}

// FileReadResult is the response from GET /files/read.
type FileReadResult struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// FileSearchResult is the response from GET /files/search.
type FileSearchResult struct {
	Matches []string `json:"matches"`
}

// HealthResult is the response from GET /health.
type HealthResult struct {
	OK      bool   `json:"ok"`
	Version string `json:"version"`
}

// SessionInfo describes one session file from GET /session/list.
type SessionInfo struct {
	Name    string `json:"name"`
	ModTime string `json:"modTime"`
	Size    int64  `json:"size"`
}

// SessionListResult is the response from GET /session/list.
type SessionListResult struct {
	Sessions []SessionInfo `json:"sessions"`
}

// HistoryMessage mirrors provider.Message on the wire.
type HistoryMessage struct {
	Role    string `json:"role"`
	Content string `json:"content,omitempty"`
	Name    string `json:"name,omitempty"`
}

// SessionHistoryResult is the response from GET /session/history.
type SessionHistoryResult struct {
	Messages []HistoryMessage `json:"messages"`
}

// ConfigResult is the response from GET /config.
type ConfigResult struct {
	WorkspaceRoot string `json:"workspaceRoot"`
	SessionDir    string `json:"sessionDir"`
	Model         string `json:"model"`
	ServerURL     string `json:"serverUrl"`
	Version       string `json:"version"`
}

// AskAnswer is the user's answer to one AskQuestion.
type AskAnswer struct {
	QuestionID string   `json:"questionId"`
	Options    []string `json:"options"`
}

// TextMatch is one result from /files/search-text.
type TextMatch struct {
	File string `json:"file"`
	Line int    `json:"line"`
	Text string `json:"text"`
}

// TextSearchResult is the response from GET /files/search-text.
type TextSearchResult struct {
	Matches []TextMatch `json:"matches"`
}

// TreeEntry is one entry in the file tree.
type TreeEntry struct {
	Name     string      `json:"name"`
	Path     string      `json:"path"`
	IsDir    bool        `json:"isDir"`
	Size     int64       `json:"size,omitempty"`
	Children []TreeEntry `json:"children,omitempty"`
}

// FileTreeResult is the response from GET /files/tree.
type FileTreeResult struct {
	Tree []TreeEntry `json:"tree"`
}

// ProviderInfo is the response from GET /providers.
type ProviderInfo struct {
	Skills []SkillInfo `json:"skills"`
	MCP    []MCPInfo   `json:"mcp"`
	Model  string      `json:"model"`
}

// SkillInfo describes a loaded skill.
type SkillInfo struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

// MCPInfo describes a configured MCP server.
type MCPInfo struct {
	Name      string `json:"name"`
	Connected bool   `json:"connected"`
}
