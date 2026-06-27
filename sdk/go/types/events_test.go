package types

import (
	"sync"
	"testing"
	"time"
)

func TestEventIsDone(t *testing.T) {
	e := Event{Kind: "TurnDone"}
	if !e.IsDone() {
		t.Error("TurnDone event should report IsDone")
	}
	if e.IsText() {
		t.Error("TurnDone should not be Text")
	}
}

func TestEventIsError(t *testing.T) {
	e := Event{Kind: "TurnDone", Err: "something broke"}
	if !e.IsError() {
		t.Error("TurnDone with Err should be IsError")
	}
	e2 := Event{Kind: "TurnDone"}
	if e2.IsError() {
		t.Error("TurnDone without Err should not be IsError")
	}
}

func TestEventIsText(t *testing.T) {
	e := Event{Kind: "Text", Text: "hello"}
	if !e.IsText() {
		t.Error("Text event should report IsText")
	}
	if e.TextDelta() != "hello" {
		t.Errorf("TextDelta = %q, want %q", e.TextDelta(), "hello")
	}
}

func TestEventIsToolDispatch(t *testing.T) {
	e := Event{Kind: "ToolDispatch", Tool: &Tool{Name: "bash"}}
	if !e.IsToolDispatch() {
		t.Error("ToolDispatch event should report IsToolDispatch")
	}
	if e.ToolName() != "bash" {
		t.Errorf("ToolName = %q, want bash", e.ToolName())
	}
}

func TestEventIsToolResult(t *testing.T) {
	e := Event{Kind: "ToolResult", Tool: &Tool{Name: "bash", Output: "ok"}}
	if !e.IsToolResult() {
		t.Error("ToolResult event should report IsToolResult")
	}
	if e.ToolOutput() != "ok" {
		t.Errorf("ToolOutput = %q, want ok", e.ToolOutput())
	}
	if e.ToolError() != "" {
		t.Errorf("ToolError = %q, want empty", e.ToolError())
	}
}

func TestEventToolError(t *testing.T) {
	e := Event{Kind: "ToolResult", Tool: &Tool{Name: "bash", Err: "denied"}}
	if e.ToolOutput() != "" {
		t.Errorf("ToolOutput = %q, want empty", e.ToolOutput())
	}
	if e.ToolError() != "denied" {
		t.Errorf("ToolError = %q, want denied", e.ToolError())
	}
}

func TestEventIsApproval(t *testing.T) {
	e := Event{Kind: "ApprovalRequest", Approval: &Approval{ID: "id-1", Tool: "write"}}
	if !e.IsApproval() {
		t.Error("ApprovalRequest event should report IsApproval")
	}
}

func TestEventIsUsage(t *testing.T) {
	e := Event{Kind: "Usage", Usage: &Usage{PromptTokens: 100}}
	if !e.IsUsage() {
		t.Error("Usage event should report IsUsage")
	}
}

func TestEventIsNoticeWarning(t *testing.T) {
	e := Event{Kind: "Notice", Level: "warn", Text: "careful"}
	if !e.IsNotice() {
		t.Error("Notice event should report IsNotice")
	}
	if !e.IsWarning() {
		t.Error("warn-level notice should be IsWarning")
	}
	e2 := Event{Kind: "Notice", Level: "info", Text: "ok"}
	if e2.IsWarning() {
		t.Error("info-level notice should not be IsWarning")
	}
}

func TestEventIsTurnStarted(t *testing.T) {
	e := Event{Kind: "TurnStarted"}
	if !e.IsTurnStarted() {
		t.Error("TurnStarted event should report IsTurnStarted")
	}
}

func TestEventNilTool(t *testing.T) {
	e := Event{Kind: "Text", Text: "hello"}
	if e.ToolName() != "" {
		t.Error("ToolName on non-tool event should be empty")
	}
	if e.ToolOutput() != "" {
		t.Error("ToolOutput on non-tool event should be empty")
	}
	if e.ToolError() != "" {
		t.Error("ToolError on non-tool event should be empty")
	}
}

func TestWaitForDoneSuccess(t *testing.T) {
	ch := make(chan Event, 3)
	ch <- Event{Kind: "Text", Text: "hi"}
	ch <- Event{Kind: "Usage"}
	ch <- Event{Kind: "TurnDone"}
	close(ch)

	err := WaitForDone(ch)
	if err != nil {
		t.Errorf("WaitForDone should succeed, got %v", err)
	}
}

func TestWaitForDoneError(t *testing.T) {
	ch := make(chan Event, 2)
	ch <- Event{Kind: "Text", Text: "hi"}
	ch <- Event{Kind: "TurnDone", Err: "failed"}
	close(ch)

	err := WaitForDone(ch)
	if err == nil {
		t.Error("WaitForDone should return error on failed turn")
	}
	if te, ok := err.(*TurnError); !ok {
		t.Errorf("error should be *TurnError, got %T", err)
	} else if te.Message != "failed" {
		t.Errorf("TurnError.Message = %q, want failed", te.Message)
	}
}

func TestFilterText(t *testing.T) {
	ch := make(chan Event, 5)
	ch <- Event{Kind: "TurnStarted"}
	ch <- Event{Kind: "Text", Text: "hello"}
	ch <- Event{Kind: "Text", Text: " world"}
	ch <- Event{Kind: "Usage"}
	ch <- Event{Kind: "TurnDone"}
	close(ch)

	out := FilterText(ch)
	var got string
	for s := range out {
		got += s
	}
	if got != "hello world" {
		t.Errorf("FilterText = %q, want %q", got, "hello world")
	}
}

func TestCollectText(t *testing.T) {
	ch := make(chan Event, 4)
	ch <- Event{Kind: "Text", Text: "A"}
	ch <- Event{Kind: "Reasoning", Text: "thinking..."}
	ch <- Event{Kind: "Text", Text: "B"}
	ch <- Event{Kind: "TurnDone"}
	close(ch)

	got := CollectText(ch)
	if got != "AB" {
		t.Errorf("CollectText = %q, want AB", got)
	}
}

func TestApproveAll(t *testing.T) {
	ch := make(chan Event, 3)
	ch <- Event{Kind: "TurnStarted"}
	ch <- Event{Kind: "ApprovalRequest", Approval: &Approval{ID: "a1", Tool: "bash"}}
	ch <- Event{Kind: "TurnDone"}
	close(ch)

	var mu sync.Mutex
	var approved []string
	approve := func(id string) {
		mu.Lock()
		approved = append(approved, id)
		mu.Unlock()
	}

	out := ApproveAll(ch, approve)
	var kinds []string
	for e := range out {
		kinds = append(kinds, e.Kind)
	}

	// Give the async approval goroutine time to fire.
	time.Sleep(10 * time.Millisecond)

	mu.Lock()
	got := append([]string{}, approved...)
	mu.Unlock()
	if len(got) != 1 || got[0] != "a1" {
		t.Errorf("approve calls = %v, want [a1]", got)
	}
	if len(kinds) != 3 {
		t.Errorf("output events = %d, want 3", len(kinds))
	}
}

func TestFirstApproval(t *testing.T) {
	ch := make(chan Event, 3)
	ch <- Event{Kind: "Text", Text: "hi"}
	ch <- Event{Kind: "ApprovalRequest", Approval: &Approval{ID: "a1", Tool: "write"}}
	ch <- Event{Kind: "TurnDone"}
	close(ch)

	a := FirstApproval(ch)
	if a == nil {
		t.Fatal("FirstApproval should find the approval")
	}
	if a.ID != "a1" {
		t.Errorf("approval ID = %q, want a1", a.ID)
	}
}

func TestFirstApprovalNone(t *testing.T) {
	ch := make(chan Event, 2)
	ch <- Event{Kind: "Text"}
	ch <- Event{Kind: "TurnDone"}
	close(ch)

	a := FirstApproval(ch)
	if a != nil {
		t.Error("FirstApproval should return nil when no approval present")
	}
}

func TestTurnError(t *testing.T) {
	te := &TurnError{Message: "tool failed"}
	if te.Error() != "turn failed: tool failed" {
		t.Errorf("TurnError.Error() = %q, want %q", te.Error(), "turn failed: tool failed")
	}
}
