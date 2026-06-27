package types

// Event helpers — convenience methods for inspecting events without
// matching on Kind strings.

// IsDone reports whether this event signals the end of a turn.
func (e Event) IsDone() bool { return e.Kind == "TurnDone" }

// IsError reports whether a turn ended with an error.
func (e Event) IsError() bool { return e.IsDone() && e.Err != "" }

// IsText reports whether this event carries a text delta from the model.
func (e Event) IsText() bool { return e.Kind == "Text" }

// IsReasoning reports whether this event carries a reasoning delta.
func (e Event) IsReasoning() bool { return e.Kind == "Reasoning" }

// IsToolDispatch reports whether a tool call is about to run.
func (e Event) IsToolDispatch() bool { return e.Kind == "ToolDispatch" }

// IsToolResult reports whether a tool call has finished.
func (e Event) IsToolResult() bool { return e.Kind == "ToolResult" }

// IsApproval reports whether the agent is requesting tool approval.
func (e Event) IsApproval() bool { return e.Kind == "ApprovalRequest" }

// IsUsage reports whether this event carries token usage info.
func (e Event) IsUsage() bool { return e.Kind == "Usage" }

// IsNotice reports whether this is an out-of-band notice.
func (e Event) IsNotice() bool { return e.Kind == "Notice" }

// IsWarning reports whether this is a warning-level notice.
func (e Event) IsWarning() bool { return e.IsNotice() && e.Level == "warn" }

// IsTurnStarted reports the start of a new turn.
func (e Event) IsTurnStarted() bool { return e.Kind == "TurnStarted" }

// TextDelta returns the text content for Text events, empty otherwise.
func (e Event) TextDelta() string {
	if e.IsText() {
		return e.Text
	}
	return ""
}

// ToolName returns the tool name for tool events.
func (e Event) ToolName() string {
	if e.Tool != nil {
		return e.Tool.Name
	}
	return ""
}

// ToolOutput returns the tool output for ToolResult events.
func (e Event) ToolOutput() string {
	if e.Tool != nil {
		return e.Tool.Output
	}
	return ""
}

// ToolError returns the tool error for ToolResult events.
func (e Event) ToolError() string {
	if e.Tool != nil {
		return e.Tool.Err
	}
	return ""
}

// FilterText returns a channel that emits only text deltas from the input
// event stream. Useful for plugins that only care about model output.
func FilterText(in <-chan Event) <-chan string {
	out := make(chan string, 32)
	go func() {
		defer close(out)
		for evt := range in {
			if evt.IsText() {
				select {
				case out <- evt.Text:
				default:
				}
			}
		}
	}()
	return out
}

// CollectText returns the full text from a channel of events, blocking until
// the channel closes. Useful after a Prompt call when you want the response.
func CollectText(events <-chan Event) string {
	var b []byte
	for evt := range events {
		if evt.IsText() {
			b = append(b, evt.Text...)
		}
	}
	return string(b)
}

// WaitForDone drains events until TurnDone and returns any error.
func WaitForDone(events <-chan Event) error {
	for evt := range events {
		if evt.IsError() {
			return &TurnError{Message: evt.Err}
		}
	}
	return nil
}

// TurnError is a typed error for failed turns.
type TurnError struct {
	Message string
}

func (e *TurnError) Error() string { return "turn failed: " + e.Message }

// ApproveAll returns a channel that auto-approves every ApprovalRequest event.
// It reads from the input channel and calls approve for each approval it sees,
// passing through other events unchanged. This is useful for headless operation.
// The returned channel closes when the input channel closes.
func ApproveAll(in <-chan Event, approve func(id string)) <-chan Event {
	out := make(chan Event, 64)
	go func() {
		defer close(out)
		for evt := range in {
			if evt.IsApproval() {
				// Auto-approve in a goroutine so we don't block the stream.
				go approve(evt.Approval.ID)
			}
			select {
			case out <- evt:
			default:
			}
		}
	}()
	return out
}

// FirstApproval returns the first ApprovalRequest event from the channel, or nil
// if none appears before the channel closes. Non-approval events are discarded.
func FirstApproval(events <-chan Event) *Approval {
	for evt := range events {
		if evt.IsApproval() {
			return evt.Approval
		}
	}
	return nil
}
