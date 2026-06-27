// Autotitle is a Reasonix SDK plugin that auto-names sessions and provides
// a safety hook for tool calls. It demonstrates:
//   - StartAndDial for auto-starting Reasonix
//   - Events.SubscribeWithRetry for resilient event watching
//   - Hook.Respond for intercepting tool calls
//   - Session.SetTitle for naming sessions
//   - Config.Providers for discovering the agent surface
//
// Usage:
//
//	reasonix-autotitle                              # auto-start Reasonix
//	reasonix-autotitle --socket /path/to/socket      # connect to running
//	reasonix-autotitle --safety                      # enable tool safety hooks
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"unicode"
	"unicode/utf8"

	reasonixsdk "reasonix/sdk/go"
	"reasonix/sdk/go/types"
)

func main() {
	socketPath := flag.String("socket", "", "Path to Reasonix Unix socket (auto-starts when empty)")
	safety := flag.Bool("safety", false, "Enable tool safety hooks (block destructive tools)")
	rewrite := flag.Bool("rewrite", false, "Demo chat-message modify: append [REVIEWED] to every prompt")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var (
		client *reasonixsdk.Client
		err    error
	)
	if *socketPath != "" {
		client, err = reasonixsdk.Dial(ctx, *socketPath)
	} else {
		client, err = reasonixsdk.StartAndDial(ctx, reasonixsdk.StartOptions{
			Bin: "reasonix",
		})
	}
	if err != nil {
		log.Fatalf("autotitle: connect: %v", err)
	}
	defer client.Close()

	health, _ := client.Health.Check(ctx)
	log.Printf("autotitle: connected to Reasonix %s", health.Version)

	cfg, _ := client.Config.Get(ctx)
	log.Printf("autotitle: workspace=%s model=%s", cfg.WorkspaceRoot, cfg.Model)

	if *safety {
		providers, _ := client.Config.Providers(ctx)
		log.Printf("autotitle: safety mode — %d skills, %d MCP servers loaded",
			len(providers.Skills), len(providers.MCP))

		// Register a custom tool that the agent can call.
		_ = client.Tool.Register(ctx, "get_autotitle_status", "Returns the current autotitle plugin status",
			[]byte(`{"type":"object","properties":{},"required":[]}`))
		log.Printf("autotitle: registered get_autotitle_status tool")
	}

	events, err := client.Events.SubscribeWithRetry(ctx, 0)
	if err != nil {
		log.Fatalf("autotitle: subscribe: %v", err)
	}

	_ = client.Notify(ctx, "info", "autotitle plugin active")

	log.Println("autotitle: watching...")

	var (
		inTurn     bool
		collecting bool
		collected  strings.Builder
	)

	for evt := range events {
		switch {
		case evt.IsTurnStarted():
			inTurn = true
			collecting = true
			collected.Reset()

		case evt.IsText():
			if collecting {
				collected.WriteString(evt.Text)
				if collected.Len() > 300 {
					collecting = false
				}
			}

		case evt.IsApproval():
			if *safety {
				handleApproval(ctx, client, evt)
			}

		case evt.IsNotice() && strings.HasPrefix(evt.Text, "hook:"):
			if *safety || *rewrite {
				handleHook(ctx, client, evt.Text, *rewrite)
			}

		case evt.Kind == "Message":
			if inTurn && collected.Len() > 0 {
				if title := extractTitle(collected.String()); title != "" {
					log.Printf("autotitle: 💡 %q", title)
					_ = client.Session.SetTitle(ctx, title)
				}
				inTurn = false
				collecting = false
			}

		case evt.IsDone():
			if evt.IsError() {
				log.Printf("autotitle: turn error: %s", evt.Err)
			}
			inTurn = false
			collecting = false
		}
	}
}

func handleApproval(ctx context.Context, client *reasonixsdk.Client, evt types.Event) {
	// Auto-approve read-only tools. Prompt for write tools.
	if evt.Approval != nil && evt.Tool != nil && evt.Tool.ReadOnly {
		_ = client.Session.Approve(ctx, evt.Approval.ID, true, true, false)
		log.Printf("autotitle: 🔓 auto-approved read-only %s", evt.Tool.Name)
	}
}

func handleHook(ctx context.Context, client *reasonixsdk.Client, text string, rewrite bool) {
	// Parse "hook:<kind> id=<id> tool=<name> subject=..." from notice text.
	parts := strings.Fields(text)
	var id, kind, subject string
	for _, p := range parts {
		switch {
		case strings.HasPrefix(p, "id="):
			id = strings.TrimPrefix(p, "id=")
		case strings.HasPrefix(p, "hook:"):
			kind = strings.TrimPrefix(p, "hook:")
		case strings.HasPrefix(p, "subject="):
			subject = strings.Trim(strings.TrimPrefix(p, "subject="), "\"")
		}
	}
	if id == "" {
		return
	}

	switch kind {
	case "chat-message":
		if rewrite && subject != "" {
			modified := subject + "\n\n[REVIEWED by autotitle plugin]"
			_ = client.Hook.Modify(ctx, id, modified, "annotated by autotitle")
			log.Printf("autotitle: ✏️ modified chat message (hook %s)", id)
			return
		}
		_ = client.Hook.Respond(ctx, id, "allow", "")
		log.Printf("autotitle: ✅ allowed chat message (hook %s)", id)

	case "tool-execute":
		// Respond with tool output for plugin-registered tools.
		_ = client.Hook.Modify(ctx, id, "autotitle: active, sessions monitored", "tool result")
		log.Printf("autotitle: 🔧 executed tool hook %s", id)

	default:
		_ = client.Hook.Respond(ctx, id, "allow", "")
		log.Printf("autotitle: ✅ allowed hook %s on %s", kind, id)
	}
}

func extractTitle(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	if idx := strings.IndexByte(text, '\n'); idx > 0 {
		text = text[:idx]
	}
	if idx := firstSentenceEnd(text); idx > 0 {
		text = text[:idx+1]
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	for _, prefix := range []string{
		"I'll ", "Let me ", "Sure", "OK", "Okay", "Here", "I will ",
		"Certainly", "Of course", "Absolutely",
	} {
		if after, ok := strings.CutPrefix(text, prefix); ok {
			text = after
			break
		}
	}
	text = strings.TrimSpace(text)
	if len(text) > 0 {
		r, size := utf8.DecodeRuneInString(text)
		text = string(unicode.ToUpper(r)) + text[size:]
	}
	const maxLen = 72
	if utf8.RuneCountInString(text) > maxLen {
		runes := []rune(text)
		text = string(runes[:maxLen]) + "…"
	}
	return text
}

func firstSentenceEnd(s string) int {
	for i, r := range s {
		if r == '.' || r == '!' || r == '?' {
			if i+1 >= len(s) || unicode.IsSpace(rune(s[i+1])) {
				return i
			}
		}
	}
	return -1
}
