// Autotitle is a Reasonix SDK plugin that generates session titles from user
// prompts. It uses StartAndDial to auto-start Reasonix (or connect to a running
// instance), watches the event stream, and extracts a short title from the
// first assistant response of each turn.
//
// This is a reference implementation for Reasonix SDK plugins.
//
// Usage:
//
//	reasonix-autotitle                               # auto-start Reasonix
//	reasonix-autotitle --socket /path/to/reasonix.sock  # connect to running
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
)

func main() {
	socketPath := flag.String("socket", "", "Path to Reasonix Unix socket (auto-starts Reasonix when empty)")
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
			Bin:          "reasonix",
			StartTimeout: 0, // default 15s
		})
	}
	if err != nil {
		log.Fatalf("autotitle: connect: %v", err)
	}
	defer client.Close()

	health, err := client.Health.Check(ctx)
	if err != nil {
		log.Fatalf("autotitle: health check: %v", err)
	}
	log.Printf("autotitle: connected to Reasonix %s", health.Version)

	cfg, err := client.Config.Get(ctx)
	if err != nil {
		log.Printf("autotitle: config: %v", err)
	} else {
		log.Printf("autotitle: workspace=%s model=%s", cfg.WorkspaceRoot, cfg.Model)
	}

	events, err := client.Events.SubscribeWithRetry(ctx, 0) // reconnect forever
	if err != nil {
		log.Fatalf("autotitle: subscribe: %v", err)
	}

	// Notify the user that autotitle is active.
	_ = client.Notify(ctx, "info", "autotitle plugin is active — sessions will be auto-named")

	log.Println("autotitle: watching for sessions...")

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
			if !collecting {
				continue
			}
			collected.WriteString(evt.Text)
			if collected.Len() > 300 {
				collecting = false
			}

		case evt.Kind == "Message":
			if inTurn && collected.Len() > 0 {
				if title := extractTitle(collected.String()); title != "" {
					log.Printf("autotitle: 💡 %q", title)
					if err := client.Session.SetTitle(ctx, title); err != nil {
						log.Printf("autotitle: set title: %v", err)
					}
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

	log.Println("autotitle: disconnected")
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
