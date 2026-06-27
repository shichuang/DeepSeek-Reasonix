// Handoff is a Reasonix SDK plugin that generates session handoff summaries.
// It watches for session compaction events, captures the conversation summary,
// and logs a formatted handoff message that can be pasted into a new session.
//
// Usage:
//
//	reasonix-handoff --socket /path/to/socket
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"

	reasonixsdk "reasonix/sdk/go"
)

func main() {
	socketPath := flag.String("socket", "", "Path to Reasonix Unix socket (auto-starts when empty)")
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
		client, err = reasonixsdk.StartAndDial(ctx, reasonixsdk.StartOptions{Bin: "reasonix"})
	}
	if err != nil {
		log.Fatalf("handoff: connect: %v", err)
	}
	defer client.Close()

	events, err := client.Events.SubscribeWithRetry(ctx, 0)
	if err != nil {
		log.Fatalf("handoff: subscribe: %v", err)
	}

	_ = client.Notify(ctx, "info", "handoff plugin active")

	var (
		compacting    bool
		compactionBuf strings.Builder
	)

	for evt := range events {
		switch evt.Kind {
		case "CompactionStarted":
			compacting = true
			compactionBuf.Reset()

		case "Text":
			if compacting {
				compactionBuf.WriteString(evt.Text)
			}

		case "CompactionDone":
			if compacting && compactionBuf.Len() > 0 {
				summary := compactionBuf.String()
				log.Printf("handoff: 📋 session summary (%d chars)", len(summary))
				log.Printf("handoff: paste this into a new session:")
				log.Printf("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
				log.Printf("Continue from previous session. Summary:")
				log.Printf("%s", summary)
				log.Printf("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
			}
			compacting = false

		case "Notice":
			if strings.HasPrefix(evt.Text, "hook:pre-compact") {
				// Auto-allow compaction hooks.
				parts := strings.Fields(evt.Text)
				for _, p := range parts {
					if strings.HasPrefix(p, "id=") {
						id := strings.TrimPrefix(p, "id=")
						_ = client.Hook.Respond(ctx, id, "allow", "")
						log.Printf("handoff: allowed compaction hook %s", id)
						break
					}
				}
			}
		}
	}
}
