package reasonixsdk

import (
	"context"
	"time"

	"reasonix/sdk/go/types"
)

// RunPlugin starts Reasonix in SDK mode, runs a prompt with auto-approval, and
// returns the collected response text. This is the simplest way to use the SDK
// for one-shot headless tasks. The Reasonix subprocess is killed on return.
//
// Usage:
//
//	text, err := reasonixsdk.RunPlugin(ctx, reasonixsdk.RunPluginOptions{
//		Prompt: "List all Go files in this project",
//	})
func RunPlugin(ctx context.Context, opts RunPluginOptions) (string, error) {
	startOpts := StartOptions{
		Bin:          opts.Bin,
		Dir:          opts.Dir,
		SocketPath:   opts.SocketPath,
		StartTimeout: opts.StartTimeout,
	}
	if startOpts.StartTimeout == 0 {
		startOpts.StartTimeout = 15 * time.Second
	}

	client, err := StartAndDial(ctx, startOpts)
	if err != nil {
		return "", err
	}
	defer client.Close()

	// Auto-approve tools for headless operation.
	if opts.AutoApprove {
		_ = client.Session.SetAutoApprove(ctx, true)
	}

	// Run the prompt.
	events, err := client.Session.Prompt(ctx, opts.Prompt)
	if err != nil {
		return "", err
	}

	result := types.CollectText(events)
	return result, nil
}

// RunPluginOptions configures RunPlugin.
type RunPluginOptions struct {
	// Prompt is the text to send to the agent.
	Prompt string
	// Bin is the Reasonix binary path (default "reasonix" from PATH).
	Bin string
	// Dir is the working directory for the agent.
	Dir string
	// SocketPath overrides the Unix socket path.
	SocketPath string
	// StartTimeout caps how long to wait for the socket (0 = 15s).
	StartTimeout time.Duration
	// AutoApprove automatically approves all tool calls (default true).
	AutoApprove bool
}
