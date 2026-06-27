package cli

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"

	"reasonix/internal/boot"
	"reasonix/internal/sdkserver"
	"reasonix/internal/serve"
)

// sdkCommand runs Reasonix as an SDK server: a Unix-socket HTTP API that
// external plugin processes can drive. It exposes the controller's prompt,
// cancel, status, file read/search, and SSE event stream over a local socket.
//
// Usage: reasonix sdk [--socket <path>]
func sdkCommand(args []string, version string) int {
	fs := flag.NewFlagSet("sdk", flag.ContinueOnError)
	socketPath := fs.String("socket", "", "Unix socket path (default: <sessiondir>/reasonix.sock)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Wire the broadcaster as the event sink so SSE clients receive events.
	bc := serve.NewBroadcaster()

	ctrl, err := boot.Build(ctx, boot.Options{
		RequireKey: false, // let the SDK user configure keys separately
		Sink:       bc,
		Stderr:     os.Stderr,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "sdk:", err)
		return 1
	}
	defer ctrl.Close()

	addr := strings.TrimSpace(*socketPath)
	if addr == "" {
		addr = sdkserver.DefaultSocketPath(ctrl.SessionDir())
	}
	// Resolve relative paths against the workspace root.
	if !filepath.IsAbs(addr) {
		addr = filepath.Join(ctrl.WorkspaceRoot(), addr)
	}

	// Clean up stale socket.
	if sdkserver.StaleSocket(addr) {
		_ = os.Remove(addr)
	}

	srv := sdkserver.New(ctrl, bc, addr, version)
	if err := srv.ListenAndServe(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "sdk:", err)
		return 1
	}
	return 0
}
