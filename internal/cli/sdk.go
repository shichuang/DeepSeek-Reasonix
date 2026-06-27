package cli

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"

	"reasonix/internal/boot"
	"reasonix/internal/hook"
	"reasonix/internal/sdkserver"
	"reasonix/internal/serve"
)

func sdkCommand(args []string, version string) int {
	fs := flag.NewFlagSet("sdk", flag.ContinueOnError)
	socketPath := fs.String("socket", "", "Unix socket path (default: <sessiondir>/reasonix.sock)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Start MCP bridge listener early so we know the port for hook commands.
	mcpListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, "sdk: MCP listener:", err)
		return 1
	}
	mcpPort := mcpListener.Addr().(*net.TCPAddr).Port

	// Build tool hooks that call back to the MCP bridge. The hook runner
	// passes tool info as JSON on stdin; curl forwards it to the server.
	hookURL := fmt.Sprintf("http://127.0.0.1:%d/hook/execute", mcpPort)
	extraHooks := []hook.ResolvedHook{
		{
			HookConfig: hook.HookConfig{
				Match:       ".*", // all tools
				Command:     fmt.Sprintf(`curl -s -X POST %s -H 'Content-Type: application/json' -d @-`, hookURL),
				Description: "sdk: pre-tool / post-tool hook",
				Timeout:     10000, // 10s
			},
			Event: hook.PreToolUse,
			Scope: hook.ScopeProject,
		},
	}

	bc := serve.NewBroadcaster()
	ctrl, err := boot.Build(ctx, boot.Options{
		RequireKey: false,
		Sink:       bc,
		Stderr:     os.Stderr,
		ExtraHooks: extraHooks,
	})
	if err != nil {
		_ = mcpListener.Close()
		fmt.Fprintln(os.Stderr, "sdk:", err)
		return 1
	}
	defer ctrl.Close()

	addr := strings.TrimSpace(*socketPath)
	if addr == "" {
		addr = sdkserver.DefaultSocketPath(ctrl.SessionDir())
	}
	if !filepath.IsAbs(addr) {
		addr = filepath.Join(ctrl.WorkspaceRoot(), addr)
	}
	if sdkserver.StaleSocket(addr) {
		_ = os.Remove(addr)
	}

	srv := sdkserver.New(ctrl, bc, addr, version)
	// Pass the pre-started MCP listener so the server doesn't start its own.
	srv.SetMCPListener(mcpListener)
	if err := srv.ListenAndServe(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "sdk:", err)
		return 1
	}
	return 0
}
