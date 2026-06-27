package reasonixsdk

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

// StartAndDial launches Reasonix in SDK mode as a subprocess and returns a
// connected Client. The Reasonix binary is resolved from the given path or
// looked up in PATH (when bin is "reasonix"). The socket file is created in
// a temporary directory unless socketPath is set. On Close(), the subprocess
// is terminated.
//
// Usage:
//
//	client, err := reasonixsdk.StartAndDial(ctx, reasonixsdk.StartOptions{
//		Bin: "reasonix",
//	})
func StartAndDial(ctx context.Context, opts StartOptions) (*Client, error) {
	bin := opts.Bin
	if bin == "" {
		bin = "reasonix"
	}
	absBin, err := exec.LookPath(bin)
	if err != nil {
		return nil, fmt.Errorf("reasonixsdk: %s not found in PATH", bin)
	}

	socketPath := opts.SocketPath
	cleanupSocket := false
	if socketPath == "" {
		dir, err := os.MkdirTemp("", "reasonix-sdk-*")
		if err != nil {
			return nil, fmt.Errorf("reasonixsdk: temp dir: %w", err)
		}
		socketPath = filepath.Join(dir, "reasonix.sock")
		cleanupSocket = true
	}

	// Ensure the socket path is absolute.
	if !filepath.IsAbs(socketPath) {
		abs, err := filepath.Abs(socketPath)
		if err != nil {
			return nil, fmt.Errorf("reasonixsdk: abs path: %w", err)
		}
		socketPath = abs
	}

	// Remove stale socket from a previous crashed run.
	_ = os.Remove(socketPath)

	// Start the Reasonix SDK server.
	cmd := exec.CommandContext(ctx, absBin, "sdk", "--socket", socketPath)
	cmd.Stderr = os.Stderr
	if opts.Dir != "" {
		cmd.Dir = opts.Dir
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("reasonixsdk: start %s: %w", bin, err)
	}

	// Wait for the socket to be ready (with timeout).
	readyCtx := ctx
	if opts.StartTimeout > 0 {
		var cancel context.CancelFunc
		readyCtx, cancel = context.WithTimeout(ctx, opts.StartTimeout)
		defer cancel()
	}
	if err := waitSocket(readyCtx, socketPath, 50*time.Millisecond); err != nil {
		_ = cmd.Process.Kill()
		return nil, fmt.Errorf("reasonixsdk: socket %s not ready: %w", socketPath, err)
	}

	// Connect.
	client, err := Dial(ctx, socketPath)
	if err != nil {
		_ = cmd.Process.Kill()
		return nil, fmt.Errorf("reasonixsdk: dial: %w", err)
	}

	// Wrap close to kill the subprocess and clean up the socket.
	client.onClose = func() error {
		_ = cmd.Process.Kill()
		_ = cmd.Wait() //nolint:errcheck
		if cleanupSocket {
			_ = os.RemoveAll(filepath.Dir(socketPath))
		}
		return nil
	}
	return client, nil
}

// StartOptions configures StartAndDial.
type StartOptions struct {
	// Bin is the path or name of the Reasonix binary. "reasonix" by default.
	Bin string
	// Dir is the working directory for the Reasonix subprocess.
	Dir string
	// SocketPath is the Unix socket path. Temporary directory when empty.
	SocketPath string
	// StartTimeout caps how long to wait for the socket. 0 = 15 seconds.
	StartTimeout time.Duration
}

// waitSocket polls the Unix socket until it accepts a connection or ctx expires.
func waitSocket(ctx context.Context, path string, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		conn, err := net.DialTimeout("unix", path, interval)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
