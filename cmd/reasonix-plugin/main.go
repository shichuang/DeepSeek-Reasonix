// reasonix-plugin manages Reasonix plugins. It discovers plugins from
// conventional directories (.reasonix/plugins) and from local paths.
//
// Usage:
//
//	reasonix-plugin list                # list all installed plugins
//	reasonix-plugin info <dir>          # show plugin details
//	reasonix-plugin discover [dirs...]  # scan for plugins in given dirs
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"reasonix/sdk/go/plugin"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "list":
		cmdList()
	case "info":
		if len(args) < 1 {
			fmt.Fprintln(os.Stderr, "reasonix-plugin info: missing plugin path")
			os.Exit(2)
		}
		cmdInfo(args[0])
	case "discover":
		cmdDiscover(args)
	default:
		fmt.Fprintf(os.Stderr, "reasonix-plugin: unknown command %q\n", cmd)
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Println(`reasonix-plugin — Reasonix plugin manager

Usage:
  reasonix-plugin list               List installed plugins
  reasonix-plugin info <dir>         Show plugin manifest details
  reasonix-plugin discover [dirs...] Scan directories for plugins`)
}

func cmdList() {
	home, _ := os.UserHomeDir()
	wd, _ := os.Getwd()
	roots := plugin.PluginRoots(wd, home)

	found := false
	for _, root := range roots {
		discovered, err := plugin.Discover([]string{root}, 3)
		if err != nil {
			continue
		}
		for _, d := range discovered {
			found = true
			fmt.Printf("%-20s %-8s %s\n", d.Name, d.Version, d.Description)
		}
	}
	if !found {
		fmt.Println("(no plugins installed)")
	}
}

func cmdInfo(dir string) {
	manifestPath := filepath.Join(dir, "reasonix-plugin.json")
	m, err := loadManifestFile(manifestPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "reasonix-plugin: %s: %v\n", dir, err)
		os.Exit(1)
	}

	fmt.Printf("Name:        %s\n", m.Name)
	fmt.Printf("Version:     %s\n", m.Version)
	fmt.Printf("Type:        %s\n", m.Type)
	fmt.Printf("Description: %s\n", m.Description)
	if m.Main != "" {
		fmt.Printf("Main:        %s\n", m.Main)
	}
	if m.Author != "" {
		fmt.Printf("Author:      %s\n", m.Author)
	}
	if m.License != "" {
		fmt.Printf("License:     %s\n", m.License)
	}
	if m.Engines != nil && m.Engines.ReasonixSDK != "" {
		fmt.Printf("Requires:    reasonix-sdk %s\n", m.Engines.ReasonixSDK)
	}
	if m.MCP != nil {
		fmt.Printf("MCP:\n")
		fmt.Printf("  Command:   %s\n", m.MCP.Command)
		if len(m.MCP.Args) > 0 {
			fmt.Printf("  Args:      %s\n", strings.Join(m.MCP.Args, " "))
		}
	}
}

func cmdDiscover(dirs []string) {
	if len(dirs) == 0 {
		dirs = []string{"."}
	}
	for _, dir := range dirs {
		abs, err := filepath.Abs(dir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "reasonix-plugin: %s: %v\n", dir, err)
			continue
		}
		discovered, err := plugin.Discover([]string{abs}, 3)
		if err != nil {
			fmt.Fprintf(os.Stderr, "reasonix-plugin: %s: %v\n", dir, err)
			continue
		}
		if len(discovered) == 0 {
			fmt.Printf("%s: (no plugins found)\n", dir)
			continue
		}
		fmt.Printf("%s:\n", dir)
		for _, d := range discovered {
			fmt.Printf("  %-20s %-8s %s\n", d.Name, d.Version, d.Description)
		}
	}
}

// loadManifestFile is a standalone loader (avoids dependency on plugin package internals).
func loadManifestFile(path string) (*plugin.Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m plugin.Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return &m, nil
}
