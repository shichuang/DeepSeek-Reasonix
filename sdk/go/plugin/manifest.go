// Package plugin defines the Reasonix plugin manifest format and discovery
// helpers. A plugin is a directory containing a reasonix-plugin.json manifest.
// Plugins can be skills (Markdown playbooks), MCP servers (tool providers), or
// SDK binaries (Go/JS programs using the Reasonix SDK).
package plugin

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
)

// Manifest is the reasonix-plugin.json schema.
type Manifest struct {
	// Name is the plugin identifier, e.g. "autotitle".
	Name string `json:"name"`
	// Version follows semver.
	Version string `json:"version"`
	// Description is a one-line summary shown in plugin listings.
	Description string `json:"description,omitempty"`
	// Type is the plugin kind: "skill", "mcp", "sdk", or "composite".
	Type string `json:"type"`
	// Main is the entry point, meaning depends on Type:
	//   skill: path to SKILL.md (default: "SKILL.md")
	//   mcp:    command to launch the MCP server
	//   sdk:    path to the binary (default: derived from name)
	Main string `json:"main,omitempty"`
	// MCP is present when Type="mcp" or "composite". It declares an MCP server
	// the plugin provides. The Command/Args fields are relative to the plugin
	// directory when they don't start with ./ or are absolute.
	MCP *MCPEntry `json:"mcp,omitempty"`
	// Engines declares the minimum Reasonix SDK version required.
	Engines *Engines `json:"engines,omitempty"`
	// Author is an optional attribution.
	Author string `json:"author,omitempty"`
	// License is the SPDX identifier.
	License string `json:"license,omitempty"`
}

// MCPEntry declares an MCP server provided by the plugin.
type MCPEntry struct {
	Command string            `json:"command"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Type    string            `json:"type,omitempty"` // "stdio" (default) | "http"
	URL     string            `json:"url,omitempty"`
}

// Engines declares version constraints.
type Engines struct {
	ReasonixSDK string `json:"reasonix-sdk,omitempty"`
}

// Discover walks the given roots and returns all discovered plugin manifests.
// It looks for reasonix-plugin.json files up to maxDepth levels deep.
func Discover(roots []string, maxDepth int) ([]Discovered, error) {
	if maxDepth <= 0 {
		maxDepth = 3
	}
	var out []Discovered
	for _, root := range roots {
		_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if d.IsDir() {
				rel, _ := filepath.Rel(root, path)
				if rel != "." && strings.HasPrefix(d.Name(), ".") {
					return filepath.SkipDir
				}
				depth := len(strings.Split(filepath.ToSlash(rel), "/"))
				if depth > maxDepth {
					return filepath.SkipDir
				}
				return nil
			}
			if d.Name() != "reasonix-plugin.json" {
				return nil
			}
			m, err := loadManifest(path)
			if err != nil || m == nil {
				return nil
			}
			out = append(out, Discovered{
				Manifest: *m,
				Dir:      filepath.Dir(path),
			})
			return nil
		})
	}
	return out, nil
}

// Discovered is a loaded plugin manifest with its directory.
type Discovered struct {
	Manifest
	Dir string
}

func loadManifest(path string) (*Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.Name == "" || m.Type == "" {
		return nil, nil
	}
	return &m, nil
}

// PluginRoots returns the conventional directories where plugins are installed.
func PluginRoots(projectRoot, homeDir string) []string {
	var roots []string
	if projectRoot != "" {
		roots = append(roots, filepath.Join(projectRoot, ".reasonix", "plugins"))
	}
	if homeDir != "" {
		roots = append(roots, filepath.Join(homeDir, ".reasonix", "plugins"))
	}
	return roots
}
