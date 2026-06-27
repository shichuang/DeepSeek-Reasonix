package plugin

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDiscoverFindsPlugin(t *testing.T) {
	dir := t.TempDir()
	pluginDir := filepath.Join(dir, "my-plugin")
	if err := os.MkdirAll(pluginDir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := `{"name":"test-plugin","version":"1.0.0","type":"sdk","description":"A test plugin"}`
	if err := os.WriteFile(filepath.Join(pluginDir, "reasonix-plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}

	discovered, err := Discover([]string{dir}, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(discovered) != 1 {
		t.Fatalf("want 1 plugin, got %d", len(discovered))
	}
	d := discovered[0]
	if d.Name != "test-plugin" {
		t.Errorf("name = %q, want test-plugin", d.Name)
	}
	if d.Version != "1.0.0" {
		t.Errorf("version = %q, want 1.0.0", d.Version)
	}
	if d.Type != "sdk" {
		t.Errorf("type = %q, want sdk", d.Type)
	}
	if d.Dir != pluginDir {
		t.Errorf("dir = %q, want %q", d.Dir, pluginDir)
	}
}

func TestDiscoverSkipsInvalid(t *testing.T) {
	dir := t.TempDir()
	pluginDir := filepath.Join(dir, "bad-plugin")
	if err := os.MkdirAll(pluginDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Missing required fields (no "type").
	manifest := `{"name":"bad","version":"1.0"}`
	if err := os.WriteFile(filepath.Join(pluginDir, "reasonix-plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}

	discovered, err := Discover([]string{dir}, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(discovered) != 0 {
		t.Fatalf("want 0 plugins, got %d", len(discovered))
	}
}

func TestDiscoverRespectsMaxDepth(t *testing.T) {
	dir := t.TempDir()
	deep := filepath.Join(dir, "a", "b", "c", "d")
	if err := os.MkdirAll(deep, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := `{"name":"deep","version":"1.0","type":"sdk"}`
	if err := os.WriteFile(filepath.Join(deep, "reasonix-plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}

	// maxDepth=2 should not find plugin at depth 4.
	discovered, err := Discover([]string{dir}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(discovered) != 0 {
		t.Errorf("maxDepth=2 should skip deep plugin, got %d", len(discovered))
	}

	// maxDepth=5 should find it.
	discovered, err = Discover([]string{dir}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(discovered) != 1 {
		t.Errorf("maxDepth=5 should find deep plugin, got %d", len(discovered))
	}
}

func TestDiscoverSkipsHiddenDirs(t *testing.T) {
	dir := t.TempDir()
	hidden := filepath.Join(dir, ".hidden", "plugin")
	if err := os.MkdirAll(hidden, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := `{"name":"hidden","version":"1.0","type":"sdk"}`
	if err := os.WriteFile(filepath.Join(hidden, "reasonix-plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}

	discovered, err := Discover([]string{dir}, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(discovered) != 0 {
		t.Errorf("hidden dirs should be skipped, got %d", len(discovered))
	}
}

func TestPluginRoots(t *testing.T) {
	roots := PluginRoots("/project", "/home/user")
	if len(roots) != 2 {
		t.Fatalf("want 2 roots, got %d", len(roots))
	}
	want0 := filepath.Join("/project", ".reasonix", "plugins")
	want1 := filepath.Join("/home/user", ".reasonix", "plugins")
	if roots[0] != want0 {
		t.Errorf("roots[0] = %q, want %q", roots[0], want0)
	}
	if roots[1] != want1 {
		t.Errorf("roots[1] = %q, want %q", roots[1], want1)
	}
}

func TestPluginRootsEmpty(t *testing.T) {
	roots := PluginRoots("", "")
	if len(roots) != 0 {
		t.Errorf("empty roots should return nil, got %d", len(roots))
	}
}
