package tui

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
)

func TestPreferencesRoundtripPermissionsAndInvalidSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tui.toml")
	p := DefaultPreferences()
	p.Theme = "light"
	p.Keys = map[string]string{"refresh": "alt+r"}
	p.HiddenPanels = []string{"metrics"}
	testkit.NoErr(t, SavePreferences(path, p))
	loaded, err := LoadPreferences(path)
	testkit.Requiref(t, !(err != nil || loaded.Theme != p.Theme || !loaded.panelHidden("metrics")), "roundtrip: %+v %v", loaded, err)
	info, _ := os.Stat(path)
	testkit.Require(t, info.Mode().Perm() == 0600, "preferences not private")
	p.Keys = map[string]string{"refresh": "q"}
	testkit.Require(t, p.Validate() != nil, "conflicting reserved key accepted")
	p.Keys = nil
	p.Version = 99
	testkit.Require(t, p.Validate() != nil, "future version silently accepted")
	os.WriteFile(path, []byte("version=1\nunknown_key=true\n"), 0600)
	if _, err := LoadPreferences(path); err == nil {
		t.Fatal("unknown option accepted")
	}
}
