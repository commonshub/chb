package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/CommonsHub/chb/providers/mobilizon"
)

// The cron line runs `chb mobilizon push --yes` on every host: one without
// the credentials skips quietly, with no plan needed and exit status 0.
func TestMobilizonPushYesSkipsWithoutCredentials(t *testing.T) {
	t.Setenv("APP_DATA_DIR", t.TempDir())
	t.Setenv("DATA_DIR", t.TempDir())
	t.Setenv("MOBILIZON_EMAIL", "")
	t.Setenv("MOBILIZON_PASSWORD", "")
	var err error
	out := captureStdout(t, func() { err = MobilizonPush([]string{"--yes"}) })
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if !strings.Contains(out, "skipped") {
		t.Errorf("output = %q, want a skip notice", out)
	}
}

// Run by hand without --yes, missing credentials stay an error.
func TestMobilizonPushDryRunStillNeedsAPlan(t *testing.T) {
	t.Setenv("APP_DATA_DIR", t.TempDir())
	t.Setenv("DATA_DIR", t.TempDir())
	t.Setenv("MOBILIZON_EMAIL", "")
	t.Setenv("MOBILIZON_PASSWORD", "")
	var err error
	captureStdout(t, func() { err = MobilizonPush([]string{"--dry-run", "--yes"}) })
	if err == nil {
		t.Fatal("dry run without a plan: want an error")
	}
}

func TestMobilizonWriteJSONReplacesAtomically(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "published.json")
	if err := mobilizon.WriteJSON(path, map[string]int{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if err := mobilizon.WriteJSON(path, map[string]int{"b": 2}); err != nil {
		t.Fatal(err)
	}
	var got map[string]int
	if err := mobilizon.ReadJSON(path, &got); err != nil || got["b"] != 2 || len(got) != 1 {
		t.Fatalf("got %v, %v", got, err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Errorf("left temp files behind: %v", entries)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0644 {
		t.Errorf("mode = %v", fi.Mode().Perm())
	}
}
