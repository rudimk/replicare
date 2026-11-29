package main

import (
	"reflect"
	"testing"

	"github.com/rudimk/replicare/internal/config"
)

// status and verify read only enabled syncs, unless one is named with --sync.
func TestSyncNamesSkipsPausedSyncs(t *testing.T) {
	off := false
	cfg := &config.Config{Syncs: []*config.Sync{
		{Name: "live"}, {Name: "a", Enabled: &off}, {Name: "b", Enabled: &off},
	}}
	if got := syncNames(cfg, ""); !reflect.DeepEqual(got, []string{"live"}) {
		t.Errorf("syncNames = %v, want only the enabled one", got)
	}
	if got := skippedNote(cfg, ""); got != "skipped 2 paused sync(s): a, b (name one with --sync to read it)" {
		t.Errorf("note = %q", got)
	}
	if got := syncNames(cfg, "a"); !reflect.DeepEqual(got, []string{"a"}) {
		t.Errorf("syncNames(--sync a) = %v, want the named paused sync", got)
	}
	if got := skippedNote(cfg, "a"); got != "" {
		t.Errorf("note with --sync = %q, want none", got)
	}
}
