package redis

import (
	"bytes"
	"errors"
	"testing"
)

func commandNames(w keyWrite) []string {
	var out []string
	for _, c := range w.cmds {
		out = append(out, c[0].(string))
	}
	return out
}

// TestRebuildSplitsLargeValues: every element is sent, in order, in commands of a
// bounded size, and in one transaction.
func TestRebuildSplitsLargeValues(t *testing.T) {
	v := &keyValue{kind: kindList}
	for i := range 2500 {
		v.items = append(v.items, bytes.Repeat([]byte{byte(i)}, 10))
	}
	v.items = append(v.items, make([]byte, 3<<20), []byte("last"))
	w, err := rebuildKey("k", v, 5000, false, commandCaps{})
	if err != nil {
		t.Fatal(err)
	}
	if !w.tx {
		t.Error("not a transaction")
	}
	names := commandNames(w)
	if names[0] != "DEL" || names[len(names)-1] != "PEXPIRE" {
		t.Errorf("commands = %v", names)
	}
	var got [][]byte
	for _, c := range w.cmds[1 : len(w.cmds)-1] {
		if len(c)-2 > 1000 {
			t.Errorf("a command with %d elements", len(c)-2)
		}
		for _, a := range c[2:] {
			got = append(got, a.([]byte))
		}
	}
	if len(got) != len(v.items) {
		t.Fatalf("%d elements sent, want %d", len(got), len(v.items))
	}
	for i := range got {
		if !bytes.Equal(got[i], v.items[i]) {
			t.Fatalf("element %d differs", i)
		}
	}
}

// TestStreamOnTargetWithoutCounters: a target before Redis 7.0 has no stream counters. A
// stream whose counters only repeat its content loses nothing there; any other is refused.
func TestStreamOnTargetWithoutCounters(t *testing.T) {
	stream := func(added uint64, deleted streamID, read int64) *keyValue {
		return &keyValue{kind: kindStream, stream: &streamValue{
			entries: []streamEntry{{id: streamID{1, 1}}, {id: streamID{2, 1}}, {id: streamID{3, 1}}},
			last:    streamID{3, 1}, entriesAdded: added, maxDeleted: deleted,
			groups: []streamGroup{{name: []byte("g"), last: streamID{2, 1}, entriesRead: read}},
		}}
	}
	old := commandCaps{streams: true, createConsumer: true}
	for name, tc := range map[string]struct {
		v  *keyValue
		ok bool
	}{
		"whole":                {stream(3, streamID{}, 2), true},
		"read count not known": {stream(3, streamID{}, -1), true},
		"entries trimmed":      {stream(5, streamID{}, 4), false},
		"entries deleted":      {stream(4, streamID{1, 5}, 2), false},
		"another read count":   {stream(3, streamID{}, 3), false},
	} {
		_, err := rebuildKey("k", tc.v, 0, false, old)
		if (err == nil) != tc.ok || (err != nil && !errors.Is(err, errUnsupportedValue)) {
			t.Errorf("%s: %v", name, err)
		}
		if _, err := rebuildKey("k", tc.v, 0, false, commandCaps{true, true, true, true}); err != nil {
			t.Errorf("%s, with counters: %v", name, err)
		}
	}
}
