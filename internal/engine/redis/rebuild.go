package redis

import (
	"math"
	"slices"
	"sort"
)

// This file turns a decoded key (rdb.go) into the ordinary commands that recreate it, for
// a target that refuses RESTORE. A string is one SET; every other type is one
// MULTI … EXEC on the key itself, so a reader sees the old value or the new one and never
// a half-built key, no temporary key exists, and one key is one cluster slot.
//
// EXEC does not roll back, so everything that could fail inside it is checked here first.
// What is left (a command unknown or not permitted, the memory limit) fails while the
// transaction is being queued, which aborts all of it and leaves the old value.

const (
	// A variadic command is cut at this many elements or this many bytes, whichever
	// comes first, so no single command is unbounded.
	maxCommandItems = 1000
	maxCommandBytes = 1 << 20
)

// commandCaps is what the target can do beyond the basic write commands.
type commandCaps struct {
	streams        bool // XADD, XTRIM, XSETID, XGROUP CREATE, XCLAIM
	streamCounters bool // Redis 7.0+: XSETID ENTRIESADDED/MAXDELETEDID, XGROUP CREATE ENTRIESREAD
	createConsumer bool // Redis 6.2+: XGROUP CREATECONSUMER
	fieldExpiry    bool // Redis 7.4+, Valkey 9+: HPEXPIREAT
}

// keyWrite is the commands that write one key. tx says they run as one MULTI … EXEC.
type keyWrite struct {
	key  string
	cmds [][]any
	tx   bool
	size int64 // rough bytes sent, to size the timeout
}

// rebuildKey returns the commands that replace key with v. ttl is as framed: 0 = no
// expiry, relative ms, or absolute unix ms when abs is set. The error wraps
// errUnsupportedValue when the target cannot hold the value in full.
func rebuildKey(key string, v *keyValue, ttl int64, abs bool, caps commandCaps) (keyWrite, error) {
	w := keyWrite{key: key, tx: true}
	if v.kind == kindString && !abs {
		w.tx = false
		if ttl > 0 {
			w.add("SET", key, v.str, "PX", ttl)
		} else {
			w.add("SET", key, v.str)
		}
		return w, nil
	}
	w.add("DEL", key)
	switch v.kind {
	case kindString:
		w.add("SET", key, v.str)
	case kindList:
		w.addItems([]any{"RPUSH", key}, v.items, 1)
	case kindSet:
		w.addItems([]any{"SADD", key}, v.items, 1)
	case kindZSet:
		pairs := make([][]byte, len(v.items)) // ZADD wants the score first
		for i := 0; i+1 < len(v.items); i += 2 {
			pairs[i], pairs[i+1] = v.items[i+1], v.items[i]
		}
		w.addItems([]any{"ZADD", key}, pairs, 2)
	case kindHash:
		w.addItems([]any{"HSET", key}, v.items, 2)
		if err := w.addFieldExpiry(key, v, caps); err != nil {
			return w, err
		}
	case kindStream:
		if err := w.addStream(key, v.stream, caps); err != nil {
			return w, err
		}
	}
	switch {
	case ttl > 0 && abs:
		w.add("PEXPIREAT", key, ttl)
	case ttl > 0:
		w.add("PEXPIRE", key, ttl)
	}
	return w, nil
}

func (w *keyWrite) add(args ...any) {
	for _, a := range args {
		switch a := a.(type) {
		case []byte:
			w.size += int64(len(a))
		case string:
			w.size += int64(len(a))
		}
		w.size += 16
	}
	w.cmds = append(w.cmds, args)
}

// addItems appends items to as many copies of head as the limits need, keeping each
// group of per items in one command.
func (w *keyWrite) addItems(head []any, items [][]byte, per int) {
	for len(items) > 0 {
		cmd := slices.Clone(head)
		n, size := 0, 0
		for n < len(items) && n < maxCommandItems && (n == 0 || size < maxCommandBytes) {
			for _, it := range items[n : n+per] {
				cmd = append(cmd, it)
				size += len(it)
			}
			n += per
		}
		w.add(cmd...)
		items = items[n:]
	}
}

// addFieldExpiry sets the hash fields' own expiries. They are absolute times in the
// payload, as they are for RESTORE; one already past removes the field.
func (w *keyWrite) addFieldExpiry(key string, v *keyValue, caps commandCaps) error {
	at := map[int64][][]byte{}
	var times []int64
	for i, ms := range v.fieldExpiry {
		if ms == 0 {
			continue
		}
		if at[ms] == nil {
			times = append(times, ms)
		}
		at[ms] = append(at[ms], v.items[2*i])
	}
	if len(times) > 0 && !caps.fieldExpiry {
		return unsupported("some of its hash fields have their own expiry, and the target does not offer HPEXPIREAT (Redis 7.4 / Valkey 9 or later, and permitted)")
	}
	for _, ms := range times {
		for fields := range slices.Chunk(at[ms], maxCommandItems) {
			cmd := []any{"HPEXPIREAT", key, ms, "FIELDS", len(fields)}
			for _, f := range fields {
				cmd = append(cmd, f)
			}
			w.add(cmd...)
		}
	}
	return nil
}

// addStream recreates a stream: its entries under their own IDs, its last ID and
// counters, and each group with its position, consumers and pending entries.
//
// A pending entry can outlive its message (deleted or trimmed), and XCLAIM only
// recreates one whose message exists. So such messages are added first as placeholders,
// claimed, and trimmed away before the real entries go in. Trimming, unlike XDEL, leaves
// no trace in the stream's max-deleted ID.
func (w *keyWrite) addStream(key string, s *streamValue, caps commandCaps) error {
	live := make(map[streamID]bool, len(s.entries))
	for _, e := range s.entries {
		live[e.id] = true
	}
	gone := map[streamID]bool{}
	for _, g := range s.groups {
		for _, c := range g.consumers {
			for _, p := range c.pending {
				if s.last.less(p.id) || p.id.zero() {
					return unsupported("group %q has a pending entry %s outside the stream's range (last ID %s)", g.name, p.id, s.last)
				}
				if !live[p.id] {
					gone[p.id] = true
				}
			}
		}
	}
	if n := len(s.entries); n > 0 && s.last.less(s.entries[n-1].id) {
		return unsupported("its last ID %s is below its newest entry %s", s.last, s.entries[n-1].id)
	}
	if err := s.supportedBy(caps); err != nil {
		return err
	}

	// Newer servers cap a group's entries-read at the stream's entries-added, so that is
	// set before the groups are created. It may never be below the current length.
	setID := func(added uint64) []any {
		cmd := []any{"XSETID", key, s.last.String()}
		if caps.streamCounters {
			cmd = append(cmd, "ENTRIESADDED", added)
		}
		return cmd
	}
	if len(gone) > 0 {
		ids := make([]streamID, 0, len(gone))
		for id := range gone {
			ids = append(ids, id)
		}
		slices.SortFunc(ids, func(a, b streamID) int {
			switch {
			case a.less(b):
				return -1
			case b.less(a):
				return 1
			}
			return 0
		})
		for _, id := range ids {
			w.add("XADD", key, id.String(), "", "")
		}
		w.add(setID(max(s.entriesAdded, uint64(len(ids))))...)
		w.addGroups(key, s, caps)
		w.addPending(key, s, func(id streamID) bool { return gone[id] })
		w.add("XTRIM", key, "MAXLEN", 0)
		w.add("XSETID", key, "0-0") // so the real entries may have lower IDs
	}
	for _, e := range s.entries {
		cmd := make([]any, 0, 3+len(e.fields))
		cmd = append(cmd, "XADD", key, e.id.String())
		for _, f := range e.fields {
			cmd = append(cmd, f)
		}
		w.add(cmd...)
	}
	if len(s.entries) == 0 && len(gone) == 0 {
		// Only adding an entry creates the key: add one and trim it in the same command.
		w.add("XADD", key, "MAXLEN", 0, "0-1", "", "")
	}
	final := setID(s.entriesAdded)
	if caps.streamCounters && !s.maxDeleted.zero() { // 0-0 is the default and cannot be set
		final = append(final, "MAXDELETEDID", s.maxDeleted.String())
	}
	w.add(final...)
	if len(gone) == 0 {
		w.addGroups(key, s, caps)
	}
	w.addPending(key, s, func(id streamID) bool { return live[id] })
	return nil
}

// addGroups creates the groups at their positions, and the consumers that have nothing
// pending (claiming creates the others).
func (w *keyWrite) addGroups(key string, s *streamValue, caps commandCaps) {
	for _, g := range s.groups {
		cmd := []any{"XGROUP", "CREATE", key, g.name, g.last.String()}
		if caps.streamCounters {
			cmd = append(cmd, "ENTRIESREAD", g.entriesRead)
		}
		w.add(cmd...)
		for _, c := range g.consumers {
			if len(c.pending) == 0 {
				w.add("XGROUP", "CREATECONSUMER", key, g.name, c.name)
			}
		}
	}
}

// addPending gives the consumers those of their pending entries that want accepts, with
// their delivery times and counts.
func (w *keyWrite) addPending(key string, s *streamValue, want func(streamID) bool) {
	type delivery struct {
		time  int64
		count uint64
	}
	for _, g := range s.groups {
		for _, c := range g.consumers {
			ids := map[delivery][][]byte{}
			var order []delivery
			for _, p := range c.pending {
				if !want(p.id) {
					continue
				}
				d := delivery{p.deliveryTime, p.deliveries}
				if ids[d] == nil {
					order = append(order, d)
				}
				ids[d] = append(ids[d], []byte(p.id.String()))
			}
			for _, d := range order {
				for chunk := range slices.Chunk(ids[d], maxCommandItems) {
					cmd := []any{"XCLAIM", key, g.name, c.name, 0}
					for _, id := range chunk {
						cmd = append(cmd, id)
					}
					w.add(append(cmd, "TIME", d.time, "RETRYCOUNT", d.count, "FORCE", "JUSTID")...)
				}
			}
		}
	}
}

// supportedBy says whether the target's stream commands can hold all of s.
func (s *streamValue) supportedBy(caps commandCaps) error {
	if !caps.streams {
		return unsupported("it is a stream, and the target does not offer (or permit) all of XADD, XTRIM, XSETID, XGROUP and XCLAIM")
	}
	if s.entriesAdded < uint64(len(s.entries)) || s.last.less(s.maxDeleted) || s.entriesAdded > math.MaxInt64 {
		return unsupported("its counters contradict its entries")
	}
	if !caps.streamCounters {
		if s.entriesAdded != uint64(len(s.entries)) || !s.maxDeleted.zero() {
			return unsupported("the stream's entries-added / max-deleted-entry-id counters need Redis 7.0 or later on the target")
		}
		// Nothing was ever deleted, so a group's entries-read counter only repeats how many
		// entries it has passed (or is -1, "not known"): nothing is lost without it. Any
		// other value is.
		for _, g := range s.groups {
			passed := sort.Search(len(s.entries), func(i int) bool { return g.last.less(s.entries[i].id) })
			if g.entriesRead != -1 && g.entriesRead != int64(passed) {
				return unsupported("group %q's entries-read counter needs Redis 7.0 or later on the target", g.name)
			}
		}
	}
	if !caps.createConsumer {
		for _, g := range s.groups {
			for _, c := range g.consumers {
				if len(c.pending) == 0 {
					return unsupported("group %q's consumer %q has nothing pending, and creating it needs XGROUP CREATECONSUMER (Redis 6.2 or later)", g.name, c.name)
				}
			}
		}
	}
	for _, g := range s.groups {
		if g.entriesRead < -1 {
			return unsupported("group %q's entries-read counter is out of range", g.name)
		}
	}
	return nil
}
