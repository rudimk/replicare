package redis

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc64"
	"math"
	"strconv"
)

// This file reads a DUMP payload into the key's logical value, so a target that refuses
// RESTORE can still be written with ordinary commands (rebuild.go). Every byte string is
// taken out of the payload as it is; nothing is converted, trimmed or repaired.
//
// A payload is `type byte | RDB-encoded value | RDB version (2) | CRC64 (8)`. The type
// byte fixes the layout. One we do not know is refused, and so is a payload that is not
// consumed exactly to its last byte: a layout we misread must never become data.

// RDB type bytes. 22 and up mean different things on Redis and Valkey (rdbValkeyMin).
const (
	rdbString           = 0
	rdbList             = 1
	rdbSet              = 2
	rdbZSet             = 3 // scores as text
	rdbHash             = 4
	rdbZSet2            = 5 // scores as binary doubles
	rdbModulePreGA      = 6
	rdbModule2          = 7
	rdbListZiplist      = 10
	rdbSetIntset        = 11
	rdbZSetZiplist      = 12
	rdbHashZiplist      = 13
	rdbListQuicklist    = 14
	rdbStream           = 15
	rdbHashListpack     = 16
	rdbZSetListpack     = 17
	rdbListQuicklist2   = 18
	rdbStream2          = 19 // + first ID, max deleted ID, entries added, group entries read
	rdbSetListpack      = 20
	rdbStream3          = 21 // + consumer active time
	rdbValkeyHash2      = 22 // Valkey 9: fields with an expiry
	rdbHashMetadata     = 24 // Redis 7.4: fields with an expiry
	rdbHashListpackEx   = 25 // Redis 7.4: the same, small hash
	rdbStream4          = 26 // Redis 8.6: + idempotent producers
	rdbStream5          = 27 // Redis 8.8: + released (XNACK) entries
	rdbValkeyMin        = 80 // RDB versions from here on are Valkey's own
	dumpFooter          = 10
	quicklistPlain      = 1
	quicklistPacked     = 2
	streamItemDeleted   = 1
	streamItemSame      = 2
	idmpDefaultDuration = 100
	idmpDefaultMaxSize  = 100
)

// valueKind is the logical type of a decoded key.
type valueKind string

const (
	kindString valueKind = "string"
	kindList   valueKind = "list"
	kindSet    valueKind = "set"
	kindZSet   valueKind = "zset"
	kindHash   valueKind = "hash"
	kindStream valueKind = "stream"
)

// keyValue is one decoded key. items holds a list's or set's members, a hash's
// field/value pairs, or a zset's member/score pairs (the score as text that reads back
// to the same double). fieldExpiry holds, per hash field, its absolute expiry in unix ms
// (0 = none); nil when no field has one.
type keyValue struct {
	kind        valueKind
	str         []byte
	items       [][]byte
	fieldExpiry []int64
	stream      *streamValue
}

type streamID struct{ ms, seq uint64 }

func (a streamID) less(b streamID) bool { return a.ms < b.ms || (a.ms == b.ms && a.seq < b.seq) }
func (a streamID) zero() bool           { return a == streamID{} }
func (a streamID) String() string {
	return strconv.FormatUint(a.ms, 10) + "-" + strconv.FormatUint(a.seq, 10)
}

type streamEntry struct {
	id     streamID
	fields [][]byte // field, value, field, value, … in stored order
}

type streamPending struct {
	id           streamID
	deliveryTime int64
	deliveries   uint64
}

type streamConsumer struct {
	name    []byte
	pending []streamPending
}

type streamGroup struct {
	name        []byte
	last        streamID
	entriesRead int64 // -1 = unknown
	consumers   []streamConsumer
}

type streamValue struct {
	entries      []streamEntry
	last         streamID
	maxDeleted   streamID
	entriesAdded uint64
	groups       []streamGroup
}

// errUnsupportedValue marks a key whose value the commands route cannot write. The
// message says why; the caller adds the key's name.
var errUnsupportedValue = errors.New("cannot be written without RESTORE")

func unsupported(format string, a ...any) error {
	return fmt.Errorf("%w: %s", errUnsupportedValue, fmt.Sprintf(format, a...))
}

func corrupt(format string, a ...any) error {
	return fmt.Errorf("unreadable DUMP payload: %s", fmt.Sprintf(format, a...))
}

// crcTable is CRC-64/Jones (reflected), the DUMP footer's checksum.
var crcTable = crc64.MakeTable(0x95ac9329ac4bc9b5)

// dumpCRC is Redis's crc64: start value 0 and no final inversion, where Go's inverts both.
func dumpCRC(b []byte) uint64 { return ^crc64.Update(^uint64(0), crcTable, b) }

// decodeDump reads a DUMP payload.
func decodeDump(payload []byte) (*keyValue, error) {
	if len(payload) < dumpFooter+1 {
		return nil, corrupt("%d bytes is too short", len(payload))
	}
	foot := payload[len(payload)-dumpFooter:]
	version := int(binary.LittleEndian.Uint16(foot))
	// A zero checksum means the source runs with checksums off (rdbchecksum no).
	if sum := binary.LittleEndian.Uint64(foot[2:]); sum != 0 && sum != dumpCRC(payload[:len(payload)-8]) {
		return nil, corrupt("the checksum does not match")
	}
	r := &rdbReader{b: payload[1 : len(payload)-dumpFooter]}
	v, err := r.value(payload[0], version)
	if err != nil {
		return nil, err
	}
	if len(r.b) != 0 {
		return nil, corrupt("%d bytes left over after the value (type %d, RDB version %d)", len(r.b), payload[0], version)
	}
	if v.kind != kindString && v.kind != kindStream && len(v.items) == 0 {
		return nil, corrupt("empty %s", v.kind)
	}
	return v, nil
}

// rdbReader consumes an RDB-encoded value. Strings it returns point into the payload
// wherever they are stored uncompressed, so decoding does not copy the value.
type rdbReader struct{ b []byte }

func (r *rdbReader) value(typ byte, version int) (*keyValue, error) {
	valkey := version >= rdbValkeyMin
	switch {
	case typ == rdbString:
		s, err := r.str()
		return &keyValue{kind: kindString, str: s}, err
	case typ == rdbList:
		return r.strings(kindList, 1)
	case typ == rdbSet:
		return r.strings(kindSet, 1)
	case typ == rdbHash:
		return r.strings(kindHash, 2)
	case typ == rdbZSet || typ == rdbZSet2:
		return r.zset(typ == rdbZSet2)
	case typ == rdbListZiplist:
		return r.packed(kindList, readZiplist)
	case typ == rdbHashZiplist:
		return r.packed(kindHash, readZiplist)
	case typ == rdbZSetZiplist:
		return r.packed(kindZSet, readZiplist)
	case typ == rdbHashListpack:
		return r.packed(kindHash, readListpack)
	case typ == rdbZSetListpack:
		return r.packed(kindZSet, readListpack)
	case typ == rdbSetListpack:
		return r.packed(kindSet, readListpack)
	case typ == rdbSetIntset:
		return r.packed(kindSet, readIntset)
	case typ == rdbListQuicklist || typ == rdbListQuicklist2:
		return r.quicklist(typ == rdbListQuicklist2)
	case typ == rdbStream || typ == rdbStream2 || typ == rdbStream3,
		!valkey && (typ == rdbStream4 || typ == rdbStream5):
		return r.stream(typ)
	case valkey && typ == rdbValkeyHash2:
		return r.hashValkey()
	case !valkey && typ == rdbHashMetadata:
		return r.hashMetadata()
	case !valkey && typ == rdbHashListpackEx:
		return r.hashListpackEx()
	case typ == rdbModulePreGA || typ == rdbModule2:
		return nil, unsupported("it is a module type%s, which only that module's own payload can recreate", r.moduleName())
	default:
		return nil, unsupported("its data type (type %d, RDB version %d) is one replicare does not know how to rebuild", typ, version)
	}
}

// moduleName is the module type's name, from the module ID that opens the value: nine
// 6-bit characters above a 10-bit encoding version. Empty when it cannot be read.
func (r *rdbReader) moduleName() string {
	const chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	id, err := r.length()
	if err != nil {
		return ""
	}
	name := make([]byte, 9)
	id >>= 10
	for i := 8; i >= 0; i-- {
		name[i] = chars[id&63]
		id >>= 6
	}
	return " (" + string(name) + ")"
}

func (r *rdbReader) take(n uint64) ([]byte, error) {
	if n > uint64(len(r.b)) {
		return nil, corrupt("it ends early")
	}
	out := r.b[:n:n]
	r.b = r.b[n:]
	return out, nil
}

func (r *rdbReader) byte() (byte, error) {
	b, err := r.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

// lengthOrEncoding reads a length; encoded says it is a string encoding number instead.
func (r *rdbReader) lengthOrEncoding() (n uint64, encoded bool, err error) {
	b, err := r.byte()
	if err != nil {
		return 0, false, err
	}
	switch b >> 6 {
	case 0:
		return uint64(b & 0x3f), false, nil
	case 1:
		lo, err := r.byte()
		return uint64(b&0x3f)<<8 | uint64(lo), false, err
	case 3:
		return uint64(b & 0x3f), true, nil
	}
	switch b {
	case 0x80:
		p, err := r.take(4)
		if err != nil {
			return 0, false, err
		}
		return uint64(binary.BigEndian.Uint32(p)), false, nil
	case 0x81:
		p, err := r.take(8)
		if err != nil {
			return 0, false, err
		}
		return binary.BigEndian.Uint64(p), false, nil
	}
	return 0, false, corrupt("unknown length encoding %#x", b)
}

func (r *rdbReader) length() (uint64, error) {
	n, encoded, err := r.lengthOrEncoding()
	if err == nil && encoded {
		return 0, corrupt("a string where a length belongs")
	}
	return n, err
}

func (r *rdbReader) str() ([]byte, error) {
	n, encoded, err := r.lengthOrEncoding()
	if err != nil {
		return nil, err
	}
	if !encoded {
		return r.take(n)
	}
	switch n {
	case 0, 1, 2: // an integer in 1, 2 or 4 bytes
		p, err := r.take(1 << n)
		if err != nil {
			return nil, err
		}
		return strconv.AppendInt(nil, littleInt(p), 10), nil
	case 3:
		clen, err := r.length()
		if err != nil {
			return nil, err
		}
		size, err := r.length()
		if err != nil {
			return nil, err
		}
		p, err := r.take(clen)
		if err != nil {
			return nil, err
		}
		return lzfDecompress(p, size)
	}
	return nil, corrupt("unknown string encoding %d", n)
}

func (r *rdbReader) millis() (int64, error) {
	p, err := r.take(8)
	if err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(p)), nil
}

func (r *rdbReader) rawID() (streamID, error) {
	p, err := r.take(16)
	if err != nil {
		return streamID{}, err
	}
	return streamID{binary.BigEndian.Uint64(p), binary.BigEndian.Uint64(p[8:])}, nil
}

func (r *rdbReader) lengthID() (streamID, error) {
	ms, err := r.length()
	if err != nil {
		return streamID{}, err
	}
	seq, err := r.length()
	return streamID{ms, seq}, err
}

// strings reads a count, then per strings for each.
func (r *rdbReader) strings(kind valueKind, per uint64) (*keyValue, error) {
	n, err := r.length()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.b)) { // every string takes at least a byte
		return nil, corrupt("impossible element count %d", n)
	}
	v := &keyValue{kind: kind, items: make([][]byte, 0, n*per)}
	for i := uint64(0); i < n*per; i++ {
		s, err := r.str()
		if err != nil {
			return nil, err
		}
		v.items = append(v.items, s)
	}
	return v, nil
}

func (r *rdbReader) zset(binaryScores bool) (*keyValue, error) {
	n, err := r.length()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.b)) {
		return nil, corrupt("impossible element count %d", n)
	}
	v := &keyValue{kind: kindZSet, items: make([][]byte, 0, 2*n)}
	for i := uint64(0); i < n; i++ {
		member, err := r.str()
		if err != nil {
			return nil, err
		}
		score, err := r.score(binaryScores)
		if err != nil {
			return nil, err
		}
		v.items = append(v.items, member, score)
	}
	return v, nil
}

// score returns a sorted-set score as text that parses back to exactly the same double.
func (r *rdbReader) score(binaryScores bool) ([]byte, error) {
	if binaryScores {
		p, err := r.take(8)
		if err != nil {
			return nil, err
		}
		f := math.Float64frombits(binary.LittleEndian.Uint64(p))
		if math.IsNaN(f) {
			return nil, corrupt("a sorted-set score is not a number")
		}
		if math.IsInf(f, 0) {
			if f > 0 {
				return []byte("+inf"), nil
			}
			return []byte("-inf"), nil
		}
		return strconv.AppendFloat(nil, f, 'g', -1, 64), nil
	}
	n, err := r.byte()
	if err != nil {
		return nil, err
	}
	switch n {
	case 253:
		return nil, corrupt("a sorted-set score is not a number")
	case 254:
		return []byte("+inf"), nil
	case 255:
		return []byte("-inf"), nil
	}
	return r.take(uint64(n))
}

// packed reads a value stored as one packed blob.
func (r *rdbReader) packed(kind valueKind, read func([]byte) ([][]byte, error)) (*keyValue, error) {
	blob, err := r.str()
	if err != nil {
		return nil, err
	}
	items, err := read(blob)
	if err != nil {
		return nil, err
	}
	if (kind == kindHash || kind == kindZSet) && len(items)%2 != 0 {
		return nil, corrupt("a %s with an odd number of items", kind)
	}
	return &keyValue{kind: kind, items: items}, nil
}

func (r *rdbReader) quicklist(v2 bool) (*keyValue, error) {
	n, err := r.length()
	if err != nil {
		return nil, err
	}
	v := &keyValue{kind: kindList}
	for ; n > 0; n-- {
		container := uint64(quicklistPacked)
		if v2 {
			if container, err = r.length(); err != nil {
				return nil, err
			}
		}
		blob, err := r.str()
		if err != nil {
			return nil, err
		}
		var items [][]byte
		switch {
		case container == quicklistPlain:
			items = [][]byte{blob}
		case container != quicklistPacked:
			return nil, corrupt("unknown list node kind %d", container)
		case v2:
			items, err = readListpack(blob)
		default:
			items, err = readZiplist(blob)
		}
		if err != nil {
			return nil, err
		}
		v.items = append(v.items, items...)
	}
	return v, nil
}

// addField appends one hash field, its value and its expiry (0 = none).
func (v *keyValue) addField(field, value []byte, expiry int64) {
	v.items = append(v.items, field, value)
	v.fieldExpiry = append(v.fieldExpiry, expiry)
}

// hashMetadata reads a large Redis 7.4+ hash: the soonest expiry, then per field an
// offset from it (0 = no expiry, else 1 + the distance), the field and the value.
func (r *rdbReader) hashMetadata() (*keyValue, error) {
	soonest, err := r.millis()
	if err != nil {
		return nil, err
	}
	n, err := r.length()
	if err != nil {
		return nil, err
	}
	v := &keyValue{kind: kindHash}
	for ; n > 0; n-- {
		off, err := r.length()
		if err != nil {
			return nil, err
		}
		field, err := r.str()
		if err != nil {
			return nil, err
		}
		value, err := r.str()
		if err != nil {
			return nil, err
		}
		expiry := int64(0)
		if off != 0 {
			expiry = soonest + int64(off) - 1
		}
		v.addField(field, value, expiry)
	}
	return v, nil
}

// hashListpackEx reads a small Redis 7.4+ hash: field, value, absolute expiry triples.
func (r *rdbReader) hashListpackEx() (*keyValue, error) {
	if _, err := r.millis(); err != nil { // the soonest expiry, repeated in the triples
		return nil, err
	}
	blob, err := r.str()
	if err != nil {
		return nil, err
	}
	items, err := readListpack(blob)
	if err != nil {
		return nil, err
	}
	if len(items)%3 != 0 {
		return nil, corrupt("a hash with incomplete fields")
	}
	v := &keyValue{kind: kindHash}
	for i := 0; i < len(items); i += 3 {
		expiry, err := strconv.ParseInt(string(items[i+2]), 10, 64)
		if err != nil {
			return nil, corrupt("a field expiry is not a number")
		}
		v.addField(items[i], items[i+1], expiry)
	}
	return v, nil
}

// hashValkey reads a Valkey 9 hash with field expiries: field, value, absolute expiry
// (-1 = none).
func (r *rdbReader) hashValkey() (*keyValue, error) {
	n, err := r.length()
	if err != nil {
		return nil, err
	}
	v := &keyValue{kind: kindHash}
	for ; n > 0; n-- {
		field, err := r.str()
		if err != nil {
			return nil, err
		}
		value, err := r.str()
		if err != nil {
			return nil, err
		}
		expiry, err := r.millis()
		if err != nil {
			return nil, err
		}
		v.addField(field, value, max(expiry, 0))
	}
	return v, nil
}

func (r *rdbReader) stream(typ byte) (*keyValue, error) {
	s := &streamValue{}
	nodes, err := r.length()
	if err != nil {
		return nil, err
	}
	for ; nodes > 0; nodes-- {
		key, err := r.str()
		if err != nil {
			return nil, err
		}
		if len(key) != 16 {
			return nil, corrupt("a stream node key of %d bytes", len(key))
		}
		master := streamID{binary.BigEndian.Uint64(key), binary.BigEndian.Uint64(key[8:])}
		blob, err := r.str()
		if err != nil {
			return nil, err
		}
		if s.entries, err = readStreamNode(blob, master, s.entries); err != nil {
			return nil, err
		}
	}
	for i := 1; i < len(s.entries); i++ {
		if !s.entries[i-1].id.less(s.entries[i].id) {
			return nil, corrupt("stream entries out of order")
		}
	}
	length, err := r.length()
	if err != nil {
		return nil, err
	}
	if length != uint64(len(s.entries)) {
		return nil, corrupt("the stream says %d entries and holds %d", length, len(s.entries))
	}
	if s.last, err = r.lengthID(); err != nil {
		return nil, err
	}
	s.entriesAdded = length // what a server assumes for a payload without the counters
	if typ >= rdbStream2 {
		if _, err := r.lengthID(); err != nil { // first ID: follows from the entries
			return nil, err
		}
		if s.maxDeleted, err = r.lengthID(); err != nil {
			return nil, err
		}
		if s.entriesAdded, err = r.length(); err != nil {
			return nil, err
		}
	}
	groups, err := r.length()
	if err != nil {
		return nil, err
	}
	for ; groups > 0; groups-- {
		g, err := r.streamGroup(typ, s)
		if err != nil {
			return nil, err
		}
		s.groups = append(s.groups, g)
	}
	if typ >= rdbStream4 {
		if err := r.streamIdempotence(); err != nil {
			return nil, err
		}
	}
	return &keyValue{kind: kindStream, stream: s}, nil
}

func (r *rdbReader) streamGroup(typ byte, s *streamValue) (streamGroup, error) {
	var g streamGroup
	var err error
	if g.name, err = r.str(); err != nil {
		return g, err
	}
	if g.last, err = r.lengthID(); err != nil {
		return g, err
	}
	if typ >= rdbStream2 {
		n, err := r.length()
		if err != nil {
			return g, err
		}
		g.entriesRead = int64(n)
	} else {
		g.entriesRead = s.estimateEntriesRead(g.last)
	}
	n, err := r.length()
	if err != nil {
		return g, err
	}
	pending := map[streamID]streamPending{}
	for ; n > 0; n-- {
		p := streamPending{}
		if p.id, err = r.rawID(); err != nil {
			return g, err
		}
		if p.deliveryTime, err = r.millis(); err != nil {
			return g, err
		}
		if p.deliveries, err = r.length(); err != nil {
			return g, err
		}
		pending[p.id] = p
	}
	if n, err = r.length(); err != nil {
		return g, err
	}
	for ; n > 0; n-- {
		c := streamConsumer{}
		if c.name, err = r.str(); err != nil {
			return g, err
		}
		if _, err = r.millis(); err != nil { // seen time: no command can set it
			return g, err
		}
		if typ >= rdbStream3 {
			if _, err = r.millis(); err != nil { // active time: likewise
				return g, err
			}
		}
		owned, err := r.length()
		if err != nil {
			return g, err
		}
		for ; owned > 0; owned-- {
			id, err := r.rawID()
			if err != nil {
				return g, err
			}
			p, ok := pending[id]
			if !ok {
				return g, corrupt("consumer %q owns %s, which is not pending in its group", c.name, id)
			}
			delete(pending, id)
			c.pending = append(c.pending, p)
		}
		g.consumers = append(g.consumers, c)
	}
	if typ >= rdbStream5 {
		if n, err = r.length(); err != nil {
			return g, err
		}
		if n > 0 {
			return g, unsupported("consumer group %q holds %d released (XNACK) entries, which no command can recreate", g.name, n)
		}
	}
	if len(pending) > 0 {
		return g, corrupt("%d pending entries of group %q have no consumer", len(pending), g.name)
	}
	return g, nil
}

// streamIdempotence reads a stream's idempotent-producer state (Redis 8.6+). Unused and
// at its defaults there is nothing to carry over; otherwise the key is refused, since a
// target without it would accept messages the source would have dropped as duplicates.
func (r *rdbReader) streamIdempotence() error {
	var vals [3]uint64 // window (s), max entries, producers
	for i := range vals {
		n, err := r.length()
		if err != nil {
			return err
		}
		vals[i] = n
	}
	refuse := unsupported("the stream uses idempotent producers, whose record of messages already seen no command can recreate")
	if vals[2] != 0 || vals[0] != idmpDefaultDuration || vals[1] != idmpDefaultMaxSize {
		return refuse
	}
	for i := 0; i < 2; i++ { // messages added with an idempotence ID, duplicates dropped
		n, err := r.length()
		if err != nil {
			return err
		}
		if n != 0 {
			return refuse
		}
	}
	return nil
}

// estimateEntriesRead is what a server sets as a group's entries-read counter when it
// loads a stream saved before Redis 7.0, which had no such counter (-1 = unknown).
func (s *streamValue) estimateEntriesRead(id streamID) int64 {
	n, added := uint64(len(s.entries)), s.entriesAdded
	switch {
	case added == 0:
		return 0
	case n == 0 && !s.last.less(id), id == s.last:
		return int64(added)
	case !id.zero() && id.less(s.maxDeleted), s.last.less(id), n == 0:
		return -1
	}
	first := s.entries[0].id
	if s.maxDeleted.zero() || s.maxDeleted.less(first) {
		if id.less(first) {
			return int64(added - n)
		}
		if id == first {
			return int64(added - n + 1)
		}
	}
	return -1
}

// readStreamNode appends a stream node's live entries to out. A node is a listpack: a
// master entry (live count, deleted count, field names, 0), then per entry its flags, its
// ID relative to the master's, its fields (or only values, when the names are the
// master's) and a back count.
func readStreamNode(blob []byte, master streamID, out []streamEntry) ([]streamEntry, error) {
	items, err := readListpack(blob)
	if err != nil {
		return nil, err
	}
	pos := 0
	next := func() ([]byte, error) {
		if pos >= len(items) {
			return nil, corrupt("a stream node ends early")
		}
		pos++
		return items[pos-1], nil
	}
	num := func() (int64, error) {
		b, err := next()
		if err != nil {
			return 0, err
		}
		n, err := strconv.ParseInt(string(b), 10, 64)
		if err != nil {
			return 0, corrupt("a stream node holds text where a number belongs")
		}
		return n, nil
	}
	take := func(n int64) ([][]byte, error) {
		if n < 0 || n > int64(len(items)-pos) {
			return nil, corrupt("a stream node ends early")
		}
		pos += int(n)
		return items[pos-int(n) : pos], nil
	}
	live, err := num()
	if err != nil {
		return nil, err
	}
	if _, err := num(); err != nil { // deleted count
		return nil, err
	}
	n, err := num()
	if err != nil {
		return nil, err
	}
	names, err := take(n)
	if err != nil {
		return nil, err
	}
	if _, err := num(); err != nil { // terminator
		return nil, err
	}
	for pos < len(items) {
		flags, err := num()
		if err != nil {
			return nil, err
		}
		ms, err := num()
		if err != nil {
			return nil, err
		}
		seq, err := num()
		if err != nil {
			return nil, err
		}
		e := streamEntry{id: streamID{master.ms + uint64(ms), master.seq + uint64(seq)}}
		if flags&streamItemSame != 0 {
			values, err := take(int64(len(names)))
			if err != nil {
				return nil, err
			}
			e.fields = make([][]byte, 0, 2*len(names))
			for i, name := range names {
				e.fields = append(e.fields, name, values[i])
			}
		} else {
			n, err := num()
			if err != nil {
				return nil, err
			}
			if n < 0 || n > int64(len(items)) {
				return nil, corrupt("a stream entry with %d fields", n)
			}
			if e.fields, err = take(2 * n); err != nil {
				return nil, err
			}
		}
		if _, err := num(); err != nil { // back count
			return nil, err
		}
		if flags&streamItemDeleted == 0 {
			out = append(out, e)
			live--
		}
	}
	if live != 0 {
		return nil, corrupt("a stream node's entry count is wrong")
	}
	return out, nil
}

// littleInt reads a signed little-endian integer of 1 to 8 bytes.
func littleInt(p []byte) int64 {
	var u uint64
	for i, b := range p {
		u |= uint64(b) << (8 * i)
	}
	shift := 64 - 8*len(p)
	return int64(u<<shift) >> shift
}

// readListpack returns a listpack's elements; integers come back as their decimal text,
// which is how the server itself returns them.
func readListpack(b []byte) ([][]byte, error) {
	if len(b) < 7 || uint64(binary.LittleEndian.Uint32(b)) != uint64(len(b)) || b[len(b)-1] != 0xff {
		return nil, corrupt("a malformed listpack")
	}
	count := int(binary.LittleEndian.Uint16(b[4:]))
	out := make([][]byte, 0, min(count, len(b)))
	r := rdbReader{b: b[6 : len(b)-1]}
	for len(r.b) > 0 {
		c := r.b[0]
		var head, body int // encoding bytes, string bytes after them
		isInt := false
		var val int64
		switch {
		case c&0x80 == 0:
			head, isInt, val = 1, true, int64(c)
		case c&0xc0 == 0x80:
			head, body = 1, int(c&0x3f)
		case c&0xe0 == 0xc0:
			head, isInt = 2, true
		case c&0xf0 == 0xe0:
			head = 2
		case c == 0xf0:
			head = 5
		case c == 0xf1:
			head, isInt = 3, true
		case c == 0xf2:
			head, isInt = 4, true
		case c == 0xf3:
			head, isInt = 5, true
		case c == 0xf4:
			head, isInt = 9, true
		default:
			return nil, corrupt("unknown listpack encoding %#x", c)
		}
		h, err := r.take(uint64(head))
		if err != nil {
			return nil, err
		}
		switch {
		case isInt && head == 2: // 13 bits, big-endian, signed
			val = int64(uint64(h[0]&0x1f)<<8|uint64(h[1])) << 51 >> 51
		case isInt && head > 2:
			val = littleInt(h[1:])
		case !isInt && head == 2:
			body = int(h[0]&0x0f)<<8 | int(h[1])
		case !isInt && head == 5:
			body = int(binary.LittleEndian.Uint32(h[1:]))
		}
		s, err := r.take(uint64(body))
		if err != nil {
			return nil, err
		}
		if isInt {
			s = strconv.AppendInt(nil, val, 10)
		}
		if err := r.backLength(head + body); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	if count != 0xffff && count != len(out) {
		return nil, corrupt("a listpack says %d elements and holds %d", count, len(out))
	}
	return out, nil
}

// backLength consumes the length that follows a listpack element, 7 bits a byte, most
// significant first, and checks it against the element. Redis 8.8 to 8.10 wrote it one
// byte shorter than every other version at three boundary lengths; both forms are read.
func (r *rdbReader) backLength(n int) error {
	width := 5
	compact := width
	for i, limit := range []int{127, 16383, 2097151, 268435455} {
		if width == 5 && (n < limit || (i == 0 && n == limit)) {
			width = i + 1
		}
		if compact == 5 && n <= limit {
			compact = i + 1
		}
	}
	for _, w := range []int{width, compact} {
		if w > len(r.b) {
			continue
		}
		got, ok := 0, true
		for i := 0; i < w; i++ {
			got = got<<7 | int(r.b[i]&0x7f)
			ok = ok && (i == 0) == (r.b[i]&0x80 == 0)
		}
		if ok && got == n {
			r.b = r.b[w:]
			return nil
		}
	}
	return corrupt("a listpack element's length does not check out")
}

// readZiplist returns a ziplist's elements (Redis before 7.0).
func readZiplist(b []byte) ([][]byte, error) {
	if len(b) < 11 || uint64(binary.LittleEndian.Uint32(b)) != uint64(len(b)) || b[len(b)-1] != 0xff {
		return nil, corrupt("a malformed ziplist")
	}
	count := int(binary.LittleEndian.Uint16(b[8:]))
	out := make([][]byte, 0, min(count, len(b)))
	r := rdbReader{b: b[10 : len(b)-1]}
	prev := 0
	for len(r.b) > 0 {
		start := len(r.b)
		p, err := r.byte()
		if err != nil {
			return nil, err
		}
		before := int(p)
		if p == 0xfe {
			q, err := r.take(4)
			if err != nil {
				return nil, err
			}
			before = int(binary.LittleEndian.Uint32(q))
		}
		if before != prev {
			return nil, corrupt("a ziplist element's length does not check out")
		}
		c, err := r.byte()
		if err != nil {
			return nil, err
		}
		var s []byte
		size := -1 // of an integer
		switch {
		case c>>6 == 0:
			s, err = r.take(uint64(c & 0x3f))
		case c>>6 == 1:
			var lo byte
			if lo, err = r.byte(); err == nil {
				s, err = r.take(uint64(c&0x3f)<<8 | uint64(lo))
			}
		case c == 0x80:
			var q []byte
			if q, err = r.take(4); err == nil {
				s, err = r.take(uint64(binary.BigEndian.Uint32(q)))
			}
		case c == 0xc0:
			size = 2
		case c == 0xd0:
			size = 4
		case c == 0xe0:
			size = 8
		case c == 0xf0:
			size = 3
		case c == 0xfe:
			size = 1
		case c >= 0xf1 && c <= 0xfd:
			s = strconv.AppendInt(nil, int64(c&0x0f)-1, 10)
		default:
			return nil, corrupt("unknown ziplist encoding %#x", c)
		}
		if err == nil && size > 0 {
			var q []byte
			if q, err = r.take(uint64(size)); err == nil {
				s = strconv.AppendInt(nil, littleInt(q), 10)
			}
		}
		if err != nil {
			return nil, err
		}
		out = append(out, s)
		prev = start - len(r.b)
	}
	if count != 0xffff && count != len(out) {
		return nil, corrupt("a ziplist says %d elements and holds %d", count, len(out))
	}
	return out, nil
}

// readIntset returns an all-integer set's members.
func readIntset(b []byte) ([][]byte, error) {
	if len(b) < 8 {
		return nil, corrupt("a malformed integer set")
	}
	size, n := uint64(binary.LittleEndian.Uint32(b)), uint64(binary.LittleEndian.Uint32(b[4:]))
	if (size != 2 && size != 4 && size != 8) || size*n != uint64(len(b)-8) {
		return nil, corrupt("a malformed integer set")
	}
	out := make([][]byte, 0, n)
	for p := b[8:]; len(p) > 0; p = p[size:] {
		out = append(out, strconv.AppendInt(nil, littleInt(p[:size]), 10))
	}
	return out, nil
}

// lzfDecompress expands an LZF-compressed string to exactly size bytes.
func lzfDecompress(in []byte, size uint64) ([]byte, error) {
	// Three bytes expand to at most 264, so a larger claim is not worth allocating for.
	if size > uint64(len(in))*264 {
		return nil, corrupt("impossible size for a compressed string")
	}
	out := make([]byte, 0, size)
	for i := 0; i < len(in); {
		c := int(in[i])
		i++
		if c < 32 { // c+1 literal bytes
			if i+c+1 > len(in) {
				return nil, corrupt("a compressed string ends early")
			}
			out = append(out, in[i:i+c+1]...)
			i += c + 1
			continue
		}
		n := c >> 5
		if n == 7 {
			if i >= len(in) {
				return nil, corrupt("a compressed string ends early")
			}
			n += int(in[i])
			i++
		}
		if i >= len(in) {
			return nil, corrupt("a compressed string ends early")
		}
		from := len(out) - (c&0x1f)<<8 - int(in[i]) - 1
		i++
		if from < 0 || uint64(len(out)+n+2) > size {
			return nil, corrupt("a compressed string does not check out")
		}
		for k := 0; k < n+2; k++ { // may overlap what it writes, so byte by byte
			out = append(out, out[from+k])
		}
	}
	if uint64(len(out)) != size {
		return nil, corrupt("a compressed string has the wrong size")
	}
	return out, nil
}
