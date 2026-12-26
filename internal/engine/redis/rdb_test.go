package redis

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
)

// serverDump is a DUMP payload taken from a real server, in testdata/dumps.json: one per
// payload layout and shape of value, from Redis 5.0 to 8 and Valkey 7.2 to 9.
type serverDump struct {
	Server, Key string
	Dump        []byte
}

func serverDumps(t testing.TB) []serverDump {
	t.Helper()
	b, err := os.ReadFile("testdata/dumps.json")
	if err != nil {
		t.Fatal(err)
	}
	var out []serverDump
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func texts(items [][]byte) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = string(it)
	}
	return out
}

func pairs(items [][]byte) map[string]string {
	out := map[string]string{}
	for i := 0; i+1 < len(items); i += 2 {
		out[string(items[i])] = string(items[i+1])
	}
	return out
}

// TestDecodeServerDumps decodes every sample, and checks the ones whose value is written
// out here. That the rest decode to what the server holds is what the integration tests
// check, against live servers.
func TestDecodeServerDumps(t *testing.T) {
	want := map[string]any{
		"str:plain":           "hello",
		"str:empty":           "",
		"set:int16":           map[string]bool{"1": true, "-2": true, "300": true},
		"set:int32":           map[string]bool{"1": true, "-70000": true},
		"set:int":             map[string]bool{"1": true, "-2": true, "70000": true, "-5000000000": true},
		"set:packed":          map[string]bool{"a": true, "\x00\xff": true, "": true, "7": true, "007": true, "-0": true, "-70000": true},
		"hash:packed":         map[string]string{"f": "v", "\x00\xff": "\r\n", "": "", "n": "12345678901", "neg": "-129", "12": "40000", "s": strings.Repeat("s", 64)},
		"zset:packed":         map[string]string{"one": "1", "\x00\xff": "-1.5", "top": "inf", "bottom": "-inf", "tenth": "0.1", "": "3", "7": "1e+300", "-300": "40000"},
		"hash:packedfieldttl": map[string]string{"a": "1", "b": "2", "\x00\xff": "\r\n", "keep": "x"},
	}
	types := map[byte]bool{}
	for _, d := range serverDumps(t) {
		v, err := decodeDump(d.Dump)
		if err != nil {
			t.Errorf("%s %q (type %d): %v", d.Server, d.Key, d.Dump[0], err)
			continue
		}
		types[d.Dump[0]] = true
		if w, _ := rebuildKey(d.Key, v, 0, false, commandCaps{true, true, true, true}); len(w.cmds) == 0 {
			t.Errorf("%s %q: nothing to write", d.Server, d.Key)
		}
		exp, ok := want[d.Key]
		if !ok {
			continue
		}
		var got any
		switch v.kind {
		case kindString:
			got = string(v.str)
		case kindSet:
			m := map[string]bool{}
			for _, s := range texts(v.items) {
				m[s] = true
			}
			got = m
		case kindZSet, kindHash:
			m := pairs(v.items)
			for k := range m {
				if v.kind == kindZSet {
					m[k] = strings.TrimPrefix(m[k], "+")
				}
			}
			got = m
		}
		same := reflect.DeepEqual(got, exp) || v.kind == kindZSet && sameScores(got, exp)
		if !same {
			t.Errorf("%s %q (type %d):\n got %q\nwant %q", d.Server, d.Key, d.Dump[0], got, exp)
		}
		if d.Key == "hash:packedfieldttl" {
			with := 0
			for _, ms := range v.fieldExpiry {
				if ms > 0 {
					with++
				}
			}
			if with != 3 {
				t.Errorf("%s %q: %d fields with an expiry, want 3", d.Server, d.Key, with)
			}
		}
	}
	for _, typ := range []byte{0, 2, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 24, 25, 27} {
		if !types[typ] {
			t.Errorf("no sample of payload type %d", typ)
		}
	}
}

// sameScores compares scores as doubles: servers write the same one in different ways.
func sameScores(got, want any) bool {
	g, w := got.(map[string]string), want.(map[string]string)
	if len(g) != len(w) {
		return false
	}
	for k := range w {
		var a, b float64
		if _, err := fmt.Sscan(g[k], &a); err != nil {
			return false
		}
		if _, err := fmt.Sscan(w[k], &b); err != nil || a != b {
			return false
		}
	}
	return true
}

// seal appends a payload's footer.
func seal(version uint16, body ...byte) []byte {
	b := binary.LittleEndian.AppendUint16(append([]byte(nil), body...), version)
	return binary.LittleEndian.AppendUint64(b, dumpCRC(b))
}

func TestDumpCRC(t *testing.T) {
	if got := dumpCRC([]byte("123456789")); got != 0xe9c6d914c4b8d9ca {
		t.Errorf("crc = %x", got)
	}
}

// TestDecodeOldLayouts covers layouts none of the sampled servers write any more.
func TestDecodeOldLayouts(t *testing.T) {
	// A zset with text scores: a=1.5, b=+inf, c=-inf.
	v, err := decodeDump(seal(6, rdbZSet, 3, 1, 'a', 3, '1', '.', '5', 1, 'b', 254, 1, 'c', 255))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(texts(v.items), " "); got != "a 1.5 b +inf c -inf" {
		t.Errorf("zset = %q", got)
	}
	// A plain list, with an integer-encoded and a compressed element ("aaaaaaaaaa").
	v, err = decodeDump(seal(6, rdbList, 2, 0xc1, 0x18, 0xfc, 0xc3, 5, 10, 0, 'a', 0xe0, 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if got := texts(v.items); got[0] != "-1000" || got[1] != "aaaaaaaaaa" {
		t.Errorf("list = %q", got)
	}
}

// TestDecodeRefuses: what cannot be rebuilt says so, and a damaged payload is an error,
// never a value.
func TestDecodeRefuses(t *testing.T) {
	for name, tc := range map[string]struct {
		payload []byte
		say     string
		refuse  bool
	}{
		"module":           {seal(9, rdbModule2, 0x81, 0x4e, 0x2a, 0x57, 0x2a, 0x57, 0x2a, 0x54, 0x00, 0), "module type", true},
		"unknown type":     {seal(14, 28, 1, 1, 'a'), "type 28", true},
		"another's type":   {seal(12, rdbValkeyHash2, 1, 1, 'a', 1, 'b', 0, 0, 0, 0, 0, 0, 0, 0), "type 22", true},
		"bad checksum":     {append(seal(9, rdbString, 1, 'a')[:4], 9, 9, 9, 9, 9, 9, 9, 9), "checksum", false},
		"left over":        {seal(9, rdbString, 1, 'a', 'b'), "left over", false},
		"cut short":        {seal(9, rdbString, 5, 'a'), "ends early", false},
		"huge count":       {seal(9, rdbSet, 0x81, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff), "impossible", false},
		"huge string":      {seal(9, rdbString, 0xc3, 1, 0x80, 0xff, 0xff, 0xff, 0xff, 0), "impossible", false},
		"empty collection": {seal(9, rdbSet, 0), "empty", false},
		"nan score":        {seal(6, rdbZSet, 1, 1, 'a', 253), "not a number", false},
		"nothing":          {nil, "too short", false},
	} {
		_, err := decodeDump(tc.payload)
		if err == nil || !strings.Contains(err.Error(), tc.say) {
			t.Errorf("%s: %v, want %q", name, err, tc.say)
		}
		if errors.Is(err, errUnsupportedValue) != tc.refuse {
			t.Errorf("%s: unsupported = %v, want %v (%v)", name, !tc.refuse, tc.refuse, err)
		}
	}
}

// FuzzDecodeDump: no payload may crash the decoder or make it hand on a value that
// cannot be turned into commands.
func FuzzDecodeDump(f *testing.F) {
	for _, d := range serverDumps(f) {
		f.Add(d.Dump[:len(d.Dump)-8])
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		v, err := decodeDump(append(body[:len(body):len(body)], 0, 0, 0, 0, 0, 0, 0, 0)) // no checksum
		if err != nil {
			return
		}
		_, _ = rebuildKey("k", v, 1, false, commandCaps{true, true, true, true})
		_, _ = rebuildKey("k", v, 1, true, commandCaps{streams: true})
	})
}
