package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestDoctorUsage(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run([]string{"doctor"}, &out, &errb); code != 2 || !strings.Contains(errb.String(), "usage: replicare doctor") {
		t.Fatalf("no config: exit %d, stderr %q; want 2 and usage", code, errb.String())
	}
	errb.Reset()
	if code := run([]string{"doctor", "c.yml", "--watch", "soon"}, &out, &errb); code != 2 || !strings.Contains(errb.String(), "invalid --watch") {
		t.Fatalf("bad --watch: exit %d, stderr %q", code, errb.String())
	}
	errb.Reset()
	if code := run([]string{"doctor", "c.yml", "--sync"}, &out, &errb); code != 2 || !strings.Contains(errb.String(), "--sync needs a value") {
		t.Fatalf("--sync without value: exit %d, stderr %q", code, errb.String())
	}
}

func TestDoctorListedInUsage(t *testing.T) {
	var out, errb bytes.Buffer
	run([]string{"help"}, &out, &errb)
	if !strings.Contains(out.String(), "doctor <config>") {
		t.Fatalf("help should list the doctor command, got %q", out.String())
	}
}
