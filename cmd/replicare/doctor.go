package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/signal"
	"syscall"
	"time"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/observability/doctor"
	statepg "github.com/rudimk/replicare/internal/state/postgres"
)

// runDoctor implements
//
//	replicare doctor <config> [--sync <name>] [--watch <dur>] [--json]
//
// It answers "is replicare fine, and if data isn't arriving, why not?" for every enabled
// sync (or the one named), at the same time: whether a daemon runs it, capture on the
// source, the changes waiting for each target, when the last change was copied and
// whether that is unusual, whether the source is being written to right now (watched for
// --watch, 20s by default), sessions waiting for locks, connections and replication slots
// on each end, and the recent warnings. It only reads. Exit codes: 0 nothing wrong (or
// only warnings), 1 a problem found, 2 usage/config.
func runDoctor(args []string, stdout, stderr io.Writer) int {
	var cfgPath, only string
	asJSON := false
	watch := doctor.DefaultWatch
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "--json":
			asJSON = true
		case a == "--sync":
			if i+1 >= len(args) {
				fmt.Fprintln(stderr, "doctor: --sync needs a value")
				return 2
			}
			i++
			only = args[i]
		case a == "--watch":
			if i+1 >= len(args) {
				fmt.Fprintln(stderr, "doctor: --watch needs a duration (e.g. 20s, or 0 not to watch)")
				return 2
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil || d < 0 {
				fmt.Fprintf(stderr, "doctor: invalid --watch duration %q\n", args[i])
				return 2
			}
			watch = d
		case cfgPath == "":
			cfgPath = a
		default:
			fmt.Fprintf(stderr, "doctor: unexpected argument %q\n", a)
			return 2
		}
	}
	if cfgPath == "" {
		fmt.Fprintln(stderr, "usage: replicare doctor <config.yml> [--sync <name>] [--watch <dur>] [--json]")
		return 2
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "doctor: %v\n", err)
		return 2
	}
	if cfg.StateStore == nil {
		fmt.Fprintln(stderr, "doctor: no state_store configured")
		return 2
	}
	names := syncNames(cfg, only)
	if only != "" && !hasSync(cfg, only) {
		fmt.Fprintf(stderr, "doctor: sync %q is not in the config\n", only)
		return 2
	}
	if note := skippedNote(cfg, only); note != "" {
		fmt.Fprintf(stderr, "doctor: %s\n", note)
	}
	if len(names) == 0 {
		fmt.Fprintln(stderr, "doctor: no enabled syncs in config")
		return 0
	}

	// No limit on the whole command, only on each connect and read; Ctrl-C stops it.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store := statepg.New(cfg.StateStore.Conn.ConnConfig())
	openCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	err = store.Open(openCtx)
	cancel()
	var st doctor.Store
	if err != nil {
		fmt.Fprintf(stderr, "doctor: open state store: %v (carrying on with the databases)\n", err)
	} else {
		st = store
		defer func() { _ = store.Close(context.Background()) }()
	}

	opts := doctor.Options{Watch: watch, Timeout: connectTimeout,
		Progress: func(s string) { fmt.Fprintln(stderr, s) }}
	reports := doctor.Run(ctx, cfg, st, names, opts)
	if st == nil {
		for i := range reports {
			reports[i].Findings = append([]doctor.Finding{{Level: doctor.Problem, Area: "state store",
				Text: "cannot open the state store: " + err.Error()}}, reports[i].Findings...)
			reports[i].Verdict = doctor.Problem
		}
	}
	if ctx.Err() != nil {
		fmt.Fprintln(stderr, "doctor: interrupted")
		return 130
	}

	if asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(reports); err != nil {
			fmt.Fprintf(stderr, "doctor: %v\n", err)
			return 1
		}
	} else {
		doctor.Render(stdout, reports)
	}
	for _, r := range reports {
		if r.Verdict == doctor.Problem {
			return 1
		}
	}
	return 0
}

// hasSync reports whether the config has a sync of that name.
func hasSync(cfg *config.Config, name string) bool {
	for _, s := range cfg.Syncs {
		if s.Name == name {
			return true
		}
	}
	return false
}
