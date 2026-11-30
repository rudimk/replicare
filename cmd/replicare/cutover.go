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
	"github.com/rudimk/replicare/internal/cutover"
	"github.com/rudimk/replicare/internal/observability/doctor"
	statepg "github.com/rudimk/replicare/internal/state/postgres"
)

const cutoverUsage = "usage: replicare cutover check <config.yml> [--sync <name>] [--target <name>] [--watch <dur>] [--json]"

// runCutover implements
//
//	replicare cutover check <config> [--sync <name>] [--target <name>] [--watch <dur>] [--json]
//
// It says whether each target of every enabled sync (or the sync and target named) is
// ready to take over from the source, and what is left to do, each step with its
// command: every table streaming, no changes waiting, the source no longer written to
// (watched for --watch, 20s by default), every table matching the source, no checks
// waiting, the target's indexes all built again, the target's own triggers to switch
// back on, the counters ahead of the data, and the way back's capture. It only reads.
// Exit codes: 0 ready (steps may be left to do), 1 not ready, 2 usage/config.
func runCutover(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "check" {
		fmt.Fprintln(stderr, cutoverUsage)
		return 2
	}
	args = args[1:]
	var cfgPath, only, target string
	asJSON := false
	watch := doctor.DefaultWatch
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "--json":
			asJSON = true
		case a == "--sync" || a == "--target" || a == "--watch":
			if i+1 >= len(args) {
				fmt.Fprintf(stderr, "cutover check: %s needs a value\n", a)
				return 2
			}
			i++
			switch a {
			case "--sync":
				only = args[i]
			case "--target":
				target = args[i]
			default:
				d, err := time.ParseDuration(args[i])
				if err != nil || d < 0 {
					fmt.Fprintf(stderr, "cutover check: invalid --watch duration %q (e.g. 20s, or 0 not to watch)\n", args[i])
					return 2
				}
				watch = d
			}
		case cfgPath == "":
			cfgPath = a
		default:
			fmt.Fprintf(stderr, "cutover check: unexpected argument %q\n", a)
			return 2
		}
	}
	if cfgPath == "" {
		fmt.Fprintln(stderr, cutoverUsage)
		return 2
	}
	if target != "" && only == "" {
		fmt.Fprintln(stderr, "cutover check: --target needs --sync")
		return 2
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "cutover check: %v\n", err)
		return 2
	}
	if cfg.StateStore == nil {
		fmt.Fprintln(stderr, "cutover check: no state_store configured")
		return 2
	}
	if only != "" && !hasSync(cfg, only) {
		fmt.Fprintf(stderr, "cutover check: sync %q is not in the config\n", only)
		return 2
	}
	var targets []string
	if target != "" {
		found := false
		for _, s := range cfg.Syncs {
			if s.Name == only {
				for _, t := range s.Targets {
					found = found || t == target
				}
			}
		}
		if !found {
			fmt.Fprintf(stderr, "cutover check: sync %q has no target %q\n", only, target)
			return 2
		}
		targets = []string{target}
	}
	names := syncNames(cfg, only)
	if note := skippedNote(cfg, only); note != "" {
		fmt.Fprintf(stderr, "cutover check: %s\n", note)
	}
	if len(names) == 0 {
		fmt.Fprintln(stderr, "cutover check: no enabled syncs in config")
		return 0
	}

	// No limit on the whole command, only on each connect and read; Ctrl-C stops it.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	store := statepg.New(cfg.StateStore.Conn.ConnConfig())
	openCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	err = store.Open(openCtx)
	cancel()
	if err != nil {
		// Without the state store nothing can be said about the copy, the checks, the
		// indexes or the triggers: not ready.
		fmt.Fprintf(stderr, "cutover check: cannot open the state store: %v\n", err)
		return 1
	}
	defer func() { _ = store.Close(context.Background()) }()

	opts := cutover.Options{Targets: targets, Watch: watch, Timeout: connectTimeout,
		Progress: func(s string) { fmt.Fprintln(stderr, s) }}
	reports := make([]cutover.Report, len(names))
	done := make(chan int)
	for i, name := range names {
		go func() {
			f := cutover.Collect(ctx, cfg, store, name, cfgPath, opts)
			reports[i] = cutover.Judge(f)
			reports[i].Facts = f
			done <- i
		}()
	}
	for range names {
		<-done
	}
	if ctx.Err() != nil {
		fmt.Fprintln(stderr, "cutover check: interrupted")
		return 130
	}
	if asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(reports); err != nil {
			fmt.Fprintf(stderr, "cutover check: %v\n", err)
			return 1
		}
	} else {
		cutover.Render(stdout, reports)
	}
	for _, r := range reports {
		if !r.Ready {
			return 1
		}
	}
	return 0
}
