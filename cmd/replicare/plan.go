package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/signal"
	"syscall"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/plan"
	statepg "github.com/rudimk/replicare/internal/state/postgres"
)

// runPlan implements
//
//	replicare plan <config> [--sync <name>] [--json]
//
// It says, for each sync (paused ones too: planning is mostly for a sync not yet
// switched on) and each of its targets, what starting it would do and what would stop
// it: the tables, every schema difference, capture and its privileges, the copy left to
// do, the target indexes dropped and rebuilt, the target's own triggers skipped or
// switched off (with the commands that put them back), and the connections it opens.
// It changes nothing. Exit codes: 0 nothing blocks, 1 something blocks, 2 usage/config.
func runPlan(args []string, stdout, stderr io.Writer) int {
	var cfgPath, only string
	asJSON := false
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "--json":
			asJSON = true
		case a == "--sync":
			if i+1 >= len(args) {
				fmt.Fprintln(stderr, "plan: --sync needs a value")
				return 2
			}
			i++
			only = args[i]
		case cfgPath == "":
			cfgPath = a
		default:
			fmt.Fprintf(stderr, "plan: unexpected argument %q\n", a)
			return 2
		}
	}
	if cfgPath == "" {
		fmt.Fprintln(stderr, "usage: replicare plan <config.yml> [--sync <name>] [--json]")
		return 2
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "plan: %v\n", err)
		return 2
	}
	var names []string
	for _, s := range cfg.Syncs {
		if only == "" || s.Name == only {
			names = append(names, s.Name)
		}
	}
	if len(names) == 0 {
		fmt.Fprintf(stderr, "plan: no sync %q in the config\n", only)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var store plan.Store
	if cfg.StateStore != nil {
		st := statepg.New(cfg.StateStore.Conn.ConnConfig())
		openCtx, cancel := context.WithTimeout(ctx, connectTimeout)
		err := st.Open(openCtx)
		cancel()
		if err != nil {
			fmt.Fprintf(stderr, "plan: state store unreachable (%v): planning as if nothing were copied yet\n", err)
		} else {
			store = st
			defer func() { _ = st.Close(context.Background()) }()
		}
	}

	opts := plan.Options{Timeout: connectTimeout, Progress: func(s string) { fmt.Fprintln(stderr, s) }}
	plans := make([]plan.SyncPlan, 0, len(names))
	for _, name := range names {
		plans = append(plans, plan.Collect(ctx, cfg, store, name, opts))
		if ctx.Err() != nil {
			fmt.Fprintln(stderr, "plan: interrupted")
			return 130
		}
	}
	if asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(plans); err != nil {
			fmt.Fprintf(stderr, "plan: %v\n", err)
			return 1
		}
	} else {
		plan.Render(stdout, plans, cfgPath)
	}
	for _, p := range plans {
		if len(p.Blocked) > 0 {
			return 1
		}
	}
	return 0
}
