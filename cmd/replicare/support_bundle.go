package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/rudimk/replicare/internal/bundle"
	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/observability/doctor"
	statepg "github.com/rudimk/replicare/internal/state/postgres"
)

const supportBundleUsage = "usage: replicare support-bundle <config.yml> [--sync <name>] [--since <dur>] [--watch <dur>] [--out <file.tar.gz>|-]"

// runSupportBundle implements
//
//	replicare support-bundle <config> [--sync <name>] [--since 1h] [--watch 20s] [--out <file>|-]
//
// It writes one .tar.gz with what is needed to see what replicare was doing: the config
// with its secrets replaced, doctor's report and the state store's view of every enabled
// sync (or the one named), and the events of the last --since. Key values from the
// tables are left out. It only reads. --out - writes to standard output (for kubectl exec
// … > bundle.tar.gz). Exit codes: 0 written (some parts may be missing: errors.txt says
// which), 1 not written, 2 usage/config.
func runSupportBundle(args []string, stdout, stderr io.Writer) int {
	var cfgPath, only, out string
	since, watch := time.Hour, doctor.DefaultWatch
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "--sync" || a == "--since" || a == "--watch" || a == "--out":
			if i+1 >= len(args) {
				fmt.Fprintf(stderr, "support-bundle: %s needs a value\n", a)
				return 2
			}
			i++
			switch a {
			case "--sync":
				only = args[i]
			case "--out":
				out = args[i]
			default:
				d, err := time.ParseDuration(args[i])
				if err != nil || d < 0 || (a == "--since" && d == 0) {
					fmt.Fprintf(stderr, "support-bundle: invalid %s duration %q\n", a, args[i])
					return 2
				}
				if a == "--since" {
					since = d
				} else {
					watch = d
				}
			}
		case cfgPath == "":
			cfgPath = a
		default:
			fmt.Fprintf(stderr, "support-bundle: unexpected argument %q\n", a)
			return 2
		}
	}
	if cfgPath == "" {
		fmt.Fprintln(stderr, supportBundleUsage)
		return 2
	}
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "support-bundle: %v\n", err)
		return 2
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "support-bundle: %v\n", err)
		return 2
	}
	if only != "" && !hasSync(cfg, only) {
		fmt.Fprintf(stderr, "support-bundle: sync %q is not in the config\n", only)
		return 2
	}
	names := syncNames(cfg, only)
	if note := skippedNote(cfg, only); note != "" {
		fmt.Fprintf(stderr, "support-bundle: %s\n", note)
	}
	now := time.Now()
	if out == "" {
		out = "replicare-support-" + now.UTC().Format("20060102-150405") + ".tar.gz"
	}

	// No limit on the whole command, only on each connect and read; Ctrl-C stops it.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	opts := bundle.Options{Syncs: names, Since: since, Watch: watch, Timeout: connectTimeout, Now: now,
		Command:  "replicare support-bundle " + strings.Join(args, " "),
		Progress: func(s string) { fmt.Fprintln(stderr, s) }}
	var store bundle.Store
	if cfg.StateStore == nil {
		opts.StoreError = "no state_store configured"
	} else {
		st := statepg.New(cfg.StateStore.Conn.ConnConfig())
		openCtx, cancel := context.WithTimeout(ctx, connectTimeout)
		err := st.Open(openCtx)
		cancel()
		if err != nil {
			opts.StoreError = "cannot open the state store: " + err.Error()
			fmt.Fprintf(stderr, "support-bundle: %s (carrying on with the databases)\n", opts.StoreError)
		} else {
			store = st
			defer func() { _ = st.Close(context.Background()) }()
		}
	}

	if out == "-" {
		files, err := bundle.Write(ctx, stdout, cfg, raw, store, opts)
		if err != nil {
			fmt.Fprintf(stderr, "support-bundle: %v\n", err)
			return 1
		}
		fmt.Fprintf(stderr, "support-bundle: wrote %d files to standard output\n", len(files))
		return 0
	}
	// Written next to the destination and renamed at the end, so an interrupted run
	// leaves no half-written bundle under the name asked for.
	tmp, err := os.CreateTemp(filepath.Dir(out), ".replicare-support-*.tar.gz")
	if err != nil {
		fmt.Fprintf(stderr, "support-bundle: %v (--out - writes to standard output)\n", err)
		return 1
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	files, err := bundle.Write(ctx, tmp, cfg, raw, store, opts)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(tmp.Name(), 0o600)
	}
	if err == nil {
		err = os.Rename(tmp.Name(), out)
	}
	if err != nil {
		if ctx.Err() != nil {
			fmt.Fprintln(stderr, "support-bundle: interrupted")
			return 130
		}
		fmt.Fprintf(stderr, "support-bundle: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "wrote %s (%d files). Secrets and key values from the tables are left out; README.txt inside says what is in it. Read it before sharing.\n", out, len(files))
	return 0
}
