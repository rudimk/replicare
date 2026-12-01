// Command replicare is the replication daemon and CLI entrypoint.
//
// M0 provides only `version`; subcommands (run, validate, status, capture,
// reseed) land in later milestones (see .sisyphus plan M1/M7).
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/rudimk/replicare/internal/buildinfo"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run dispatches a subcommand and returns a process exit code. It is separated
// from main (and takes explicit writers) so it is unit-testable.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "version", "--version", "-v":
		fmt.Fprintln(stdout, buildinfo.String())
		return 0
	case "validate":
		return runValidate(args[1:], stdout, stderr)
	case "status":
		return runStatus(args[1:], stdout, stderr)
	case "verify":
		return runVerify(args[1:], stdout, stderr)
	case "doctor":
		return runDoctor(args[1:], stdout, stderr)
	case "plan":
		return runPlan(args[1:], stdout, stderr)
	case "cutover":
		return runCutover(args[1:], stdout, stderr)
	case "support-bundle":
		return runSupportBundle(args[1:], stdout, stderr)
	case "run":
		return runDaemon(args[1:], stdout, stderr)
	case "capture":
		return runCapture(args[1:], stdout, stderr)
	case "reseed":
		return runReseed(args[1:], stdout, stderr)
	case "indexes":
		return runIndexes(args[1:], stdout, stderr)
	case "triggers":
		return runTriggers(args[1:], stdout, stderr)
	case "reseed-sequences":
		return runReseedSequences(args[1:], stdout, stderr)
	case "help", "--help", "-h":
		usage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "replicare: unknown command %q\n\n", args[0])
		usage(stderr)
		return 2
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `replicare - open-source database replicator

Usage:
  replicare <command> [flags]

Commands:
  version               Print version information
  validate <config>     Introspect and pre-flight a config without starting sync
  run <config>          Run the daemon: all syncs until SIGINT/SIGTERM
  status <config>       Report phase, lag, live counts, delta backlog, events
  verify <config>       Read-only source<->target convergence spot-check
  doctor <config>       Is replicare fine, and if data isn't arriving, why not? (read-only; --sync, --watch, --json)
  plan <config>         What starting a sync would do, and what would stop it (read-only; --sync, --json)
  support-bundle <config>  Write one .tar.gz to share when asking for help: config without secrets, doctor, state, events (--sync, --since, --out)
  cutover check <config>  Is the target ready to take over from the source, and what is left to do? (read-only; --sync, --target, --watch, --json)
  capture ... <config>  Install or remove source-side CDC capture
  reseed <config>       Flag a target for re-copy (--sync, --target)
  indexes restore <config>  Build again now the target indexes taken down for an initial copy (--sync, --target)
  triggers restore <config> Switch back on the target triggers replicare switched off (--sync, --target)
  reseed-sequences <config>  Advance a PASSIVE/DR target's identity/sequence counters to max(id)+1 (--sync, --target, --dry-run)
  help                  Show this help
`)
}
