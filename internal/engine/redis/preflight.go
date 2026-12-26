package redis

import (
	"fmt"
	"strings"

	"github.com/rudimk/replicare/internal/engine"
)

// buildPreflight classifies a Redis source against a Redis target (RM2). Redis has
// no relational type-compat / FK axis; the only §1.7 blocks are:
//
//   - the RDB-version DIRECTIONAL gate: RESTORE rejects a payload whose RDB version
//     exceeds the target's, so a newer-source -> older-target pair fails loud. We
//     approximate max-RDB-version by server version (coarse but safe) and BLOCK
//     when the target is older than the source.
//   - the MODULE gate: a module loaded on the source but absent on the target means
//     a module-typed value cannot be RESTOREd faithfully -> BLOCK. (Coarse:
//     presence-based, so it may block on an unused module or miss a module *version*
//     mismatch — documented, redis-plan m6.)
//
// Both are about RESTORE. On a target written with ordinary commands instead (route.go)
// the version gate does not apply: we read the payload ourselves, so nothing on the
// target has to understand it, and what an older server cannot hold is refused key by
// key. The module gate stays, since no command recreates a module's value.
//
// Every unit is a single-member acyclic component (no FK graph).
func buildPreflight(syncName string, srcVersion, tgtVersion int, source, target *engine.Schema) *engine.PreflightReport {
	r := &engine.PreflightReport{
		Sync:          syncName,
		SourceVersion: srcVersion,
		TargetVersion: tgtVersion,
	}

	commands := false
	if target != nil && target.Capabilities.WriteRoute != nil {
		route := *target.Capabilities.WriteRoute
		commands = route.Name == engine.RouteCommands
		r.Findings = append(r.Findings, routeFindings(route)...)
	}

	// RDB-version directional gate.
	if commands && tgtVersion < srcVersion {
		r.Findings = append(r.Findings, engine.Finding{
			Severity: engine.SevInfo,
			Category: "rdb-version",
			Message: fmt.Sprintf("target Redis (%d) is older than source (%d): fine without RESTORE, since the target "+
				"never has to read the source's format. A key using a type or feature the target does not have "+
				"stops the sync by name", tgtVersion, srcVersion),
		})
	} else if srcVersion > 0 && tgtVersion > 0 && tgtVersion < srcVersion {
		r.Findings = append(r.Findings, engine.Finding{
			Severity: engine.SevBlock,
			Category: "rdb-version",
			Message: fmt.Sprintf("target Redis (%d) is older than source (%d): RESTORE rejects a "+
				"newer RDB payload on an older server (DUMP payload version or checksum are wrong). "+
				"Upgrade the target to at least the source version, or replicate the other direction", tgtVersion, srcVersion),
		})
	}

	// Module gate: every source module must be present on the target. Not without RESTORE:
	// no module's values can be written then, whatever the target has loaded, so asking
	// for the module would not help. That is a warning below, and a key holding such a
	// value stops the sync by name. (Redis 8 always has modules, used or not, so blocking
	// would rule out every older target.)
	if missing := missingModules(source, target); len(missing) > 0 && !commands {
		for _, m := range missing {
			r.Findings = append(r.Findings, engine.Finding{
				Severity: engine.SevBlock,
				Category: "missing-module",
				Message: fmt.Sprintf("module %q is loaded on the source but not the target: a value of a "+
					"module type cannot be RESTOREd without the identical module, and replicare never "+
					"reconstructs it. Load %q on the target", m, m),
			})
		}
	}

	if commands && source != nil && len(source.Capabilities.Modules) > 0 {
		r.Findings = append(r.Findings, engine.Finding{
			Severity: engine.SevWarn,
			Category: "source-modules",
			Message: fmt.Sprintf("the source has modules loaded (%s), and a value of a module's own type cannot be "+
				"written without RESTORE: such a key stops the sync by name. Keys of the ordinary types are fine",
				strings.Join(source.Capabilities.Modules, ", ")),
		})
	}

	// Every unit -> a replicable single-member acyclic component.
	if source != nil {
		for _, t := range source.Tables {
			if !t.HasUsableKey() {
				r.Skipped = append(r.Skipped, engine.SkippedTable{Table: t.Ref, Reason: "no usable key"})
				continue
			}
			r.Replicable = append(r.Replicable, t.Ref)
			r.Components = append(r.Components, engine.Component{
				Tables: []engine.TableRef{t.Ref},
				Order:  []engine.TableRef{t.Ref},
			})
		}
	}
	return r
}

// routeFindings reports how the target will be written to, and what that rules out.
func routeFindings(route engine.WriteRoute) []engine.Finding {
	f := engine.Finding{Severity: engine.SevInfo, Category: engine.FindingWriteRoute}
	switch {
	case route.Blocked != "":
		f.Severity = engine.SevBlock
		f.Message = fmt.Sprintf("the target cannot be written to: %s (%s)", route.Blocked, route.Reason)
	case route.Name == engine.RouteCommands:
		f.Severity = engine.SevWarn
		f.Message = fmt.Sprintf("writing with ordinary commands instead of RESTORE: %s. Every value inside a key is still "+
			"copied byte for byte; it takes more commands and more memory on the target", route.Reason)
	default:
		f.Message = "writing with RESTORE: " + route.Reason
	}
	out := []engine.Finding{f}
	for _, l := range route.Limits {
		out = append(out, engine.Finding{
			Severity: engine.SevWarn,
			Category: engine.FindingWriteRoute,
			Message:  "not possible on this target without RESTORE, and stops the sync by name if met: " + l,
		})
	}
	return out
}

// missingModules returns the module names loaded on the source but absent on the
// target.
func missingModules(source, target *engine.Schema) []string {
	if source == nil {
		return nil
	}
	have := map[string]bool{}
	if target != nil {
		for _, m := range target.Capabilities.Modules {
			have[m] = true
		}
	}
	var missing []string
	for _, m := range source.Capabilities.Modules {
		if !have[m] {
			missing = append(missing, m)
		}
	}
	return missing
}
