package engine

import (
	"context"
	"fmt"
)

// The two ways the Redis engine writes a key to a target.
const (
	// RouteRestore moves the source's DUMP payload into the target with RESTORE.
	RouteRestore = "restore"
	// RouteCommands rebuilds each key with ordinary write commands, for a target that
	// refuses RESTORE.
	RouteCommands = "commands"
)

// FindingWriteRoute is the pre-flight category of findings about the route. The daemon,
// plan and status report the route in a place of its own, so they leave these out of
// their lists of schema differences unless they block.
const FindingWriteRoute = "write-route"

// WriteRoute is how a target is being written to, and why.
type WriteRoute struct {
	Name   string `json:"name"`
	Reason string `json:"reason"`
	// Blocked says why the target cannot be written to at all ("" = it can).
	Blocked string `json:"blocked,omitempty"`
	// Limits are the kinds of data this target will not take by this route. A key of
	// such a kind stops the sync, by name, when it is met.
	Limits []string `json:"limits,omitempty"`
}

// WriteRouter is an optional Sink capability: an engine with more than one way to write
// to a target, chosen by what the target allows. Redis implements it.
type WriteRouter interface {
	// WriteRoute returns the route in use, asking the target first if it is not known.
	// Asking writes nothing.
	WriteRoute(ctx context.Context) (WriteRoute, error)
	// OnWriteRouteChange registers fn to be told when the route changes while running
	// (the target starts refusing what it allowed).
	OnWriteRouteChange(fn func(WriteRoute))
}

// String says which route it is and why, in one sentence.
func (r WriteRoute) String() string {
	switch {
	case r.Blocked != "":
		return fmt.Sprintf("cannot be written to: %s (%s)", r.Blocked, r.Reason)
	case r.Name == RouteCommands:
		return "written with ordinary commands instead of RESTORE: " + r.Reason
	default:
		return "written with RESTORE: " + r.Reason
	}
}

// AtomicKeyReader is an optional Source capability: read each key's value and expiry in
// one transaction from now on, so the two always belong together. Used with
// RouteCommands. It is a no-op, and logged, where the source does not permit
// transactions. It may be called while keys are being read. Redis implements it.
type AtomicKeyReader interface {
	ReadKeysAtomically(ctx context.Context) error
}
