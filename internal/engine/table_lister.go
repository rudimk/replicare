package engine

import "context"

// TableLister is an optional Source capability: listing the tables a selection matches
// right now, from the catalog alone (no columns, keys or links), the same list the
// start-up introspection selects from. The daemon compares it with the tables it
// started with, to warn about tables created since, which a running sync does not
// replicate until it restarts (decision, 0.12.0).
type TableLister interface {
	ListTables(ctx context.Context, sel Selection) ([]TableRef, error)
}
