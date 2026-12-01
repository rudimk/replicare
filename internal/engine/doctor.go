package engine

import (
	"context"
	"time"
)

// Doctor is an optional Source and Sink capability behind `replicare doctor` (decision,
// 0.11.0, from production: telling "replicare is stuck" from "the source stopped
// changing" took an hour of hand-run queries). Everything it does is read-only and cheap
// on a large schema: catalog and statistics reads, the change-queue registry, and the
// same per-table queue reads the streaming monitor makes, only for queues that hold rows.
type Doctor interface {
	// Checkup reads a snapshot of the endpoint. On a Source it also covers capture and
	// the change queues of the tables the selection matches, for each target named.
	Checkup(ctx context.Context, req CheckupRequest) (Checkup, error)
	// SampleWrites reads the endpoint's write counters. Two samples some seconds apart
	// tell whether anything is being written, and whether it is being captured.
	SampleWrites(ctx context.Context, sel Selection) (WriteSample, error)
}

// CheckupRequest says what a Checkup covers.
type CheckupRequest struct {
	// Selection is the sync's table selection (a Source reads capture and queues for
	// the captured tables it matches; a Sink ignores it).
	Selection Selection
	// Targets are the targets whose queues a Source reads.
	Targets []TargetID
}

// Checkup is one endpoint's snapshot. Counts are -1 where the endpoint could not read
// them; Notes says why.
type Checkup struct {
	// Server is the server's version text.
	Server string
	// DBBytes is the database's size on disk.
	DBBytes int64
	// Connections is how many sessions the server has, out of how many it allows, and
	// how many of this database's are replicare's, by connection name (ConnName).
	Connections ConnectionUse
	// Sessions are this database's sessions running for over a minute or waiting for a
	// lock, longest first (at most a few).
	Sessions []Session
	// Slots are the server's replication slots (a slot nobody reads keeps the server's
	// write log and can fill its disk).
	Slots []Slot
	// Settings are database or role defaults that change how writes behave here, such
	// as sessions put in replica mode (their writes skip triggers, so a source's capture
	// misses them) or read-only by default: "role app: session_replication_role=replica".
	Settings []string

	// Source only. Captured is how many tables the selection matches that have capture
	// installed; CaptureProblems names each whose capture would miss changes (trigger
	// missing or switched off, table gone).
	Captured        int
	CaptureProblems []string
	// Queues is, per target, the changes waiting to be copied.
	Queues map[TargetID]QueueState
	// ReplicareBytes is the size of replicare's own objects on the source (the change
	// queues).
	ReplicareBytes int64

	// Notes are things the checkup could not read, and why.
	Notes []string
}

// ConnectionUse is a server's sessions and replicare's share of them.
type ConnectionUse struct {
	Total int // sessions on the whole server (-1 unknown)
	Max   int // the server's limit (0 unknown)
	// Replicare counts this database's sessions by name ("replicare/stream/…").
	Replicare map[string]int
}

// Session is a database session running long or waiting.
type Session struct {
	PID     int
	User    string
	App     string // its connection name (application_name)
	State   string
	Wait    string        // what it waits for ("Lock: relation"), empty if running
	Running time.Duration // how long the current statement has run
	// BlockedBy are the sessions holding the lock it waits for.
	BlockedBy []int
	Query     string // the start of its statement
}

// Slot is a replication slot.
type Slot struct {
	Name   string
	Type   string
	Active bool
	// HeldBytes is how much write log it keeps (-1 unknown).
	HeldBytes int64
}

// QueueState is one target's queued changes across a sync's tables.
type QueueState struct {
	// Tables holding changes not yet copied; Rows how many (Estimated: some long queues
	// were estimated, not counted); Oldest how long the oldest has waited.
	Tables    int
	Rows      int64
	Estimated bool
	Oldest    time.Duration
}

// WriteSample is a reading of an endpoint's write counters (-1: not available).
type WriteSample struct {
	At time.Time
	// ServerTxn moves when any database on the server writes anything (Postgres: the
	// next transaction id).
	ServerTxn int64
	// DBRows counts rows written in this database; SelectedRows rows written to the
	// tables the selection matches (replicare's own writes excluded where it can tell).
	DBRows       int64
	SelectedRows int64
	// Captured counts changes captured into the change queues (source only).
	Captured int64
}

// CapturePlanner is an optional Source capability behind `replicare plan`: what
// installing capture on these tables would do, and what would stop it, without
// installing anything.
type CapturePlanner interface {
	CapturePlan(ctx context.Context, tables []TableRef) (CapturePlan, error)
}

// CapturePlan says how many of the tables already have capture, how many would get it,
// and each reason the install would fail (missing privileges, say).
type CapturePlan struct {
	Installed int
	ToInstall int
	Problems  []string
}
