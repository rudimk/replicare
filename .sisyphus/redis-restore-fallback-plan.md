# Redis: writing to a target that refuses `RESTORE`

Internal plan. The rule change (a key's structure may be rebuilt with ordinary commands, every value
inside it copied byte for byte) was made by the project owner; `DUMP`/`RESTORE` stays the default.

## Shape

The source is read the same way on both routes: `DUMP` + `PTTL`, same framing. Only the sink changes.
On the **commands** route it decodes the `DUMP` payload itself (`rdb.go`) and rebuilds the key
(`rebuild.go`).

Why decode the payload rather than read each type with `GET`/`HGETALL`/…:

- `DUMP` is one command, so a value is read atomically whatever its type or size. Type-aware reads
  need `TYPE` first, then a transaction, then one more for streams.
- It carries what logical reads lose or make awkward: scores as binary doubles, field expiries,
  first/last/max-deleted IDs, entries-added, groups, pending entries with owner, time and count.
- No new data permissions on the source, and the sink can change route without the source knowing.

Cost: we own a decoder. It verifies the payload checksum, every length and every listpack back-length,
and requires the payload to be consumed exactly; an unknown type byte refuses the key by name.

## Choosing the route (`route.go`)

`RESTORE <probe key> 0 <not a payload>` on every master, no `REPLACE`. Checked on Redis 5, 6.2, 7.0,
7.4, 8 and Valkey 7.2, 8, 9: allowed → `ERR DUMP payload version or checksum are wrong` (or `BUSYKEY`),
nothing written, an existing key untouched. ACL-denied → `NOPERM … run the 'restore' command`;
disabled → `ERR unknown command`. A key-pattern `NOPERM` means the command IS allowed.

- Clear refusal only: `NOPERM` naming a command, or an `ERR` saying unknown/disabled/not allowed.
  `OOM`, `MISCONF`, `READONLY`, … contain similar words, so the error code is checked first.
- Network error → start-up fails and is retried. Any other reply → stay on `RESTORE`, say unconfirmed.
- A refusal seen later, mid-stream → probe again, and rebuild the same batch if confirmed.
- Any master refusing puts the whole sync on the commands route.

On the commands route a second probe queues each write command in a `MULTI` that is poisoned first
(a wrong-arity command), so `EXEC` always aborts and nothing runs. It says which commands exist and are
permitted. Basic ones missing → pre-flight BLOCK. Stream / field-expiry ones missing → WARN, and
such a key is refused by name.

## Writing

- String without absolute expiry: one `SET [PX]`. Everything else: `MULTI`, `DEL`, build, expiry,
  `EXEC`, on the key itself. One key = one slot, so it works in a cluster. No temporary keys.
- Variadic commands are cut at 1,000 elements / 1 MiB; a batch at 256 keys / 8 MiB of payload.
- Anything that could fail inside `EXEC` (no rollback) is ruled out before: ACL, unknown commands and
  memory limits all fail at queue time and abort the whole transaction, leaving the old value.
- Streams: `XADD` each entry; `XSETID` for last ID / entries-added / max-deleted ID; `XGROUP CREATE …
  ENTRIESREAD`; `CREATECONSUMER`; `XCLAIM … TIME RETRYCOUNT FORCE JUSTID`. A pending entry whose
  message is gone needs a placeholder message: those are added first, claimed, then trimmed away
  (`XTRIM MAXLEN 0`, `XSETID 0-0`) before the real entries go in, all inside the transaction. No
  `XDEL`, which would leave a trace in max-deleted-ID.
- Cluster: a `MULTI` cannot follow `ASK`, so a key in a slot being moved is retried for ~3 s, then
  reported and written on a later pass.

## Refused by name

Module types; types newer than we know (arrays, member-expiry sets, templates, …); field expiry on
a target without `HPEXPIREAT`; stream counters or an idle consumer on a target too old to hold them;
a stream using idempotent producers or released (`XNACK`) entries.

A consumer's idle/active time cannot be set by any command: warned about by stream name, documented.

## Version gate

Relaxed on the commands route: its reason (the target cannot parse a newer payload) is gone, since we
parse it. What the older target can't hold is refused key by key. Unchanged on the `RESTORE` route.

## Active-active

Unchanged. A member whose target refuses `RESTORE` is blocked at pre-flight.

## §1.1 checklist

1. Visible: `target.write_route` at start, `validate`, `plan`, `status`,
   `replicare_target_write_route_info`, dashboard panel. Copy/stream progress as today.
2. A refused key stops the pass with its name and reason. 3. Restart: probes again, copy restarts as today.
4. Load: more commands on the target per key; bounded batches. 5. Big keys: whole key in memory on both
   sides, the target blocks for the length of `EXEC`; warn/refuse limits unchanged.
6. Stop: pause the sync, or grant `RESTORE` and restart. 7. Panel aggregates `by (sync, target, route)`.

## Tests

Decoder unit + fuzz; real servers: source versions × targets with `RESTORE` blocked, each key's full
state compared with what `RESTORE` itself produces; cluster on Redis and Valkey; daemon end to end.
