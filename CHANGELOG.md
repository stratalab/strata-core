# Changelog

All notable changes to StrataDB are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [1.2.9] - 2027-01-02

A release for the problems a new user hits first. Branch forks have one
mechanism now: a fork flushes its source and shares its tables instead of
copying rows, so a fork is cheap at any size, forks of forks stay cheap, and
a database with live forks reclaims its write-ahead log again. Clean close and
drop wait for their background work, so an immediate reopen no longer trips
over the old session's writer lock. Event pages, branch merges and branch
compares now cost what they return rather than the size of the log or the
branch. Errors and help text were reworked so every code carries its own
message and hint.

No database-format change: 1.2.9 opens databases 1.2.8 wrote, fork children
included, and 1.2.8 opens databases 1.2.9 writes. A database from a release
before 1.2.8 that holds a copied fork child is no longer supported: that child
may open with only its own commits (#3952).

### Added

- **`strata branch diff-summary A B`** (`branch.diff_summary`) counts what
  `branch diff` would list — added, removed and modified, per primitive and
  space — without listing it. It reads a page of each branch at a time, so
  its memory stays small however far two branches have drifted (#3168).

### Changed

- **One fork mechanism.** A fork flushes its source and references the
  source's tables; no fork copies rows any more (#3915, #3475, #3913, #3918).
  - A fork shares the source's tables instead of copying its rows, so its
    cost no longer grows with the source (#3475). It flushes the source
    first, in the caller's thread. If the source's own background work holds
    it, the fork waits up to 5 s, then fails with
    `failed_precondition.storage_api.state` (#3947).
  - A fork of a fork references its source's chain instead of copying it
    (#3913). Past 15 levels, a fork materializes its source first, so chains
    stay bounded (#3917).
  - A fork source can be deleted while its children live; each child keeps
    what it inherited. `failed_precondition.engine.branch_has_children` is
    retired (#3952).
  - A fork that fails part-way removes the child it created, and the branch
    name stays usable (#3951, #3954).
- **Every engine error code declares its own message and hint.** Before, some
  text was inferred from the code's spelling and described a different
  condition. Codes and classes are unchanged; match on those, not on text
  (#3223).
- **A vector filter value may be a plain JSON scalar**, and a refused filter
  names the JSON it wants (#3121).
- **Help and guides say what the commands do.** `branch create` says its
  branch cannot be merged and points at `branch fork` (#3203); promotion's
  direct-parent rule and the route for a grandchild are documented (#3178);
  `event range` help states the window the catalog states (#3119); the agents
  guide counts five primitives and lists wire-only commands apart (#2570); the
  README names only the reads that accept `--as-of` (#3905); every version the
  packaged README or agent skill names is the version being built (#3453).
- **Homebrew installs `strata` from a tap-local formula**, and brew redirects
  name the installed formula (#3224).

### Fixed

- **After a fork, every command took seconds** on a database whose first
  session was small: a branch recovered from its snapshot alone never flushed
  durably again (#3903, #3864).
- **A live fork stopped WAL reclaim**, so the WAL grew every session and every
  open replayed all of it (#3916).
- **Opening a database with a large fork child** re-probed the child's whole
  stack once per row: 3.9 s per command at 90k rows (#3906).
- **Installing a table checked each row against every earlier table**, a
  quadratic cost on snapshot install (#3911).
- **Event list and range pages** scanned the whole log: a 40-event page took
  3.6 ms at 2.9k events and grew with the log. A page now reads its rows and
  one lookahead (#3736).
- **Branch merge and merge preview** held every row of each side in memory;
  they now hold a page of each side (#3904). `branch diff` reads the same way
  (#3168).
- **Paging past a run of deleted keys** re-walked the whole run on every page
  (#3974).
- **Clean close and drop.**
  - A clean close joins its background workers: a detached worker can no
    longer publish a table, or land a stale manifest, after the close returns
    (#3869, #3753), and a worker panic is reported (#3754).
  - Dropping a durable database waits for its workers, so an immediate reopen
    no longer sees `writer_lock` (#3694).
  - `hub clone` closes every database handle it opens (#3772).
- **Fork materialization.** A materialized child republishes its view, so a
  deleted source's tables leave at the close (#3922); a claimed
  materialization defers at close instead of failing it (#3928); a deleted
  or recreated branch's queued materialization is cancelled (#3934); one that
  races a sweep defers (#3940); and it builds with the configured codec,
  filter and block size (#3927).
- **The cache memory cap** counts each resident table once, including tables
  only a fork child keeps alive (#3912).

## [1.2.8] - 2026-12-08

A correctness release for time travel, branch forks and crash recovery.
Threads sharing one database now take turns writing to a branch, and a read
made of several lookups answers from one snapshot. A long run of
crash-recovery fixes keeps forks and pruned history intact across crashes
and reopens. A read outside a branch's history now says which end it
missed.

No database-format change: 1.2.8 opens databases written by 1.2.7, and 1.2.7
can open databases 1.2.8 writes.

### Added

- **`kv batch_get` reads the past.** It takes `as_of` and `as_of_time` like
  `kv get`, and reads every key from one snapshot (#3581).

### Changed

- **One writer per branch.** Writes to one branch from threads sharing a
  database now run one at a time: each holds the branch from its first read
  to its commit. Writes to different branches still run in parallel (#3782).
- **A read made of several lookups answers from one snapshot.** Before, a
  commit landing partway through could split the answer. This covers kv and
  json `batch_get` and the kv, json, event and graph reads (#3582, #3782).
  It also covers the graph index behind every analytic and traversal, which
  could fail a healthy database with `data_loss.engine.graph_index` (#3758).
- **A time or version outside a branch's history names the end it missed.**
  A read, an `as_of_time` resolution or a fork before the branch's first
  commit or after its latest used to fail with
  `history_unavailable.engine.persistence_history`, which says to request
  history inside the retained window, even when nothing had been pruned.
  These now fail with `history_unavailable.engine.before_first_commit`,
  `history_unavailable.engine.after_latest_commit` or
  `history_unavailable.engine.undated_history`, each with its own remedy
  (#3588, #3767). History that was really pruned keeps `persistence_history`.
  The error class is unchanged; a client matching the code should add the
  three new ones.
- **`branch fork --timestamp` says what it takes:** a position on the commit
  timeline (the `timestamp` a write returns), not microseconds (#2569). The
  Rust API docs now say which clock each `Timestamp` is on (#3769).
- **`STRATA_HUB_TIMEOUT_SECONDS` sets the connect timeout too**, not just the
  request timeout (#3308).

### Fixed

- **Concurrent event appends could overwrite an acknowledged event.** Two
  threads appending to one log could land at one sequence, and the later
  write replaced the earlier (#3776).
- **Time travel after a reopen.** Once commits lived only in flushed tables, a
  clean close restarted commit timestamps below them, so an `as_of` read of
  earlier history could answer with a newer value (#3803).
- **Crashes after pruning.**
  - A crash after a pruning compaction no longer leaves a database that fails
    to open (#3797, #3804).
  - Versions a prune removed stay removed (#3800), and a pruning compaction
    never lowers the published floor (#3801).
  - A lossy crash no longer leaves the clocks below the floor (#3806).
  - A prune no longer stalls the flush watermark (#3829).
- **The retained timeline survives a crash.** Flushed commits stay on it
  (#3792), and recovery rebuilds a branch's timeline from its rows (#3798).
- **Branch forks.**
  - A fork child keeps its inherited history and floor across reopens and
    crashes (#3766, #3790, #3794, #3795, #3822).
  - Deleting a fork keeps recovery healthy and version pruning running
    (#3831).
  - Deleting a source records an unpublished child's layers first (#3835).
  - A fork waits for an in-flight publish of its branch's table manifest
    (#3836), and refuses a table name the sweep is deleting (#3823).
  - Fork table names include the child's generation (#3845).
- **Deleted branches free their storage.** A deleted branch's tables are
  reclaimed (#3834, #3837), and it leaves no writer lock behind (#3785).
- **Clean close.**
  - It publishes manifest debt before its checkpoint (#3741).
  - It locks the runtime only while no table-manifest publish is in flight
    (#3747).
  - Its flush claims the branch's publish slot (#3848).
- **As-of reads.**
  - An as-of branch compare lists each branch's spaces as they were then
    (#3589).
  - A pinned batch read that reads no key still checks its position (#3763).
- **Concurrent prune.** Creating an object re-walks its parent chain when a
  concurrent prune removes an ancestor (#3730).
- **Dependencies.** serde_json is now 1.0.157, which fixes RUSTSEC-2026-0649
  and RUSTSEC-2026-0650 (#3881).

### Known limits

Recovery cannot yet tell apart:
- a fork child that lost its retained-history floor from one that never had
  one (#3874);
- a timeline an older binary saved with commits missing from a complete one
  (#3876).

Both need a database-format change, so they wait for a later release.

## [1.2.7] - 2026-09-30

A storage follow-up to 1.2.6. The headline fix: 1.2.6 left one empty
directory under `timeline/` for every checkpoint, so on ext4 a database with
45 KB of data could occupy 1.7 MB on disk. 1.2.7 removes those directories as
it goes and cleans up the ones an existing database already has the next time
it opens. The release also cuts compaction's writes to disk, closes a race
that could delete a table a background build had just written, and hardens
WAL retention and recovery.

No database-format change: 1.2.7 opens databases written by 1.2.6, and 1.2.6
can open databases 1.2.7 writes.

### Changed

- **Compaction writes much less on the local filesystem.** A table that
  compaction retires is now hard-linked into quarantine instead of copied.
  At steady state the copy was 43–46% of all bytes compaction wrote, and it
  now writes none (#3721). Other storage backends still copy.
- **Historical scans stop at the page limit.** An `as_of` prefix or range
  scan used to resolve every key under the prefix before cutting the page;
  it now stops once the page is full, with the same rows (#3560).
- **Size refusals name the size and the limit.** "Too large" errors for rows,
  keys, batches, event payloads, names and documents now carry the refused
  size and the limit as `actual_bytes` / `limit_bytes` details and in the
  message. Error codes are unchanged (#3397).

### Fixed

- **Empty `timeline/` directories no longer pile up** (#3692). Deleting an
  object removes the directories it empties, and reopening a 1.2.6 database
  removes the directories it left behind. For the example above, 401 commits
  now take 108 KB on disk instead of 1.7 MB.
- **A cleanup pass could delete a table a background build had just
  written.** The cleanup listed the files on disk after it took its list of
  in-progress builds, so a build that finished in between lost its output
  and failed with `rewrite_publication_orphan` or `flush_publication_orphan`.
  No committed data was lost. The same race was behind #3353 and #3382
  (#3720).
- **An off-lock scan could fail after compaction** with
  `failed_precondition.branch.state`. The root cause is now confirmed, and a
  regression test and loom models of the read and cleanup protocol cover it
  (#3047, #3048).
- **WAL retention could leave a gap in the log.** A failed delete of an old
  segment no longer lets newer segments be deleted, which used to make the
  next strict open refuse a database that had lost nothing (#3697).
- **Recovery refuses a missing commit record.** If the WAL segment holding
  the last recorded commit disappears, strict recovery refuses and lossy
  recovery reports data loss, instead of opening as Healthy with committed
  rows missing (#2768; a full fix for a deleted lower segment needs a format
  change and is deferred).
- **An oversized commit is refused before it uses a version number**, with a
  typed `invalid_argument` size error instead of a retryable
  `internal.storage_api.commit` (#3698).
- **A re-forked branch name no longer inherits the deleted branch's
  timeline** from a checkpoint (#2856).
- **A retried table rewrite no longer hard-fails on a byte mismatch**:
  output names now cover every input that affects the output bytes (#3469).
- **A queued cache preheat could stall writers under backpressure**. A
  preheat that lost a race for its lane stayed queued, and that stopped the
  forced flush or compaction a waiting writer needed (#3687).
- **A writer lock could outlive `close()`** when another thread spawned a
  subprocess at the same moment; the lock is now released explicitly (#3609).
- **A database path that is a symlink to a directory now opens** (#3008).
- Sanitizer and nightly-lane fixes (#3495, #3496, #3623) and flaky tests
  (#3513, #3546, #3652, #3655, #2837).

## [1.2.6] - 2026-09-29

A storage-footprint release. A database written through the Python SDK
(1.9 M events from a 79 MB CSV) weighed 952 MB, and most of that was
reclaimable debt, not data: table objects nothing referenced, superseded
checkpoint snapshots, and flushed WAL. Every reclaim family had a sound
proof and a working deleter, but reclamation only ran as best-effort
background work inside a session, and every session boundary discarded it.
1.2.6 makes reclamation a contract that holds at every point in a
database's life: open, operation, idle and close. Two independent external
reviews then hardened it, especially where publish uncertainty meets
reclamation. Event records also shrink by about a quarter on disk.

### Changed

- **1.2.6 upgrades the database format on first open, and earlier
  versions refuse to open it afterwards.** Back up the database directory
  before upgrading if you may need to roll back. A writable open raises the
  database manifest to format version 3 once recovery succeeds (#3658). The
  release also adds a sealed timeline-segment object family, new checkpoint
  snapshot sections, and version-2 event records. 1.2.6 still reads
  everything 1.2.5 wrote.
- **A clean close leaves a compact database.** Close drains the session's
  reclaim debt under a bounded budget: unreferenced table objects,
  quarantine and superseded snapshots. It then flushes a large unflushed
  delta into compressed tables and takes a checkpoint across every branch.
  Finally it truncates the WAL the checkpoint covers, so the next open
  replays nothing (#3596, #3598, #3625). A clean close is bounded by the
  reclaim budget (500 ms by default) plus one checkpoint.
- **Reopening reclaims what a previous session left.** Open arms a single
  reclaim-only wake that finishes an earlier session's debt, including
  after a crash, without running any write-side maintenance (#3597,
  #3626). While reclaim is owed and the database goes quiet, one idle wake
  per quiet period runs it, and a steady write stream can no longer starve
  it (#3591).
- **Superseded checkpoint snapshots are pruned.** Every completed
  checkpoint prunes the snapshots it superseded, and open removes any
  snapshot the manifest never attested (#3592).
- **Checkpoints stay bounded and cover every branch.** A checkpoint whose
  delta would exceed the snapshot payload cap flushes first and retries,
  instead of failing (#3593). A database with several flushed branches now
  checkpoints and reclaims its WAL; before, a single-branch assumption
  blocked it (#3598, #3493).
- **The retained commit timeline lives in sealed segments** that a
  checkpoint references rather than rewrites. A long history can no longer
  push a checkpoint over its payload cap and freeze WAL reclamation.
  Forked branches share the segments of their common history (#3643).
- **Event records are about 27% smaller on disk.** Hashes are stored as
  raw bytes, and the event-log head is a fixed 51-byte record instead of a
  JSON summary rewritten on every append (#3594, #3595).
- **Deleting a large space finishes.** It marks the space in one commit,
  then sweeps the rows in commits the storage budget admits, the same way
  deleting a large graph works (#3574, #3575).

### Added

- **`admin storage`** reports the database's on-disk footprint by family:
  - live tables;
  - unreferenced and quarantined objects;
  - snapshots and timeline segments, with what the next prune would free;
  - reclaimable WAL and the WAL tail;
  - the total.

  It also reports the outcome of the last reclaim pass. `--audit` adds the
  I/O-backed families. The same facts are available from the engine as
  `Database::storage_footprint` (#3599).
- **`failed_precondition.engine.format_version`.** A database written by a
  newer Strata is refused with a clear, non-retryable error that names the
  format and both versions. Before, it was refused with a retryable
  "persistence unavailable" (#3659).

### Fixed

- **Reclamation never deletes a possible recovery state:**
  - Reclaim acts only on a database manifest confirmed durable (#3671).
  - Timeline segments are resolved against the snapshot actually attested
    (#3661).
  - A checkpoint counts a table as a durable base only when its branch's
    confirmed manifest lists it, on every checkpoint path including the
    background one. A crash after a clean close can no longer report a
    lost table-manifest base (#3665).
- **A first checkpoint that crashes before its snapshot** no longer
  strands timeline segments (#3662).
- **A clean close right after a fast bulk load** no longer re-runs an
  in-flight background compaction inline. That re-run installed tables the
  checkpoint could not treat as durable, pushed the close checkpoint over
  its cap, and left the WAL and the compaction's debt for the next session.
  A 1M-record KV load now closes at 0.58x its input instead of 2.2x (#3678).
- **A close checkpoint still over the payload cap** after the large-delta
  flush flushes every branch and retries once, instead of leaving the WAL
  for the next open to replay (#3614).
- **An unprovable flush-watermark advance** defers instead of failing the
  maintenance drain (#3667).
- **The close reclaim budget** governs reclaim tasks already queued, and
  `Disabled` or a zero budget runs none (#3644).
- **A reader released after the idle retry** re-arms the idle wake (#3645).
- **The audit footprint** counts each file exactly once (#3646), and
  swept objects leave the live tier (#3619). The active WAL segment is
  counted at the writer's length rather than a stat of its partly buffered
  file, so reclaimable WAL plus the tail always equals retained WAL (#3666).
- **Snapshot prunes report the bytes they free** (#3622).
- **Recovery refuses a snapshot section kind it does not understand,**
  instead of skipping it (#3629).
- **A covered WAL segment that vanishes before its read** no longer fails
  the delete pass (#3603).
- **A reopened checkpoint allocator** is seeded past every snapshot object
  on disk (#3612).
- **Space usage and branch compare** treat a graph or space that is being
  deleted as deleted (#3575).
- **A stale table-object mark** now pins every table the current published
  views reference, a defence against the off-lock scan race tracked in
  #3047, which stays open (#3639).

## [1.2.5] - 2026-09-25

A graph-hardening release, driven by a city-scale graph application: 22
gaps found while planning address search, network-distance queries and
closure impact analysis over a street graph of tens of thousands of nodes.
The theme is that a graph operation now costs what it touches, not the
graph — pages seek from their cursor, `graph info` is one point read, a
batch stages over the rows it names, and a node delete reads its own
adjacency — and that the shortest-path answer is a route you can drive, not
just a number. Two operations that had a hidden size ceiling (deleting a
large graph, importing one in many commits) now finish, or say exactly how
far they got.

### Added

- **Shortest paths you can follow.** `graph sssp` returns predecessors and
  a `path_to` that reconstructs the route to any reached node, takes an
  edge-type filter, and its human table shows the route (`VIA`) beside each
  distance (#3456, #3471, #3564).
- **`list_edges`** streams a graph's full edge data behind a cursor (#3457).
- **Exact integer edge weights.** Weights carry whole-number counts exactly
  up to 2^53 − 1 (`GraphEdgeData::from_count` / `weight_count`, and
  `distance_count` on sssp results), so a length in metres survives the
  round trip (#3465).
- **`graph info` reports `import_pending`.** A bulk import that spans
  several commits leaves a durable watermark until its last commit lands,
  so a cut-short import can be told from a finished one and re-run to
  completion (#3464).
- **Version-pinned JSON batch reads.** `json batch_get` takes `as_of` /
  `as_of_time`, so the documents a version-pinned graph result names are
  hydrated from that version and never a mix of it and the latest state;
  the engine gains `batch_get_at_version` / `batch_get_at` (#3485).
- **`--force` on vector-collection and graph delete**, matching space
  delete (#3122).
- **Published limits** for vector, graph, branch and space as pinned
  constants, so callers can size inputs against the real ceilings (#3214).

### Changed

- **Graph pages cost a page, not the graph.** `list_nodes`, `nodes_by_type`
  and `neighbors` seek from the cursor through the id-length buckets of the
  key layout instead of materializing the whole prefix and slicing; a
  malformed neighbor cursor is refused (`invalid_argument.engine.graph_cursor`)
  rather than silently sought from (#3458, #3473, #3489).
- **`graph info` is one point read.** Every node- or edge-changing commit
  maintains the graph's metadata row with its live counts, and
  `updated_version` is a per-graph revision token (#3474).
- **Graph batches stage over what they touch.** `batch_write` reads each
  node and edge on first use and sees its own earlier operations through an
  overlay, instead of loading every node and edge of the graph; a node
  delete reads the node's own adjacency (#3472).
- **Large graphs delete.** `delete_graph` marks the graph in its first
  commit — atomic to every reader from that point — then sweeps its rows in
  commits the storage budget admits, and resumes after an interruption
  (#3477).
- **sssp no longer scans every edge per query** to check for negative
  weights; the adjacency index records it at build (#3460).
- **Graph read methods take `&self`**, matching `Database::graph(&self)`;
  service accessors take `BranchName` and `ProductSpace` owned or borrowed
  (#3459, #3191).
- **Documented contract gaps** for graph and branch operations, including
  that branch compare is honest about graphs being compare-only (#3194,
  #3466, #3177).

### Fixed

- **Hand-copied error lists** for kv, json, graph and arrow are derived
  from named sets, so a command's documented errors can no longer drift
  from what it raises (#3273).

### Removed

- **Seven graph error codes** that no code path could raise (#2651).

## [1.2.4] - 2026-09-23

A storage-footprint release. A graph database that took ~120 MB on disk for
~3 MB of data now lands close to its logical size: durable table blocks
default to Zstd, a covered WAL segment is reclaimed at truncation, and MVCC
version pruning is available opt-in for rewrite-heavy workloads. Recovery now
streams its WAL replay and flushes under the memory budget, so reopening a
large database holds a bounded envelope. The rest is correctness and honesty
fixes — refusals that name the right condition, reads resolved at the right
snapshot, and typed errors where a bare miss used to be.

### Added

- **Vector `update-embedding`** — the mirror of `update-metadata`, so an
  entry's vector can be replaced without rewriting its metadata (#3120).
- **Opt-in MVCC version retention.** A durable database can bound how many
  obsolete row versions it keeps; pruning runs in compaction behind a
  shared-table safety gate and is off by default, so time-travel is unchanged
  unless you ask for it (#3502).

### Changed

- **Durable table blocks default to Zstd.** The frozen format already carried
  the codec; production tables now use it, cutting the on-disk size of
  compressible data sharply (the graph amplification repro drops from ~8.3x to
  ~0.77x). Existing uncompressed tables keep reading; no format-version bump
  (#3499, #3492).
- **WAL segments are reclaimed at truncation** — a covered active segment is
  freed instead of accumulating, bounding WAL growth (#3494).
- **Recovery holds its memory envelope.** WAL replay streams rather than
  materializing the tail, and replayed state is flushed under the budget, so
  recovering a large database no longer spikes memory (#3319).
- **MCP `initialize` negotiates `protocolVersion`** instead of echoing the
  client's requested version verbatim — an unsupported version gets the
  server's latest, not a false agreement (#2572).
- **Dataset-clone export is point-in-time** and declares it: no history and no
  time travel in the exported artifact (#3198).

### Fixed

- **`describe` honors `--space`** instead of always reporting the default
  space (#3385).
- **Concurrent history readers** are gated on the first commit signal, closing
  a race on freshly-opened databases (#3009).
- **Attach paths no longer create.** Opening a database at a path that does not
  exist reports a typed database-missing error rather than silently making one
  (#2630).
- **`--durability` is refused on a brokered connection**, naming the running
  owner's mode rather than silently ignoring the flag (#3395).
- **`agents skill --write`** no longer reports a pending no-op as written; it
  distinguishes created, replaced, unchanged, and pending (#3384).
- **Graph batch-write names the ordering rule** when an edge precedes its
  endpoints in the same batch, instead of a bare missing-endpoint error
  (#3192).
- **Vector collection existence resolves at the read snapshot**, not at head,
  so a time-travel read sees the collection that existed then (#3229).
- **Deregistered-space collection configs are tombstoned** on promotion so a
  target-added config does not linger (#2972).
- **`stratadb` builds for wasm32** via a localfs passthrough, so the typed
  facade compiles for the browser target (#3536).
- **Retention and timestamp-coverage correctness** across reopen, fork, and the
  read fallback — pruning only runs when the retained-history floor can be
  attested, and an `as_of` below the floor raises rather than misreads (#3515,
  #3516, #3519, #3520, #3524, #3526).
- **`Value` constructors document NaN to null coercion**, so a float NaN is
  recorded as JSON null rather than silently mishandled elsewhere (#3434).

## [1.2.3] - 2026-09-17

A correctness-and-honesty release: thirty-four fixes, none of which add a
capability. What changes is that surfaces now say what is true — a refusal
names the right condition, a report distinguishes "not set" from "set and
unreachable", and the commands that exist to teach the surface teach all of
it.

Two data-loss bugs are fixed. An event appended with an ordinary `f64` was
permanently unreadable, and a JSON-shaped string that did not parse was
stored as text rather than refused.

### Added

- `inference status` reports `config_file` — the path provider settings are
  read from and whether it can be used (`absent` / `readable` / `unreadable`
  / `malformed`). Without it, a provider whose stored key sits in a broken
  file was indistinguishable from one never configured, and the obvious
  remedy was the wrong one.
- `examples/` holds runnable scenarios — agent memory, tool-activity events,
  time travel, branch isolation — each mirroring a guide on stratadb.org and
  executed against the real binary in CI, so an example that lies fails the
  build.
- `strata init` prints its next steps to a reader, not only to `--json`.
- The agents guide lists the host commands (`init`, `doctor`, `start`,
  `stop`, `mcp`, `command`, …), derived from the CLI itself rather than
  hand-written, so a new verb cannot ship undocumented.
- The JSON family documents its six enforced limits — document size, nesting
  depth, array size, path segments, id and index-name lengths — each pinned
  to the engine constant it describes.

### Fixed

- An event appended with an ordinary `f64` payload was permanently
  unreadable: the value round-tripped through a codec that could not return
  it. **Data loss.**
- JSON-shaped text that does not parse is refused at write time rather than
  silently stored as a string.
- A write too large to encode, a key no table entry could hold, and a value
  over the cache/durable size ceiling are all caller errors now, reported at
  write time with the condition named — not availability failures surfaced
  later.
- A database held by another opener reports contention, not a backend
  outage; a fork source with live children says so instead of "try again
  later"; an in-flight maintenance task counts as progress rather than churn.
- `kv history` shows the handle `--as-of` actually takes.
- A promotion reports the value the caller wrote, across every capability —
  JSON and vector previously leaked their storage envelope.
- A graph edge shows its properties, as a node does.
- A stored value cannot act on the terminal printing it: control sequences
  are escaped in every cell.
- A JSON cell spells its own type, so a consumer can tell a number from a
  string from `null`.
- A malformed user config is reported rather than quoted back — the parse
  error no longer renders the line, which could contain a provider key.
- Error remedies follow the condition they describe rather than the spelling
  of the code, and retry policies agree with the remedy beside them.
- The model download lock is exclusive: two writers cannot share a file.
- The IPC handshake has its own deadline rather than borrowing the command's.
- On a local build, llama.cpp's loader no longer writes ~900 lines to stderr
  before the answer; its output goes to `STRATA_LOG` at `debug`.
- `strata clone` reads a dataset card naming the `graph` primitive, instead
  of failing the whole clone on an unknown enum variant.
- The LICENSE ships inside the binary tarball it licenses.

### Removed

- The Intel Mac (`x86_64-apple-darwin`) release target. It was added during
  this cycle and never successfully built — the `macos-13` runner it needs no
  longer schedules — and Apple has not sold an Intel Mac in five years.
  `install.sh` names the targets a release does carry, so an Intel user gets a
  clear refusal rather than a broken download.

### Changed

- `EventPayload` documents what it actually enforces. A non-finite float
  never reaches it — `serde_json` cannot represent one — so the check that
  claimed to reject them is gone, and the coercion callers must guard against
  is documented instead.
- `rustls` moves to 0.23.45 (RUSTSEC-2026-0285).

### Internal

- Clippy runs across every crate's full feature set and the wasm target, and
  a per-feature lint lane compiles every crate's *test* targets — neither had
  ever run off default features, and ~80 lints had rotted there.
- The nightly catalog lane tells "the hub did not answer" from "the hub does
  not serve", so a rate-limited night is no longer a false red.

## [1.2.2] - 2026-09-13

One human output mode for the CLI, derived from the IDL rather than
hand-written per command, and a single resolver behind every inference model
reference.

Until now each command decided for itself what a person saw, and 23 renderer
arms had grown apart: some printed a receipt, some a JSON dump, some a bare
`true`. Every command now declares what it shows — which facts, in what order,
how a date or a byte count or a set of bytes is presented — and one renderer
reads that declaration. `--raw` is the shell-composable form of the same
declared facts; `--json` is the unmodified wire record, as before.

### Added

- `--human` names the default output mode, so a REPL or pipe line can ask for
  it explicitly where `--json` and `--raw` were previously the only names.
- `STRATA_LOG` turns on diagnostic logging to stderr (`error`, `warn`, `info`,
  `debug`, `trace`). `--help` gained an `environment:` section naming it and
  `STRATA_DB`.
- A history row that is a deletion shows `(deleted)` where its value would be,
  distinct from a document whose stored value is `null`.
- An answer cut short says so on stderr — `-- truncated`, `-- showing N of M`
  — and a complete answer stays quiet.
- `strata agents errors` and the reference pages carry per-command transcripts
  showing what each example prints, generated from a real replay.

### Changed

- **`json get --as-of` answers the versioned envelope.** A historical read
  returned `json_value` while a live read of the same command returned
  `json_versioned_value`, so one command carried two wire shapes and the
  as-of read dropped the version, timestamp and `document_version` it exists
  to report. Both now answer `json_versioned_value`; the unproduced
  `Output::JsonValue` and `MaybeJsonValue` variants are removed. **This is a
  wire change** — one of two in this release; the other is the
  `ComparedCapability` rename below. A client built against 1.2.1
  reads a 1.2.2 answer without trouble (its enum already carried both shapes);
  a 1.2.2 client cannot read an as-of JSON read from a 1.2.1 server. Mixed
  versions over IPC are not a supported configuration (see #3369).
- **`ComparedCapability` renames its key-value variant `key_value` → `kv`.**
  **This is a wire change**, and it was omitted when 1.2.2 shipped — the entry
  above originally claimed to be the only one. It affects the `capabilities`
  field of `branch diff`, `branch preview` and `branch merge`
  (`schemas/branch.{diff,preview,merge}.json`). Any consumer matching the
  string breaks: the Python SDK's branch tests began raising `KeyError` on
  `caps["key_value"]` when they re-pinned. Landed in `13812387` (#3211,
  "one name per concept") as part of aligning the product's `kv` vocabulary;
  reported as #3379.

  No drift guard could have caught this: every IDL gate diffs the working tree
  against itself, and no released-schema baseline is retained anywhere in the
  repo, so a renamed `const` is structurally invisible to them. Retaining a
  per-release schema baseline and diffing against it is tracked separately.
- Human output is declared per command rather than hand-written: writes print
  a receipt (`created greeting`), reads print the value, records print aligned
  `label  value` blocks, and lists and histories print aligned tables. 109
  commands' human or `--raw` output changes.
- `--raw` of a stored value is now the bytes as stored, with no trailing
  newline of the CLI's own, so `strata --raw kv get k > payload.bin` is the
  file that was stored.
- `--raw` cells are reversible: `\`, `\n`, `\t` and `\r` are escaped, and a
  value that is not displayable text carries a `base64:` marker in both human
  and raw output rather than bare base64 a reader could not tell from text.
- A human table pads to at most 160 columns, so one very wide value no longer
  pads every other row with it; the value still prints in full. Widths are
  measured in terminal columns, so CJK and combining characters align.
- Dates print as `2026-09-10 20:19:44.123456 UTC` — UTC, microsecond
  precision — and read back through `--as-of-time` to the same commit.
- Byte sizes use one vocabulary throughout: decimal units down to the
  kilobyte, `B` below that.
- The boundary error log, which correlates the reference id in an error with
  its underlying cause, is no longer written unless `STRATA_LOG` asks for it.
  Under `--json`, stderr is the error envelope alone, so `2>&1 | jq .error`
  parses.
- A per-line `--branch` in a session applies to that line only; it previously
  became the session's default, so later commands read and wrote the wrong
  branch.
- Inference model references resolve through one resolver, and a model name
  with no provider prefix is a local model rather than an unknown provider.
  Provider keys and base URLs are read from injected settings, so an inference
  one-shot needs no database.

### Removed

- `--output-format` and the `pretty` format. `--json` is the envelope;
  `--pretty` was a second spelling of it.

### Fixed

- Commands that run before a database opens — `config show`/`path`/`set`/
  `unset`, `start`, `stop`, `hub`, `clone` — refused with an error instead of
  panicking the session with exit 101.
- A key containing a newline or tab no longer breaks a receipt across lines or
  a `--raw` record across columns.
- `branch diff` no longer prints an internal vector identity's control bytes to
  the terminal; it carries a `base64:` marker.
- A `--raw` read of a stored empty value is visible in a session transcript
  rather than contributing no line at all.
- The engine's error registry supplies each code's retry policy and suggested
  fix, and every engine error crossing the executor boundary carries its row.
- An IPC connection is introduced before its hello is answered.

## [1.2.1] - 2026-09-06

Wall-clock time, and a large batch of Arrow import/export corrections.

Strata has always been able to travel in time; until now it could only be asked
in *commit-timeline* terms. Every commit now also records the real UTC instant
it was applied, every temporal command accepts a wall-clock instant, `history`
shows real dates, and the CLI takes one you can type. A fresh database no longer
reports its first write as 1969-12-31.

Changes are **additive on the wire**: a new optional `as_of_time` input on the
31 temporal commands, a new optional `committed_at` field on write acks and
history rows, and three new error codes. No existing field changed meaning, and
the on-disk format gained a version-gated WAL record and checkpoint section that
older data still reads.

### Added

- **Wall-clock time travel.** `as_of_time` (UTC epoch microseconds) on every
  command that accepts `as_of`, across KV, JSON, vector, event and graph.
  Resolves to the commit at or before that instant, and refuses rather than
  guessing when the instant falls outside the branch's recorded history.
  Mutually exclusive with `as_of`. (#3112)
- **`committed_at`, the real time a commit was applied.** On write acks and on
  every `history` row, in UTC epoch microseconds — the field to format as a
  calendar date. `null` when unknown: a commit written before this release, or
  one replayed from an artifact import. The logical `timestamp` beside it is
  unchanged and remains a per-commit counter, never a date. (#3112)
- **`strata kv|json|vector ... --as-of-time`.** Takes a date (`2026-09-05`), a
  date and time (`2026-09-05 15:00`), an offset-bearing timestamp
  (`2026-09-05T15:00:00Z`), or raw epoch microseconds. A time without an offset
  is read in local time. Human output renders `committed_at` as a local date
  with its offset; `--json` keeps the raw microseconds. (#3112)
- **`strata changelog`.** Prints this file from the binary itself — offline, no
  database, matched to the build you are holding. `--version 1.2.0` prints one
  release. `CHANGELOG.md` also now ships inside `strata-idl-docs.tar.gz`, beside
  the command index, so a consumer adopting a new catalog receives the notes
  describing how it changed. (#3094)
- **Multi-branch clone artifacts import as one globally-ordered replay**, so a
  bundle whose branches share an interleaved commit stream reconstitutes
  correctly instead of rejecting branches whose history predates another's
  latest commit. (#3070)
- **Arrow conformance matrix and coverage ledger**, the harness behind the
  import/export corrections below. (#3084)

### Fixed

- **Arrow import correctness, a large batch.** Nested documents, `LargeList` /
  `FixedSizeList`, `Map` and dictionary-encoded columns now reconstruct as data
  rather than as a `Display` string (#3063, #3075, #3091); CSV import honors
  Strata's declared text columns instead of re-inferring them (#3077);
  JSONL/CSV schema is inferred over the whole file, not a prefix (#3080);
  non-finite floats are rejected instead of stored as JSON null (#3078), and
  non-finite embedding components are rejected outright; a null value cell is
  skipped instead of stored as empty bytes; a key-only or encoding-only file no
  longer fabricates a value; a 0-row file is a no-op rather than a "no key
  column found" error; unsupported cell encodings and flags that do not apply to
  the target are refused up front (#3079); events rejected by the engine are
  reported as skipped rather than silently dropped (#3081); vector export to CSV
  is refused up front instead of looping on a truncated file (#3082); graph
  import rejects null node and edge ids instead of fabricating `""` (#3083).
- **`--raw json get` prints a present `null` as `null`**, not as empty output —
  the two were indistinguishable. (#3064)
- **`branch diff` / `merge` / `preview` decode their identities for human
  output** instead of printing raw encodings. (#3061)
- **A recovered lock contention is no longer logged as an engine error.** (#3071)
- **The CLI no longer advertises a `cli.path` for commands it cannot run.** (#3058)
- **CLI examples render from a clap-authoritative arg spec**, so documented
  invocations match the binary. (#3073)
- **Example output ships in the docs bundle** rather than being generated
  per-consumer. (#3059)

### Changed

- **`--as-of` help and schema text now say what it is**: a position on the
  logical commit timeline, not microseconds and never a calendar date, with a
  pointer to `--as-of-time` for real time. This wording was actively misleading
  and is the confusion that motivated the wall-clock work. (#3066, #3112)
- **New error codes** (additive; nothing was renamed or reclassified):
  `invalid_argument.executor.as_of_conflict` (both clocks supplied at once),
  `invalid_argument.executor.arrow_encoding`,
  `invalid_argument.executor.arrow_non_finite_float`.
- **Storage format**: WAL records gained version 3 and checkpoint timeline
  sections gained kind 3, both carrying `committed_at`. Older records and
  sections still decode, reporting an unknown instant. (#3112)

### Known limitations

Wall-clock resolution is best-effort by design and its edges are documented in
#3185. The ones most likely to be met: commits written before this release have
no instant, so a wall-clock query before a branch's first dated commit is
refused; `branch diff` does not yet accept `as_of_time` (#3186); and
`committed_at` appears on write acks and history, not on `get`/`scan` rows.

## [1.2.0] - 2026-09-04

A hardening release on the V1 line, led by a self-update command and a batch of
error-contract and `event_range` corrections surfaced by the V1 test-coverage
audit. Several changes are **wire-visible**: a small set of error codes were
renamed or reclassified, and the `event_range` family's window semantics were
corrected. Callers that switch on the affected error codes/classes, or that
relied on the previous `event_range` behavior, should review **Changed** below.
The on-disk format is unchanged.

### Added

- **`strata update`.** Channel-aware in-place self-update: fetches the latest
  release for your channel, verifies the download, and swaps the binary. (#3038)

### Changed

- **`event_range` reverse now returns the descending window (the tail).** A
  reverse range anchored at the log start previously returned only the first
  event; it now walks the same window as the forward range, newest-first, so a
  reverse read returns the newest N events. (#2694)
- **`event_range_by_time` end is now exclusive.** The time window is half-open
  `[start_ts, end_ts)`, matching the sequence-addressed `event_range`; an event
  exactly at `end_ts` is no longer included. (#2695)
- **`data_loss.*` errors now report `class = "data_loss"`.** A new `data_loss`
  error class distinguishes unrecoverable durable-state loss from a detected
  integrity violation (`corruption`); the `data_loss.engine.*` codes previously
  surfaced `class = "corruption"`. (#2749)
- **Feature-disabled errors are now `unsupported.executor.*`.** The hub/arrow
  "feature not enabled in this build" codes moved from
  `invalid_argument.executor.{hub,arrow}_feature_disabled` to
  `unsupported.executor.{hub,arrow}_feature_disabled`, keeping their
  retry-after-rebuild advice. (#2750)
- **Missing durable artifacts refuse open as permanent corruption.** Opening a
  store whose current manifest or snapshot objects are gone now fails with a
  non-retryable `corruption.engine.persistence_recovery` instead of a retryable
  `unavailable`; the loss is permanent, so retry-forever advice was wrong.
  (#2754)
- **The command catalog publishes executable wire names.** Each
  `command-index.json` entry now carries a `wire` field with the exact `type`
  literal to invoke the command, so a tool reading the offline catalog can
  construct a call. (#2704)

### Fixed

- **Vendored llama.cpp updated** to upstream b10766 (from b5440), tracking the
  current stable local-inference FFI surface. (#3043)
- **Branch scan read failures preserve their underlying cause** in the error
  chain instead of masking it, sharpening recovery diagnostics. (#3047)

### Documentation

- **Graph batch atomicity is documented.** `graph.batch_write` applies all
  operations in one commit or none; unlike the itemwise kv/json/event batch
  writes, a graph batch rejects the whole batch on an invalid item to preserve
  referential integrity (an edge references its endpoint nodes). (#2701)

## [1.1.1] - 2026-09-02

A maintenance and hardening release on the V1 line. Modest additive polish —
StrataHub browsing, an in-browser CLI playground, and CLI ergonomics — on top of
correctness fixes and a large test-coverage expansion. No breaking changes; the
on-disk format, error codes, and CLI surface remain stable contracts.

### Added

- **StrataHub browse commands and clone progress.** Browse and list published
  StrataHub artifacts from the CLI, and see live progress while cloning.
- **Real CLI in the browser playground.** The hosted playground now runs the
  actual `strata` CLI compiled to WebAssembly (cache mode) rather than a
  simulation, and the wasm bundle ships as a release asset.
- **`strata uninstall`.** Restored on the V1 line — cleanly removes the binary
  and user-level Strata files.
- **Friendlier REPL.** A startup banner, errors you can recover from instead of
  a crash, Ctrl+C handling, human-readable `describe`, and actionable paging.
- **Dataset-aware bare `strata`.** Running `strata` with no path now recognizes
  when it is standing inside (or above) a dataset directory and responds
  accordingly, and every dataset directory self-describes with an advisory
  `README.md`.

### Fixed

- **Manifest loss no longer fabricates a fresh store.** Opening a non-empty
  database whose table manifest is missing now refuses the open with a
  structured error instead of silently starting from an empty manifest (which
  could mask data). (#3015)
- **Graph CDLP matches the LDBC definition.** Community-detection label
  propagation now propagates synchronously, so results conform to the LDBC
  Graphalytics reference instead of an iteration-order-dependent variant. (#3024)
- **Spelling-independent IPC broker.** Multi-process socket resolution is
  canonicalized so a broker and client agree on the socket regardless of path
  spelling. (#3006)

### Changed

- **Substantial test-coverage expansion (internal).** Vendored conformance
  suites (JSONTestSuite parsing, IEEE-754/ryu number formatting, SIFT exact-kNN
  ground truth, LDBC Graphalytics kernels), a format golden-vector matrix with an
  adversarial decode contract, a config × capability cross-product differential,
  fuzzing (value-fidelity, codec round-trip, dual op+byte mutation, corpus
  harvest), and elle-style concurrent-history checking. No user-facing behavior
  change; reliability only.

## [1.1.0] - 2026-08-29

The first feature release on the V1 line (relative to the `1.0.0` V1 baseline).
Headlined by branch operations and transparent multi-process access.

### Added

- **Branch operations — compare, preview, and promote (merge).** `branch.diff` /
  compare reports per-capability, per-space differences (KV, JSON, vector,
  vector-collection configs, event, graph); `branch.preview` reports the conflicts
  a promotion would hit; `branch.merge` promotes a source branch's changes into a
  target as a single atomic commit under `strict` (refuse on conflict with zero
  target mutation) or `source-wins` strategies, recording promotion lineage on the
  target. **Scope:** KV, JSON, and vector data (with their collection configs) are
  promoted; events and graphs are compare-only in V1. Copy (cherry-pick) and undo
  (revert) remain deferred to post-V1.
- **Transparent multi-process access.** A database directory can be opened by
  several processes at once through an owner-socket + client-broker transport, with
  a `strata start` / `strata stop` broker lifecycle, an `--ipc` opt-in, and
  `ipc_status` / `ipc_stop` admin commands. Includes read-only client sessions,
  protocol version ticks, and per-request deadlines.
- **Vector-collection comparison.** `branch.compare` surfaces collection create,
  delete, and reshape — including empty collections that hold no vectors — as a
  dedicated comparison capability.

### Changed

- Vector-collection promotion reconciles configs as a full base→source→target
  three-way; an incompatible dimension/metric refuses under every strategy.
- Promotion now carries source-side space and vector-collection **deletions**, not
  just additions, while keeping spaces the target still holds live rows in
  registered.

### Fixed

- A pre-release audit hardened branch operations end to end: the repeated-promotion
  merge base is the source frontier (no longer deletes target-only rows), source
  metadata deletions propagate, the collection-config three-way avoids both false
  conflicts and silent vector-shape mismatches, and the space-deletion guard
  preserves target-only event and graph state.
- Durability, recovery, and concurrency hardening from an extensive
  deterministic-simulation, loom model-checking, and differential-testing campaign
  (against Redis Streams, Neo4j, and exact k-NN oracles).

## [0.11.1] - 2026-02-07

### Added

- **Time-travel queries**: Read any primitive as-of a past timestamp. All read commands (`KvGet`, `KvList`, `StateGet`, `StateList`, `EventGet`, `EventGetByType`, `JsonGet`, `JsonList`, `VectorGet`, `VectorSearch`) accept an optional `as_of` field (microseconds since epoch) to query historical state.
- **WAL timestamp index**: Storage-level `get_at_timestamp()` and `scan_prefix_at_timestamp()` methods for MVCC lookups by timestamp, using the existing version chain (newest-first scan).
- **Version-aware HNSW**: Temporal tracking on HNSW nodes (`created_at`/`deleted_at`). New `is_alive_at()` check and `search_at()` method that filters by node liveness at the target timestamp — zero reconstruction cost for historical vector search.
- **Historical state reconstruction**: Per-primitive `get_at()` / `list_at()` methods (KV, State, Event, JSON, Vector) that read directly from storage version chains without requiring snapshot reconstruction.
- **`TimeRange` command**: Returns the oldest and newest timestamps for a branch, enabling clients to discover the available time-travel window.
- **`HistoryUnavailable` error**: Returned when a requested timestamp predates the oldest available data (e.g., after compaction or WAL truncation).
- **Dual time-travel strategy**: KV, State, Event, and JSON use in-memory version chain lookup; Vector uses live HNSW index with temporal filtering. Both achieve O(1)-per-key or O(log n) search cost with no data copying.
- **WAL replay timestamp preservation**: WAL replay now uses `insert_with_id_and_timestamp` / `delete_with_timestamp` to preserve vector `created_at`/`deleted_at` timestamps, ensuring `search_at()` works correctly after recovery.

## [0.5.1] - 2026-02-04

### Added

- **Spaces**: organizational namespaces within branches. Each branch contains one or more spaces, each with independent instances of all primitives (KV, Event, State, JSON, Vector). API: `set_space`, `current_space`, `list_spaces`, `delete_space`, `delete_space_force`.
- **Space auto-registration**: spaces are created on first write — no explicit `create_space` needed. The `default` space always exists and cannot be deleted.
- **Space parameter on all data commands**: `KvPut`, `KvGet`, `KvDelete`, `KvList`, `KvGetv`, `JsonSet`, `JsonGet`, `JsonDelete`, `JsonGetv`, `JsonList`, `EventAppend`, `EventRead`, `EventReadByType`, `EventLen`, `StateSet`, `StateRead`, `StateCas`, `StateInit`, `StateReadv`, `VectorUpsert`, `VectorBatchUpsert`, `VectorGet`, `VectorDelete`, `VectorSearch`, `VectorCreateCollection`, `VectorDeleteCollection`, `VectorListCollections`, `VectorCollectionStats` all accept an optional `space` field. When `None`, defaults to the current space on the handle (initially `"default"`).
- **Space commands**: `SpaceList`, `SpaceCreate`, `SpaceDelete` (with `force` flag), `SpaceExists` command variants for SDK builders.
- **Structured logging**: `tracing` instrumentation across 10 subsystem targets — `strata::branch`, `strata::vector`, `strata::space`, `strata::db`, `strata::txn`, `strata::command`, `strata::wal`, `strata::snapshot`, `strata::recovery`, `strata::compaction`. Zero overhead unless a `tracing` subscriber is wired up by the caller. Configurable per-subsystem log levels via standard `RUST_LOG` filtering (e.g. `RUST_LOG=strata::txn=debug`).
- **`tracing` dependency**: added to executor and engine crates for structured span and event instrumentation.

## [0.4.0] - 2026-02-03

### Added

- **HNSW index backend**: O(log n) approximate nearest neighbor search built from scratch, verified against the Malkov & Yashunin paper (arXiv:1603.09320). Configurable M, ef_construction, ef_search parameters. Selectable per collection via `IndexBackendFactory`.
- **Advanced metadata filters**: 8 filter operators (Eq, Ne, Gt, Gte, Lt, Lte, In, Contains) with `FilterCondition` and `FilterOp` types in core. Full executor bridge support.
- **Batch vector upsert**: `VectorBatchUpsert` command and `vector_batch_upsert()` API for atomic bulk vector insertion in a single transaction.
- **Collection statistics**: `VectorCollectionStats` command and `vector_collection_stats()` API. CollectionInfo now includes `index_type` and `memory_bytes` fields. Backed by `index_type_name()` and `memory_usage()` on the `VectorIndexBackend` trait.
- **Reserved internal vector namespace**: `_system_*` collections for the intelligence layer with `validate_system_collection_name()` and internal `system_insert`/`system_search` methods. Hidden from `vector_list_collections`.
- **Shared distance functions**: Extracted distance computation into `distance.rs` module shared by both BruteForce and HNSW backends (cosine, euclidean, dot product).
- **strata-security crate**: Read-only access mode for database connections (from PR #1012).

## [0.1.0] - 2026-01-30

### Added

- **Six data primitives**: KV Store, Event Log, State Cell, JSON Store, Vector Store, Run
- **Value type system**: 8-variant `Value` enum (Null, Bool, Int, Float, String, Bytes, Array, Object) with strict typing rules
- **Run-based data isolation**: git-like branches for isolating agent sessions and experiments
- **OCC transactions**: optimistic concurrency control with snapshot isolation and read-your-writes semantics via the `Session` API
- **Three durability modes**: None, Buffered (default), and Strict
- **Write-ahead log (WAL)**: CRC32-checked entries for crash recovery
- **Snapshots**: periodic full-state captures for bounded recovery time
- **Run bundles**: export/import runs as portable `.runbundle.tar.zst` archives
- **Hybrid search**: BM25 keyword scoring with Reciprocal Rank Fusion across primitives
- **Vector store**: collection management, similarity search (Cosine, Euclidean, DotProduct), metadata support
- **JSON store**: path-level reads and writes with cursor-based pagination
- **Versioned reads**: `getv()`/`readv()` API for version history access
- **Typed Strata API**: high-level Rust API with `Into<Value>` ergonomics
- **Command/Output enums**: serializable instruction set for SDK builders
- **7-crate workspace**: core, storage, concurrency, durability, engine, intelligence, executor
