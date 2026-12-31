# #3596 — Space reclamation contract: root cause, design, and paired implementation + test slices

Status: **APPROVED 2026-09-26 — IMPLEMENTED 2026-09-28, with review follow-ups** (milestone 1.2.6, issues #3591–#3600; evidence on #3493). Every slice has merged; the ledger at the top of §4 records each PR and the follow-up fixes the slices surfaced. An external review of the implemented contract (2026-09-28) found one P1 and three P2 gaps; §4 "Review of the implemented contract" records each finding, its fix and where it stands, and the P1's own design is `docs/design/3643-timeline-segments.md`. The catalog entry is DUR-019 (`docs/audit/ENGINE_INVARIANTS.md`).

Provenance: three read-only exploration passes (maintenance executor and session lifecycle; the three reclaim proofs and branch topology; test harnesses and diagnostics) and three design passes (scheduling contract; multi-branch proofs and snapshot lifecycle; observability and tests), reconciled against measurements of the failing database. Every symbol below was verified on `main` @ `e95167d7`. Field tools used for the measurements live outside the repo (`/data2/strata-probe/tools/dbsize.py`); after slice 10 the product reports the same facts itself.

## 1. Context

A 1.2.5 durable-local database written through the Python SDK (`strata-turn`, 1,893,851 events, 79 MB CSV) weighed **952 MB**. The earlier storage-amplification work (#3492: Zstd tables, opt-in MVCC pruning) did its job — live tables are 250 MB at 65 B/row — but three reclaim paths never ran:

| component | bytes | status |
|---|---:|---|
| tables referenced by the branch manifest (3,833,395 rows = exactly the live count) | 250 MB | live |
| table objects referenced by nothing (59 files, 5.03 M rows; 5 byte-identical twins of live tables) | 331 MB | dead |
| checkpoint snapshots 1–5, superseded by snapshot 6 | 191 MB | dead |
| snapshot 6 (manifest-live) | 21 MB | live |
| WAL segments 11–14, all below the flushed commit except a 2.8 MB tail | 195 MB | dead |

Control runs (same SDK, fresh directories): write 6 s + immediate close → 47 MB table debt; write + 30 s idle + close → 0 table debt; reopen read-only + idle → nothing reclaimed; reopen + one append + idle → all reclaimed. A clean-close reload of the real CSV with 90 s idle still weighed 642 MB (249 live, 185 MB dead snapshots, 204 MB flushed WAL), and took 16.8 s to open because it replayed that WAL. The same CSV is 20 MB in DuckDB, 23 MB in LanceDB, 99 MB in SQLite (flat); the 1.89 M-row event-log shape is 74 / 84 / 262 MB.

Direction from the user: no per-issue patching; fix the root cause with a written design, then implement, with every implementation slice paired with its tests. Decisions taken with the user on 2026-09-26: the per-branch format extension ships in 1.2.6 (so the island shape from #3493 is fixed too), and a clean close checkpoints.

## 2. Root cause

**One sentence:** every reclaim family in the durable lifecycle has a sound proof and a working deleter, but reclamation is scheduled only as best-effort background work inside a write session and is discarded at every session boundary; and for engine-opened databases the one lever that can release WAL — the checkpoint — is disabled at close and blocked by a single-branch assumption that the engine's mandatory `_system_` branch always violates.

Verified mechanisms:

1. **Close cancels reclamation.** `LifecycleDurableLocalRuntime::finish_close` (`crates/storage/src/lifecycle/durable/close.rs`) begins with `cancel_pending_for_close`, which keeps only tasks whose policy is `MaintenanceClosePolicy::DrainBeforeClose`. All 15 production task constructors in `crates/storage/src/lifecycle/maintenance.rs` use `MaintenanceTaskPolicy::coalescing()` (close policy Ordinary); the drain-before-close policies are used only by tests. The close runner maps the quarantine sweep to a no-op (`quarantine_task_without_request`). `StorageRuntime::close_with_options` (`api/runtime/mod.rs`) stops the background workers (250 ms) *before* the lifecycle close, so no drain round runs during close either. The close-time checkpoint defers whenever any non-seeded branch exists (`non_seeded_branches_present`), which is always true with `_system_`.
2. **Open never wakes the worker; nothing wakes an idle runtime.** Bootstrap enqueues one `table_object_retention` mark on reopen (`durable/bootstrap.rs`), but `open_durable_with_owned_backend_handle` never calls `notify_background_drain`; `BackgroundRuntimeController::notify_drain` (`api/runtime/background.rs`) is the only wake and is reached only from commits, public enqueues and the WAL-growth trigger. There is no timer. A sweep deferred by a held read view does not re-queue. Reclaim is low-tier, serviced once per `LOW_TIER_SERVICE_INTERVAL = 4` upper-tier tasks (`api/runtime/maintenance.rs`), so a sustained write firehose starves it (59 orphans accumulated in 55 s).
3. **Snapshots are never pruned.** `CheckpointService::checkpoint` (`service/checkpoint.rs`) publishes the new snapshot and re-points the manifest; the previous object is never touched. `SnapshotService::prune_snapshots` exists but has no autonomous caller (only the storage-API verb, which no engine or CLI surface calls, and the dead close runner). Its retain-newest-N rule would also protect a crash orphan (a newer id the manifest never attested) forever. Recovery loads only the manifest-attested snapshot (`recover_checkpoint`), so every other snapshot is pure garbage.
4. **WAL: the checkpoint is the only lever for an engine database, and it is blocked.** `wal_retention_watermark = max(snapshot_watermark, flush_watermark)`. The flush-watermark path cannot help: every engine database has two active branches (product default `[0x01;16]`, the storage-seeded branch; `_system_` `[0xf0;16]`, an independent root that receives every control-plane commit and in a typical session never flushes), so (a) the seven flush-watermark paths in `durable/maintenance.rs` that require `active_branch_ids() == vec![initial_branch_id]` never pass, and (b) even a multi-branch flush watermark would be pinned near zero by `_system_`'s unflushed control rows — excluding them is unsound (they would be lost with the truncated WAL). The checkpoint captures every branch's delta and is sound; but it runs only from the WAL-growth burst at 256 MiB retained (`lifecycle/config.rs`), never at close (mechanism 1), and for a database whose user branches have flushed it structurally defers forever (`non_seeded_branch_has_durable_base` in `lifecycle/checkpoint.rs`, the orphaned-delta guard) until recovery has a durable per-branch record of which branches hold a table-manifest base — which needs a format extension (`docs/architecture/archive/implementation-plans/storage-testing/multi-branch-orphaned-delta-recovery-gap.md`). In the 952 MB database retained WAL after snapshot 6 was 195 MB < 256 MiB, so no further checkpoint was attempted; in the 300 K-event repro none ran at all.
5. **Near-miss hazard.** The checkpoint delta (active + frozen memtable rows of every branch) is capped at `MAX_MATERIALIZED_SNAPSHOT_PAYLOAD_BYTES = 64 MiB` (`format/snapshot.rs`, cumulative over the container) while the active memtable rotates at `MAX_ACTIVE_ROTATION_BYTES = 64 MiB`; snapshot 5 was 62 MB. A breach is a hard `FormatError::InvalidLength` that fails the checkpoint and freezes the watermark; nothing bounds the delta first.
6. **Nothing is observable and nothing is gated.** Storage computes reclaim facts in memory (`DiagnosticsOutcome`) but the engine surfaces only control-plane health; the only byte counters are process-global `perf-trace` statics; no CI test asserts on-disk footprint; the DST simulation drains maintenance but never checks bytes.

Not the cause: table compression (already Zstd), MVCC version retention (append-only workload), the 64 MiB cap (no checkpoint was attempted after snapshot 6), or the loader's unclean exit (the clean-close control reproduces everything except the orphan count).

## 3. Design: the space-reclamation contract (new catalog entry DUR-019)

The proofs stay exactly as they are (COW-001, ARCH-005, ARCH-009, CMP-004, MVCC-009, DUR-016). The redesign changes **when** reclamation runs, **what a clean close does**, adds the per-branch durable record that lets the checkpoint run for every database shape, and makes all of it observable through one canonical path.

### 3.1 Session contract

| phase | what runs | what must not run | mechanism |
|---|---|---|---|
| **Open** (`OpenedExisting`) | after recovery returns, one reclaim-only *wake* (arm, never inline): table-object mark → quarantine sweep → purge; snapshot `ReconcileToAttested` prune; a purge of quarantine a prior session staged and never purged (#3626) | flush, checkpoint, flush-watermark, WAL truncation, rewrite (DUR-018); nothing inline in `open` | `notify_background_drain(Low)` after the runtime slot exists; per-database `ReclaimOnlyScope { Active, Inactive }` (Active until the first commit) consulted by pure `drain_scope_admits_upper_tier` in `start_next_background_step` |
| **Operation** | post-publish marks (existing); debt-aware low-tier service; after every `Completed` checkpoint: `Superseded` snapshot prune + WAL truncation (existing follow-up); growth-burst checkpoint with a bounded delta | — | `should_service_low_tier(upper_since_low, floor, debt_bytes, threshold)` replaces the fixed 1-in-4; `snapshot_pruning(Superseded)` enqueued from `run_checkpoint_follow_ups`; `checkpoint_delta_cap_decision` + flush-first |
| **Idle** | edge-triggered quiescence wake while reclaim is owed; re-arms reader-deferred sweeps | periodic empty polls (BS5.3) | `reclaim_owed` flag on the runtime; `quiescence_should_arm(round, close_requested)`; one delayed Low drain on the `MaintenanceClock` (deterministic under the manual clock), cancelled by `close_requested` |
| **Close** (clean) | 1 stop workers (250 ms) → 2 cancel non-drainable tasks → 3 bounded object-reclaim drain (fresh mark, inline sweep, purge) → 4 flush every branch whose unflushed delta ≥ 64 KiB into tables (#3625; snapshot rows are uncompressed) → close checkpoint: multi-branch collector under `checkpoint_structural_deferral`, delta bounded by flush-first, WAL truncated with the snapshot proof, `Superseded` prune → 5 quiesce, `wal.close()`, release | — | reclaim kinds get `coalescing_drain_before_close()` via one `close_policy_for_kind`; the close runner gains a real sweep arm reusing `DurableTableObjectSweepRunner`; `StorageCloseOptions::reclaim_budget: ReclaimBudget { Disabled, Bounded(Duration) }` default `Bounded(500 ms)`; close checkpoint = `checkpoint_with_options(truncate_wal_after_checkpoint = true)` |
| **Crash / drop without close** | nothing; the next open reconciles | — | deliberate boundary: no `Drop`-based reclaim |

Result for the user's shape: a clean close leaves live tables + one small snapshot (the last delta) + an empty-or-tiny WAL, and the next open replays nothing. Every deferral has exactly one retry path (the quiescence wake or one bounded re-mark); nothing spins.

### 3.2 Multi-branch checkpoint (the format extension)

- **Write:** every checkpoint records the set of branches that hold a durable table-manifest base (`owned_table_count() > 0`) as a **new snapshot section kind** (proposed `SNAPSHOT_FLUSHED_BRANCHES_SECTION_KIND = 4`; payload `u32 count || 16-byte branch ids`). Section kinds are extensible: `validate_section_kind` rejects only 0 and recovery skips unrecognized kinds. No database-manifest version bump; one new golden vector.
- **Recovery:** Phase 1 (`lifecycle/recovery.rs`, seeded branch) and Phase 2 (`durable/bootstrap.rs::recover_per_branch_table_manifests`, non-seeded branches) drive orphan detection off the recorded set: a member whose table manifest is present combines as today; a member whose manifest is absent is an orphaned delta → discard its installed snapshot rows, recover its WAL-contiguous prefix, record `RecoveryFaultKind::MissingTableManifestBase` (DataLoss health); a non-member is a self-contained full snapshot → keep.
- **Lift:** remove `non_seeded_branch_has_durable_base` from `checkpoint_structural_deferral` and the stricter `non_seeded_branches_present` predicate from the close path; keep `any_branch_holds_unmaterialized_inherited_layers` (fresh-fork window, #2798; deleted 2026-12-31 with the whole registry, #3916). The guard regression `multi_branch_checkpoint_defers_so_lost_non_seeded_manifest_recovers_cleanly` flips to "checkpoint completes and recovery is clean per branch".
- **Dropped:** the multi-branch flush-watermark path (#3598's naive fix). Unsound to exclude `_system_`, pointless once the checkpoint runs, and would need the heavier database-manifest bump. #3598 is retitled to the close/multi-branch checkpoint fix.

### 3.3 Bounded checkpoint delta

`publish_checkpoint_rows` builds its sections (row delta, retained timeline, extras) and measures their total against the request's cap with the pure `checkpoint_delta_cap_decision(total_payload, cap) -> { Fits, MustFlushFirst }` — the same `>` rule the container encoder enforces, so exactly the cap still fits — **before** anything is published. `MustFlushFirst` returns a typed `LifecycleCheckpointStatus::DeferredDeltaExceedsCap` carrying the measured bytes; nothing is published, no id is consumed, no follow-up runs. It is deliberately **not** a `CheckpointStructuralDeferral` variant: that registry exists so every enqueue site can cheaply evaluate the same catalog-level predicate, and a size-based decision is only knowable after the sections are built. On the deferral the runtime chains a flush and a retried checkpoint with the same options, once per visible version, on all three checkpoint paths (sync runner, background publish step, explicit verb). **Until slice 12 the chained flush is scoped to the seeded branch:** flushing a non-seeded branch gives it a durable table base, which trips the orphaned-delta guard and would block every later checkpoint (for `_system_` that would be a regression on the common shape). Slice 12 lifts that guard and switches the chain to a global flush so a non-seeded branch's bloat drains too. The 64 MiB cap stays (DUR-017: bounded recovery decode).

### 3.4 Snapshot prune modes

`SnapshotPruneMode { Superseded, ReconcileToAttested }`. `Superseded` deletes `id < manifest_live_id` — never `id ≥ live`, so it is safe against an in-flight publish — and runs after every `Completed` checkpoint and at close. `ReconcileToAttested` deletes every `id != attested_id` and runs only in the open reclaim window, where no publish is in flight, reclaiming crash orphans. Both require the existing Complete retention proof (`build_retention_proof_from_facts`) and never delete the attested snapshot. The explicit newest-N verb stays for callers.

### 3.5 Observability (one canonical path)

The bytes the CLI prints, the SDK returns, the DST oracle asserts, the ratchet gates and the field check reports are the same facts from storage `diagnostics()`; `dbsize.py` becomes a cross-check only.

- **`ReclaimLedger`** (per runtime, `crates/storage/src/lifecycle/reclaim_ledger.rs`): last mark/sweep/purge/prune/truncation as `ReclaimEvent { outcome: ReclaimOutcome, reason: ReclaimDeferralReason, bytes_reclaimed, objects_affected, at_version }` (typed, never text), last-known orphan bytes with `as_of`, last quarantine bytes, pending reclaim tasks, last idle/open wake. Fed by a pure, truth-tabled `classify_reclaim(&MaintenanceSummary)` at each runner's completion site. Replaces the `perf-trace` statics as the product surface (rule 9).
- **`DiagnosticsDetail { Live, Audit }`** on `DiagnosticsRequest`; `DiagnosticsFootprintReport` (Live, zero I/O: live table bytes via a new `LifecycleDurableTableCatalog::total_object_bytes()`, WAL retained/active bytes + watermark, live snapshot id, ledger last-knowns; Audit, opt-in I/O: fresh orphan mark, per-snapshot bytes and superseded count, quarantine inventory, per-segment WAL reclaimable-vs-tail) and `DiagnosticsReclaimReport`; the never-filled `DiagnosticsQuarantineReport` gets populated; cache mode = unsupported.
- **Engine:** `PersistenceAdapter::storage_diagnostics` passthrough (Global scope covers both branches) → canonical `AdminService::storage_footprint(branch, FootprintDetail)` → `Database::storage_footprint`. D4 public types (`StorageFootprint`, `StorageFootprintOptions`, `StorageReclaimStatus`, `ReclaimEvent`, `ReclaimOutcome`, `ReclaimDeferralReason`, `FootprintDetail`; `#[non_exhaustive]`) with `stratadb` facade re-exports. Testkit seam `DurableLocalOpenOptions::with_maintenance_scheduling_policy_for_test` (named feature, mutation `exclude_re`).
- **Wire:** `admin.storage` (`strata . admin storage [--audit]`), `admin.metrics` as the template: `Command::Storage`, `Output::Storage(AdminStorage)` (as shipped: the live and audit byte facts — `live_table_objects/bytes`, the WAL facts, `unreferenced_*`, `quarantined_*`, `snapshot_*`, `superseded_snapshot*`, `wal_reclaimable_bytes`, `wal_tail_bytes`, `total_bytes`, `audit` — and a nested `reclaim` object carrying the last pass of every reclaim family, the running totals and `pending_reclaim_tasks`); `admin.yaml` entry with `as: size` display; prose, example, fixtures, full IDL chain, `admin.txt` golden, Python SDK vendoring.

## 4. Slices: implementation and tests executed together

### Ledger

| slice | PR | merged |
|---|---|---|
| 0 design document | #3601 | `571e65db` |
| 1 `ReclaimLedger` | #3602 | `b4ecc0b1` |
| 2 footprint diagnostics | #3613 | `2161d238` |
| 3 close object-reclaim drain | #3610 | `12c1285d` |
| 4 open reclaim-only wake | #3606 | `8d49c2a5` |
| 5 snapshot prune modes | #3611 | `cd895ed9` |
| 6 bounded checkpoint delta | #3604 | `d0318b08` |
| 7 close-time checkpoint | #3615 | `c24f1cbd` |
| 8 quiescence wake and fairness | #3616 | `acb51ba8` |
| 9 engine surface | #3620 | `d3b84ce7` |
| 10 `admin.storage` command | #3621 | `ad6461d7` |
| 11 flushed-branch-set snapshot section | #3605 | `e9e26c90` |
| 12 per-branch orphan recovery | #3618 | `b6d58f13` |
| 13 DST footprint oracle | #3624 | `3201aecd` |
| 14 footprint ratchet | #3628 | `c752cae8` |
| 15 catalog and docs | this PR | — |

Fixes the slices surfaced, each its own PR:

| issue | found by | PR | merged |
|---|---|---|---|
| #3612 reopened checkpoint allocator collides with a crash-orphan snapshot | slice 5 | #3617 | `626ee64d` |
| #3626 quarantine a prior session left is never purged | slice 14 ratchet | #3627 | `b3171fcf` |
| #3625 checkpoint snapshots uncompressed (3.5× for a never-flushed database) — the close now flushes a delta ≥ 64 KiB first | slice 14 ratchet | #3630 | `d1a84a9d` |
| #3622 snapshot prunes reported 0 bytes | slice 13 | #3631 | `930ac6f3` |
| #3619 live tier kept purged objects; freed bytes counted twice | slice 9 | #3632 | `a6b8fec7` |

Follow-on work in milestone 1.2.6, after the slices:

| issue | change | PR | merged |
|---|---|---|---|
| #3594 event records stored both hashes as JSON number arrays (~230 B/event) | event record format v2: the two hashes as 64 raw bytes ahead of the JSON body; v1 still decodes. Events 0.627× → 0.457× logical on disk | #3635 | `92303baa` |
| #3595 every append rewrote the ~790 B event-log head (per-type JSON summaries) | event-log head v2: a fixed 51-byte record; `list_types` reads the type index; v1 heads still decode; `put_count` unchanged. One event per commit 1.056× → 0.842× | #3636 | `552c524d` |
| #3629 recovery silently skipped unknown snapshot section kinds (spec §13 rule 6) | recovery refuses an unknown kind as typed `RecoveryCorruption` | #3638 | `0db84cf2` |
| #3633 public rustdoc linked to private items | three links fixed; the `check` job builds rustdoc strictly for the six published crates | #3637 | `91f48456` |
| #3047 an off-lock reader hit a table object reclaim had deleted | defense: the mark also pins every table the current published views reference. The race itself is not reproduced; #3047 stays open with #3048 (loom) | #3639 | `634a16cc` |

Compatibility note for the 1.2.6 release: a 1.2.5 binary cannot read events or event-log heads a 1.2.6 binary writes (#3594, #3595), nor timeline segments (#3643); upgrading is one-way. 1.2.6 stays a patch release (decision 2026-09-28: version tiers follow product significance, not format compatibility), so the format itself must stop a downgrade: the database manifest is written at format version 3, which a 1.2.5 binary refuses at open without writing (#3658). The CHANGELOG entry must say so, and the release runbook checks the refusal before tagging.

### Review of the implemented contract

An external review of #3596 (2026-09-28) verified the contract against the code and found four gaps. Each was reproduced on `main` before it was filed, and each fix carries the review's own regression test (renamed).

| finding | severity | the gap | fix | PR | status |
|---|---|---|---|---|---|
| #3643 | P1 | The retained timeline (the only durable record of retained history since W3.1c) counted toward the 64 MiB checkpoint payload cap, and flushing cannot shrink it. Past about 2.8 M retained commits every checkpoint deferred forever: the watermark froze, the WAL was never reclaimed, and a clean close could not checkpoint. | The timeline moves into sealed segment objects (`timeline/<snapshot>/<ordinal>`, 65,536 entries each) that the snapshot references in a new kind-5 section. Sealed once, shared across forks, and reclaimed by the snapshot prune rules. Design: `docs/design/3643-timeline-segments.md` | #3653 (design, merged `f154bc0c`), #3654 (merged `7a6ab80e`), #3656 (merged `4edd5935`), #3657 (merged `9c7b7b72`) | merged; amended for the second review below |
| #3644 | P2 | `ReclaimBudget::Disabled` and a zero budget still ran reclaim tasks already queued before the close. | The close budget governs queued drain-before-close tasks too (`drain_for_close_within`, `close_starts_reclaim`, one clock shared with the seeded drive). | #3648 | merged `d65bc422` |
| #3645 | P2 | A reader released after the quiet period's one idle wake left reader-deferred debt until the next write or open. | A per-runtime view-release signal re-arms the debounced idle wake when the last retired view is released while reclaim waits on a reader. The slot removes the waker at shutdown. | #3651 | merged `57b76543` |
| #3646 | P2 | The Audit footprint counted a superseded table in both live tables and unreferenced objects, so `total_bytes` overstated the disk. | The audit subtracts unreferenced objects the catalogue still lists (`disjoint_live_tables`), so every file lands in exactly one family. | #3647 | merged `551bb800` |

Found while fixing them:

| issue | what | PR | status |
|---|---|---|---|
| #3658 | Nothing stopped a 1.2.5 binary from opening a 1.2.6 database and half-reading it. Reproduced with the released binary: `event list` reported data loss, history lost every wall-clock instant, and 1.2.5 would write into it. The manifest is now written at format version 3 (0 and 2 are reserved as pre-V1). A writable open upgrades a version-1 manifest after recovery succeeds and before the first write. **1.2.6 release blocker.** | #3660 | merged `dc05657f` |
| #3659 | A too-new database is refused as a retryable `unavailable.engine.persistence`; it should get a clear, non-retryable code. | — | open, not a blocker |

A second external review (2026-09-28) confirmed all four fixes against the combined, unmerged stack: the original five regression tests pass. It found two new reclamation defects in the #3643 segment implementation before slice 2 merged. Both are fixed in slice 2 itself, and #3657 amends the #3643 design (§2.6, §2.8).

| issue | severity | what | fix | PR | status |
|---|---|---|---|---|---|
| #3661 | P1 | A checkpoint whose final manifest replacement reported uncertainty, but did become visible, left the cached live segment set describing the previous snapshot. The queued open `ReconcileToAttested`, which has no sealing-id bound, then deleted the new snapshot's live segment, and a strict reopen refused. GC created the missing-segment state that recovery rightly rejects. **Release blocker.** | The live set is keyed by the snapshot id it describes. Every segment prune, the fork dedup and the Audit footprint resolve references for the id the manifest attests at their own proof, reloading from that snapshot on a mismatch and deleting nothing if it cannot be read. | #3656 | merged `4edd5935` |
| #3662 | P2 | A first checkpoint that died after publishing segments and before its snapshot left segments with no attested snapshot. Both the open enqueue and the prune required one, so a read-only reopen never reclaimed them. | The open reconcile is enqueued on every `OpenedExisting`. A proof incomplete *only* because no snapshot exists lets `ReconcileToAttested` delete every segment (`snapshotless_segment_reconcile`). Any other missing fact, or a health block, deletes nothing. | #3656 | merged `4edd5935` |

The review's point, which carries past this fix: tests that separately prove segment reuse, ordinary pruning and strict missing-segment refusal do not prove that GC cannot *create* the missing-segment condition. Each new publish-uncertainty outcome needs a test that composes it with the reconcile that follows.

A third external review (2026-09-29) confirmed all seven earlier regressions fixed and found one more P1 in the same composition:

| issue | severity | what | fix | PR | status |
|---|---|---|---|---|---|
| #3671 | P1 | Reclaim acted on the **visible** database manifest. After `VisibleDurabilityUnconfirmed` (the rename happened, the directory sync failed) a crash may restore the previous manifest, and by then the open reconcile had deleted its snapshot and segments; the visible watermark could also release WAL the older manifest replays. **Release blocker.** | Every destructive reclaim (snapshot and segment prunes, all WAL truncation) reads the manifest through `ManifestDurabilityGate`. It acts only on a manifest confirmed durable in this session: a durable re-publish of its bytes, or a `Completed` checkpoint's own publish. An unconfirmed manifest proves nothing, so nothing is deleted, and the deferral reports the fault. | see #3671 | open |

Flaky tests filed along the way, none caused by these fixes: #3649 (a close test's 1 s wall-clock bound), #3650 (one unreproduced `stress_random` row divergence under full-suite load), #3652 (the drain fixed-point flake, a third recurrence), and #3655 (an event-range test assumes no event lands 10–11 µs apart).

Every slice is one PR: its implementation and its tests land together, TDD (red first), with the invariant check and review before merge, ≤ 1,500 LOC. Storage-level tests open a **two-branch** runtime (an empty non-seeded root beside the seeded branch, mirroring `_system_`) under `DeterministicInline` with the manual clock; engine-level tests get the real topology for free. Tests assert typed outcomes and byte facts read from `diagnostics()`, never display text and never a directory walk. Every pure decision fn is truth-tabled and has a call-site test (mutation gate). Existing tests that pin the old contract are rewritten in the slice that changes the contract, never deleted. Fault-injection tests (`-p strata-storage --features fault-injection`) ride the slice they cover.

Landing order: 0 → 1 → 2 → {3, 4, 6, 11} in parallel worktrees → 5 → 7 (the user's 952 MB shape is fixed here) → 8 → 9 → 10 → 12 (island shape) → 13 → 14 → 15.

### Slice 0 — Design document
- **Implementation:** commit this document to `docs/design/3596-space-reclamation-contract.md`; link it from #3591–#3600 and #3493.
- **Tests:** none (docs). Exit: PR merged.

### Slice 1 — `ReclaimLedger` (storage) · #3599
- **Implementation:** `lifecycle/reclaim_ledger.rs` with `ReclaimOutcome`, `ReclaimDeferralReason`, `ReclaimEvent`, `ReclaimLedger`; owned by the durable runtime (`durable/bootstrap.rs`); pure `classify_reclaim(&MaintenanceSummary) -> ReclaimEvent`; recording at the sweep, purge, snapshot-prune and WAL-truncation completion sites in `durable/maintenance.rs`.
- **Tests:** `classify_reclaim_truth_table` (every outcome/reason cell); `sweep_completion_records_ledger`, `purge_completion_records_ledger`, `prune_completion_records_ledger`, `truncation_completion_records_ledger` (call sites); `ledger_is_per_runtime` (two runtimes in one process never share values).
- **Exit:** ledger populated by every reclaim runner; no wire change; invariants: none affected.

### Slice 2 — Footprint diagnostics (storage) · #3599
- **Implementation:** `DiagnosticsDetail { Live, Audit }` on `DiagnosticsRequest`; `DiagnosticsFootprintReport` + `DiagnosticsReclaimReport` on `DiagnosticsOutcome` (`api/diagnostics.rs`); `LifecycleDurableTableCatalog::total_object_bytes()`; populate `DiagnosticsQuarantineReport`; Live/Audit wiring in `durable_diagnostics` (`api/runtime/mod.rs`), cache = unsupported; pure `footprint_for_detail`.
- **Tests:** `live_tier_does_no_io` (backend op counter unchanged), `audit_tier_matches_sweep_inputs` (audit orphan set == the mark's `QuarantineCandidate` set), `quarantine_report_is_populated`, `total_object_bytes_sums_catalog`, `superseded_snapshot_count_and_bytes`, `wal_reclaimable_vs_tail_split_matches_delete_covered_segments`, `cache_runtime_reports_unsupported`.
- **Exit:** a storage test can observe orphan/snapshot/WAL/quarantine facts without parsing files (this is what every later slice asserts on).

### Slice 3 — Close object-reclaim drain · #3596
- **Implementation:** pure `close_policy_for_kind(kind) -> MaintenanceClosePolicy` as the single source; reclaim constructors (`table_object_retention`, `quarantine`, `purge_quarantine`, `snapshot_pruning`/`retention`) → `coalescing_drain_before_close()`; flush/checkpoint/flush-watermark/WAL-truncation/rewrite/preheat stay Ordinary; the close runner's `Quarantine` arm runs the inline `DurableTableObjectSweepRunner`; `finish_close` seeds one fresh mark and drives mark→sweep→purge under `close_reclaim_should_continue(elapsed, debt_remaining, sweep_deferred)`; `StorageCloseOptions::reclaim_budget: ReclaimBudget { Disabled, Bounded(Duration) }` default `Bounded(500 ms)`, threaded through `close_with_options` (engine passes defaults).
- **Tests:** `close_policy_for_kind_truth_table`; `close_reclaim_should_continue_truth_table`; `close_drains_bounded_reclaim` (orphans + quarantine debt → close → reopen → Audit: 0/0); `close_drain_is_time_bounded` (tiny budget → ledger `DeferredBudget`, next open finishes); `close_drain_respects_reader_pin` (held view / COW child pin: object survives, reason `ReaderPinned`); `close_without_checkpoint_leaves_wal_tail` (WAL bytes unchanged across close in this slice); `disabled_budget_skips_the_drain`; fault `fault_during_close_drain_leaves_reconcilable_debt` (new `MaintenanceFaultPoint::DuringCloseDrain`: reopen healthy, debt reclaimed later, never double-counted). Renegotiated pins: `lifecycle/tests/maintenance.rs` close-cancel tests, `lifecycle/tests/close.rs`, `testkit/lifecycle/close.rs` → "drain the reclaim set, cancel the rest".
- **Exit:** write 6 s + immediate close → 0 table debt (the first control run). Invariants: DUR-017, DUR-018, CMP-004, ARCH-009, COW-001 HOLD.

### Slice 4 — Open reclaim-only wake · #3597
- **Implementation:** `notify_background_drain(Low)` in `open_durable_with_owned_backend_handle` after the slot exists, `OpenedExisting` only; `ReclaimOnlyScope { Active, Inactive }` on the runtime (`durable/bootstrap.rs`), cleared on the first commit-apply; pure `drain_scope_admits_upper_tier(scope)` and `reclaim_only_scope_after_open(disposition)`; gate in `start_next_background_step` (`api/runtime/maintenance.rs`); ledger `last_open_wake`.
- **Tests:** both truth tables; `open_wakes_worker_and_reclaims` (planted orphans, reopen, no writes → orphans 0; snapshot id and flush count unchanged); `read_only_open_reclaims` (the field repro); `open_call_reclaims_nothing_inline` (footprint immediately after open == pre-open debt; DUR-018 oracle); `created_open_enqueues_nothing`; `upper_tiers_refused_while_reclaim_only_scope_active` (a wrongly enqueued flush does not run until the first commit); fault `fault_during_open_reconcile_stays_healthy` (new `DuringOpenReconcile`).
- **Exit:** reopen read-only + idle → all prior debt reclaimed (the second control run). Invariants: DUR-018 STRENGTHENED (scope enforced in the model), COW-001 HOLDS.

### Slice 5 — Snapshot prune modes + chaining · #3592
- **Implementation:** `SnapshotPruneMode { Superseded, ReconcileToAttested }` (`lifecycle/retention.rs`, `service/snapshot/listing.rs`); pure `superseded_snapshot(id, live)` and `reconcilable_orphan(id, attested)`; `Superseded` enqueued from `run_checkpoint_follow_ups` on `Completed` only; `ReconcileToAttested` enqueued at open (runs under slice 4's wake); both admitted by slice 3's close drain; explicit newest-N verb unchanged; ledger `last_snapshot_prune`.
- **Tests:** both truth tables; `snapshot_prune_after_completed_checkpoint` (N checkpoints → one snapshot on disk); `snapshot_prune_never_touches_id_at_or_above_live` (planted higher-id object survives `Superseded`); `snapshot_prune_protects_manifest_live`; `uncertain_checkpoint_enqueues_no_prune`; `open_reconcile_deletes_non_attested_snapshots`; `lossy_recovery_prunes_nothing`; fault `fault_during_snapshot_prune_keeps_live_snapshot` and `fault_between_snapshot_publish_and_manifest_repoint_is_reconciled` (orphan-newest); `as_of_read_after_snapshot_prune` in `api/tests/fork_reopen.rs` (retained version reads; pruned version raises `RetainedHistoryUnavailable`, never clamps).
- **Exit:** the 191 MB class is reclaimed at the next checkpoint or close. Invariants: MVCC-009, DUR-018 HOLD.

### Slice 6 — Bounded checkpoint delta · #3593
- **Implementation:** pure `checkpoint_delta_cap_decision(total_payload, cap) -> { Fits, MustFlushFirst }` evaluated in `publish_checkpoint_rows` on the built sections before publish; `LifecycleCheckpointStatus::DeferredDeltaExceedsCap` with the measured `delta_payload_bytes` (a separate data-dependent status, not a `CheckpointStructuralDeferral` variant); `LifecycleCheckpointRequest::delta_cap_bytes` (default = the format ceiling, test-lowerable) threaded from the runtime; `chain_flush_and_checkpoint_after_delta_cap` once per visible version (`should_retry_checkpoint_after_delta_cap`) on the sync runner, the background publish step and the explicit verb; the chained flush is seeded-branch-scoped until slice 12 (see §3.3); cap constant unchanged.
- **Tests:** `checkpoint_delta_cap_decision_truth_table` (0, cap−1, cap, cap+1, max) and `should_retry_checkpoint_after_delta_cap_truth_table`; `over_cap_delta_defers_flushes_first_then_checkpoints` (typed deferral, `[Flush, Checkpoint]` chained, nothing published, retry completes after the flush); `delta_cap_retry_chains_once_per_visible_version` (a 1-byte cap chains once, never twice at the same version, re-arms after a commit); `explicit_checkpoint_over_cap_defers_with_measured_delta_and_chains_flush`; `api_background_checkpoint_over_cap_flushes_first_then_completes` (off-lock path under real workers); `delta_cap_chain_flushes_only_the_seeded_branch_while_the_multi_branch_guard_stands` (bloat on a non-seeded branch stays deferred without gaining a base — flipped by slice 12); `recovery_budget.rs` envelope and `background_scale` WAL bound unchanged.
- **Exit:** a checkpoint can never fail on the payload cap. Invariants: DUR-017 HOLDS (strengthened: the write side now mirrors the decode ceiling), DUR-009 exception documented in slice 15.

### Slice 7 — Close-time checkpoint · #3598 (retitled)
- **Implementation:** the close runner uses `checkpoint_structural_deferral` + the multi-branch collector `checkpoint_durable_runtime_with_budget` instead of `non_seeded_branches_present`; the close checkpoint request carries `truncate_wal_after_checkpoint = true` (existing follow-up truncates with the snapshot proof) and is followed by the `Superseded` prune; pure `close_checkpoint_decision(deferral, delta_decision)`; ordering: object drain → checkpoint → quiesce; `recovery_budget.rs::phase_seed` exits the process without `close()` (a big WAL tail is the crash scenario), envelope assertions unchanged.
- **Tests:** `close_checkpoint_decision_truth_table`; `clean_close_checkpoints_multi_branch_and_truncates` (two branches incl. an unflushed empty root: one snapshot covering both, WAL ≤ tail, reopen replays 0 records); `close_checkpoint_defers_in_fresh_fork_window`; `close_checkpoint_defers_with_flushed_non_seeded_branch` (until slice 12, then flipped); `close_checkpoint_deferral_leaves_wal_intact`; fault `fault_during_close_checkpoint_leaves_wal_intact` (new `DuringCloseCheckpoint`: no covered segment deleted before the manifest re-point); `recovery_budget.rs` seeds by crash-exit and stays green; engine-level `clean_close_then_reopen_replays_nothing`.
- **Exit:** the user's shape (952 MB / 642 MB control) reclaims to ≈ 250 MB live + one small snapshot + near-empty WAL at every clean close. Invariants: DUR-017 (bounded delta), DUR-018 (operation-time), ARCH-008, COW-001 HOLD; the gap doc's guard remained for flushed non-seeded branches until slice 12 lifted it.

### Slice 8 — Quiescence wake, reader re-arm, debt-aware fairness · #3591
- **Implementation:** `reclaim_owed` on the runtime (set at post-publish marks, reader-deferred sweeps, capped sweeps; cleared by a clean mark); drain round returns `reclaim_owed`; pure `quiescence_should_arm(round, close_requested)` and `quiescence_deadline(last, debounce)`; one delayed Low drain on the `MaintenanceClock`, cancelled by `close_requested` (`api/runtime/background.rs`); `quiescence_debounce` in `lifecycle/config.rs`; pure `should_service_low_tier(upper_since_low, floor, debt_bytes, threshold)` with a cheap `suspected_debt_bytes` counter at publish/mark/purge sites replacing the fixed interval (still gated by `has_pending_low_tier_maintenance`); ledger `last_idle_wake`.
- **Tests:** all three truth tables; `idle_quiescence_wake_retries_reader_deferred_sweep` (drop the reader, advance the manual clock past the debounce, sweep completes with no commit); `clean_idle_db_arms_no_wake`; `quiescence_wake_is_cancelled_at_close`; `sustained_writes_keep_reclaim_live_under_debt` (continuous commits + debt over threshold → reclaim runs before the 1-in-4 floor); `empty_queue_runs_no_mark_scan`; `deferred_reclaim_has_one_retry_path` (no queue growth).
- **Exit:** debt is reclaimed within one debounce of the writer going idle, and stays bounded under a firehose. Invariants: BS5.3, #2524, DUR-018 HOLD.

### Slice 9 — Engine surface · #3599
- **Implementation:** `PersistenceAdapter::storage_diagnostics` passthrough; canonical `AdminService::storage_footprint(branch, FootprintDetail)`; `Database::storage_footprint`; D4 types + `stratadb` facade re-exports (reviewer approval flagged in the PR); `DurableLocalOpenOptions::with_maintenance_scheduling_policy_for_test` behind the named test feature with a mutation `exclude_re`.
- **Tests:** `storage_footprint_covers_both_engine_branches`; mapping fns truth-tabled; `published_surface` facade parity green; `testkit_seam_is_gated` (feature-matrix `cargo hack` powerset clean); engine `crates/engine/tests/storage_footprint.rs::footprint_after_write_close_reopen` (write, close, reopen read-only, reopen with a write; at every stage: orphans 0, superseded ≤ 1, WAL ≤ one segment above the watermark, quarantine empty).
- **Exit:** the engine-level footprint test exists and passes against slices 3–8. Invariants: rule 32/33 surface review.

### Slice 10 — `admin.storage` command · #3599
- **Implementation:** executor `Command::Storage`/`Output::Storage(AdminStorage)` + dispatch + convert; IDL `admin.yaml` entry (`read.summary`, `as: size` display), prose, example, DTO inventory, request/response fixtures; full generate → verify chain; CLI `admin.txt` golden; Python SDK vendoring (`STRATA_CORE_REV`).
- **Tests:** the six IDL gates (`check`, `check-cli`, `check-docs`, `check-tests`, `verify-fixtures`, `verify-examples`) rc=0; generated conformance cases; `output_contract` golden; `corpus_replay` unchanged; feature-gated CLI preflight (`--features inference,testkit`) and `clippy -p strata-engine --all-features --all-targets`.
- **Exit:** `strata . admin storage --audit` reports the same numbers `dbsize.py` computes on the 952 MB copy (within rounding).

### Slice 11 — Flushed-branch-set snapshot section (write side) · #3598
- **Implementation:** `SNAPSHOT_FLUSHED_BRANCHES_SECTION_KIND = 4` + encode/decode module beside `snapshot_rows.rs`; collectors record branches with `owned_table_count() > 0`; threaded through `CheckpointRequest`; deferrals untouched; new golden vector.
- **Tests:** `flushed_branch_section_round_trips`; golden vector under `format_golden`; `checkpoint_records_branches_with_durable_base` (never-flushed branch absent, flushed branch present); `recovery_ignores_unknown_section_kind_still_holds`; format spec section added (`docs/spec/strata-storage-format-v1.md` §13).
- **Exit:** every new snapshot carries the set; old snapshots decode unchanged. Invariants: rule 13 (within-V1 extension) documented.

### Slice 12 — Per-branch orphan recovery + lift the deferrals · #3598 / #3493
- **Implementation:** pure `branch_recovery_disposition(in_set, manifest_present) -> { Combine, OrphanedDelta, FullSnapshot }`; Phase 1 and Phase 2 recovery driven by the recorded set (discard orphaned delta rows, recover the WAL-contiguous prefix, `RecoveryFaultKind::MissingTableManifestBase` → DataLoss health); remove `non_seeded_branch_has_durable_base` from `checkpoint_structural_deferral` and the close predicate; keep the fresh-fork deferral; switch slice 6's delta-cap chain to a **global** flush (`MaintenanceTaskScope::Global`, which the flush runner already drains across every active branch) so a non-seeded branch's bloat shrinks the delta too, and flip `delta_cap_chain_flushes_only_the_seeded_branch_while_the_multi_branch_guard_stands` to the completing behaviour.
- **Tests:** `branch_recovery_disposition_truth_table`; `lost_non_seeded_manifest_recovers_clean_prefix_with_data_loss_health`; `never_flushed_non_seeded_branch_keeps_full_snapshot`; flipped guard regression `multi_branch_checkpoint_completes_and_recovers_cleanly`; slice 7's `close_checkpoint_defers_with_flushed_non_seeded_branch` flipped to completes; fault `fault_dropping_non_seeded_manifest_after_multi_branch_checkpoint` (clean prefix, never a gap); DST multi-branch variant with flushed non-seeded branches (from slice 13's harness) green; engine-level island-shape test `two_user_branches_with_durable_bases_checkpoint_and_reclaim_wal`.
- **Exit:** the #3493 shape checkpoints and reclaims WAL. Invariants: ARCH-008, DUR-017, COW-001, CMP-004 HOLD; the gap doc status moves from "guarded" to "fixed".

### Slice 13 — DST footprint oracle and reclaim cadence · #3600
- **Implementation (harness):** `whole_db.rs` footprint oracle at `reconcile_after_reopen` and final quiesce via `diagnostics(Audit)`; `DbAction::ReclaimCadence` (idle ticks under the manual clock); a crash epoch between snapshot publish and manifest re-point; exact-facts pins `orphan_bytes_at_quiesce`, `superseded_snapshots_at_quiesce`, `reclaim_events`; non-vacuity requires `bytes_reclaimed > 0`.
- **Tests:** `simulation_whole_db` sweep green with the new oracle; `whole_db_sim_replays_bit_exact` kept; `whole_db_sweep_is_non_vacuous` extended; nightly soak dispatch and every job's conclusion read.
- **Exit:** the DST would have caught the 952 MB debt.

### Slice 14 — Engine footprint ratchet · #3600
- **Implementation (harness):** `crates/engine/tests/storage_footprint_ratchet.rs` in the per-PR `test` lane: fixed workload per primitive (KV/JSON/event/vector/graph) under `DeterministicInline`; asserts `orphan_bytes == 0`, `superseded_snapshots <= 1`, WAL bound, `total_on_disk / logical_bytes <= RATIO[primitive]` with named `const` ceilings; plus `footprint_strata_turn_load` (batched event appends under the real scheduler with bounded waits).
- **Tests:** the lane itself; a deliberately planted orphan makes it red (non-vacuity proof, then removed).
- **Exit:** a future regression of any reclaim family fails CI on the PR.

### Slice 15 — Catalog and docs
- **Implementation:** DUR-019 entry with its Audit instruction; DUR-018 amended (open wake arms only; clean-close checkpoint is operation-time); ARCH-009/CMP-004 notes on the close sweep; storage prose and CHANGELOG; gap doc status update.
- **Tests:** invariant-check run against the milestone range reports DUR-019 HOLDS by its own Audit instruction.
- **Exit:** milestone tail check per the release rule, then the 1.2.6 cut.

## 5. Cross-cutting verification

- Per slice, before push: the slice's tests; `cargo test -p strata-storage --lib` and the touched integration targets; `cargo test -p strata-storage --features fault-injection` (source guards and `lifecycle_closeout` live there); `cargo clippy -p strata-storage --all-features --all-targets -- -D warnings`; `cargo fmt`; engine slices add `cargo clippy -p strata-engine --all-features --all-targets`; slice 10 adds the IDL gate. Full workspace runs and `cargo mutants` only with the user's approval (standing rule); CI's mutation-on-diff gate is the arbiter.
- **Field verification after slice 10 (and again after slice 12):** on a fresh copy of `/data2/strata-probe/june-db-copy` (never the original): `strata . admin storage --audit` → ≈ 331 MB unreferenced, ≈ 191 MB superseded, ≈ 195 MB reclaimable WAL, cross-checked with `python3 /data2/strata-probe/tools/dbsize.py`; reopen read/write, idle 60 s, close → unreferenced 0, superseded ≤ 1, WAL ≤ tail, total ≈ 275 MB, reopen with no WAL replay. Clean reload of the June CSV through `strata_turn` with the fixed SDK → ≈ 250 MB live + one small snapshot + near-empty WAL (vs 642 MB today). Island shape: a two-user-branch database with flushed branches reclaims after slice 12. Numbers recorded in each PR and on the milestone.

## 6. Risks and boundaries

- Slice 12 is durability-critical (per-branch discard must compose with shared-WAL replay); isolate it, DST + crash harness before merge, invariant check on ARCH-008, DUR-017, COW-001.
- Close latency: bounded by `reclaim_budget` (object drain, default 500 ms) plus the delta cap (checkpoint); a debt-free close costs one inventory listing and a small checkpoint. `ReclaimBudget::Disabled` exists for latency-critical callers.
- DUR-018 keeps its meaning: the open wake arms the worker; reclaim runs during the session; a clean-close checkpoint is operation-time work. The catalog text is amended to say so (slice 15).
- D4 public types need reviewer approval (rule 32) and facade parity.
- Out of scope: version pruning posture (#3502 stays opt-in), event record format (#3594/#3595, after slice 15), the database-manifest version bump (not needed), the multi-branch flush-watermark path (dropped by design).
