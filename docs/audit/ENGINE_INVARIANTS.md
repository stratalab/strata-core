# StrataDB Engine Invariant Catalog

> **Purpose**: Durable specification of correctness properties for the StrataDB engine.
> Survives code refactors — anchored to architectural properties, not file paths or line numbers.
> Used as a standing audit checklist: after any significant change, verify the relevant invariants.
>
> **How to use**: Each invariant has an **Audit** instruction. Execute it against the current codebase.
> The instruction tells you *what to find*, not *where to find it*. If the code moved, the invariant
> still applies — just search for it.
>
> **Maintenance**: Update when the *architecture* changes, not when code is refactored.
> If a new compaction strategy is added, add invariants for it. If a function is renamed, do nothing.
>
> **Categories**: LSM (9), CMP (8), COW (9), MVCC (10), ACID (8), ARCH (20, one retired), SCALE (14), DUR (22), NAME (6) = 106 entries, 105 active
>
> **2026-08-19 V1 refresh**: a four-way audit of every entry against the post-promotion codebase
> re-anchored the pre-V1 families (LSM/CMP/COW/MVCC/ACID/ARCH/SCALE) to V1 mechanisms, retired
> ARCH-006 (its subject was removed), rewrote ACID-004/ACID-007 whose premises no longer exist,
> and added the post-promotion law (generation fencing, derived timeline, pruning proofs,
> deferred durability, the unresolved-durable gate). File anchors below are hints as of that
> refresh — the property, not the path, is the invariant.

---

## LSM — Storage Engine Invariants

### LSM-001: InternalKey sort order

Internal-key byte ordering MUST produce ascending order by
`(branch_id, space, storage_space_id, user_key)` and descending order by `commit_version`
within the same logical key. This is achieved by bitwise-NOT encoding of the version suffix
(`!version` big-endian). If this invariant is broken, every MVCC read, every merge
iteration, and every compaction produces wrong results.

**Audit**: Find the physical-key encoding (`format/key.rs`). Verify the version is inverted
before big-endian encoding and the prefix layout matches. Test:
`internal_key_sorts_newest_version_first_for_same_key`.

### LSM-002: Byte-stuffing roundtrip

The user_key encoding uses byte-stuffing (`0x00` → `0x00 0x01`, terminated by `0x00 0x00`) to preserve
lexicographic ordering for arbitrary binary keys. Encoding then decoding MUST produce the original
bytes for all inputs, including: empty input, input containing `0x00`, input containing `0x00 0x01`,
input ending with `0x00`.

**Audit**: Find `encode_escaped` and `decode_escaped`. Verify roundtrip correctness. Check that no
valid encoded sequence is a prefix of another (unambiguous parsing). Verify the terminator `0x00 0x00`
cannot appear within the encoded data.

### LSM-003: Read path level ordering

The point-read path MUST consider sources in this order: active memtable → frozen memtables
(newest first) → owned L0 tables (all of them) → L1 → ... → L{max} → inherited COW layers
(nearest ancestor first). Selection is version-max under the read bound, not first-match:
every candidate under the bound competes and the highest commit version wins; early exit is
legal only when no remaining source can hold a version above the already-selected one.
Within L0, ALL tables are consulted (their key ranges overlap); L0 file order is not
load-bearing for correctness.

**Audit**: Find the ordered point-candidate selection (`select_ordered_visible_point_candidate`,
`branch/read.rs`). Trace the source ordering and the early-exit predicate
(`remaining_max_commit <= selected_commit`). Verify no early return can skip a source whose
max commit version exceeds the current candidate's.

### LSM-004: Memtable rotation atomicity

When the active memtable exceeds its rotation threshold, the freeze-and-swap MUST be atomic
with respect to readers and writers. A reader must never see a state where an entry is in
neither the frozen nor the new active table. Writes into a frozen table MUST be impossible.
V1 enforces this structurally: `freeze(self)` consumes the mutable table by value and the
resulting `FrozenTable` has no insert surface (type-level prevention, stronger than a flag);
rotation runs under `&mut self` behind the runtime mutex, so no writer can race the swap,
and readers observe pre- or post-rotation snapshots only (DUR-002 covers the republish
ordering).

**Audit**: Find `rotate_active` (`branch/state/rotation.rs`) and `MutableTable::freeze`
(`table/mutable.rs`). Verify freeze consumes by value and `FrozenTable` exposes no mutation.
Verify rotation is reachable only under the runtime's exclusive access.

### LSM-005: Bloom filter correctness with rewritten keys

Bloom filters are built from `typed_key_prefix` bytes that include the branch_id. When a COW child
queries an inherited segment, it rewrites the key to the source's branch_id before probing. The
rewritten key MUST produce the exact same bytes that were used when building the bloom filter.
Any divergence causes false negatives — data silently invisible.

**Audit**: The bloom is built over encoded physical-key bytes (`physical_key_bytes()`,
branch_id included, commit suffix stripped — `TableBloomFilter::build`, `table/builder.rs`).
Verify the inherited-layer path rewrites the key (`rewrite_physical_key_branch`,
`branch/identity.rs`) BEFORE building the lookup/probe (`branch/read.rs`), producing bytes
identical to the source builder's. Note the pruning pin test is `perf-trace`-gated
(`branch_point_read_prunes_inherited_nonzero_levels_after_key_rewrite`).

### LSM-006: Block cache keying independence from branches

The block cache is keyed by `(table identity, block address)` where the table identity is the
immutable object-identity string — never a path, never the caller. Shared tables (accessed
from multiple branches via COW inheritance) MUST use the same cache entries regardless of
which branch is reading. Cache keys MUST NOT include branch_id.

**Audit**: Find `TableBlockCacheKey` (`table/cache.rs`) and its construction from
`TableCacheTableId::new(identity.as_str())` (`table/reader.rs`). Verify no branch reference
exists in the cache module. `table_cache_keys_use_table_identity_not_path` pins the
identity-not-path direction; `table_object_reader_service_shared_cache_hits_across_readers`
pins cross-reader sharing.

### LSM-007: Table object immutability

Once a table object (`tables/<branch>/<level>/<table_id>`) is published, it MUST NOT be
modified. Publication is create-only: the object publisher refuses an existing object,
installs via temp-write + fsync + no-clobber hard link, and all reads are positional against
the immutable object. Flush and compaction create NEW table objects; nothing rewrites an
existing one. Concurrent readers holding reader handles to old tables therefore always see
consistent data.

**Audit**: Verify `TableObjectService::publish_create` goes through
`ObjectPublisher::publish_durable_create` with `PublishMode::Create` (refusal on existing —
`backend/local_fs.rs`), and the install path uses no-clobber linking. Grep for any production
`set_len`/`truncate`/re-`write` on table objects outside test fault-injectors.

### LSM-008: Unique internal-key law

No two rows may share an identical encoded internal key `(physical key, commit version)`
within a memtable or across the sources of a compaction. Violations are hard
`DuplicateInternalKey` errors — never silently resolved — because MVCC candidate selection
depends on the pair's uniqueness. Byte-identical replay redundancy is the one legal
duplicate shape and is classified explicitly at the replay boundary (ACID-005), never
inside table machinery.

**Audit**: Verify the memtable insert rejects duplicate internal keys (`table/mutable.rs`),
sorted-unique validation runs at table build (`table/key.rs`), and compaction's global
duplicate pass fails closed (`table/compaction.rs`). A table install into a branch's local
stack (a snapshot install, a materialization's replacement tables; flush and compaction
installs do not run it) refuses a row the memtables or an owned table already hold
(`validate_install`, `branch/state.rs`). It asks only the owned tables whose internal-key
range overlaps the incoming table's (`table_internal_key_ranges_overlap`, #3911). That is
exact because a table's facts key range is its first and last rows' internal keys: an eager
reader's rows are checked strictly sorted and equal to it (`validate_filter_rows_match_facts`,
`table/reader.rs`); a lazy reader's object properties must equal its index's first and last
entries, index entries must be ordered and disjoint, and each block is checked against its
entry as it decodes (`format/table/artifact.rs`, `format/table/index.rs`,
`format/table/data.rs`). Level-1+ read pruning and level
non-overlap trust the same ranges. Tests: `table_internal_key_ranges_overlap_is_inclusive_over_internal_keys`,
`an_install_refuses_a_row_an_owned_table_its_range_meets_holds`, and under `perf-trace`
`snapshot_install_chunks_ask_no_owned_table`,
`snapshot_install_chunks_of_one_keys_versions_ask_no_owned_table`,
`an_install_asks_each_owned_table_its_range_overlaps` (`branch/tests/snapshot_install.rs`).

### LSM-009: Every durable table object is built with the lifecycle's builder config

Every table object a durable database writes is built with the lifecycle's table builder
config (`lifecycle_table_builder_config`): the configured codec (Zstd by default, #3499), a
bloom filter (W2.2), and the configured data-block byte target (B2). A table built with
`TableBuilderConfig::default()` instead is uncompressed and unfiltered: still correct to
read, because each block frame names its own codec, but larger on disk and slower to probe.
Until #3927 materialization did this, and a fork of a fork that materialized wrote 256 MB for
a 16 MB dataset.

Because the config decides an output's bytes, it is also part of the output's name wherever
names are derived rather than content-hashed (NAME-001): compaction folds it into its id hash
(#3469), and materialization into its output prefix (#3927).

**Audit**: Find the producers behind the two table-object publish paths
(`publish_or_load_existing` in `lifecycle/flush.rs`, `publish_or_load_rewrite_output` in
`lifecycle/rewrite_publication.rs`): flush, compaction (`with_table_builder_config` in
`lifecycle/compaction.rs`) and materialization (the required `table_builder_config` parameter
of `begin_durable_materialization_build`). Verify each builds with
`lifecycle_table_builder_config`. Verify every other production `TableBuilderConfig::default()`
is either a request default the durable lifecycle overrides, or builds in memory only (cache
mode, snapshot installs). Tests: `zstd_flush_shrinks_on_disk_tables_versus_uncompressed`,
`test_a_foreground_materialization_compresses_its_tables_with_the_configured_codec`,
`test_a_background_materialization_compresses_its_tables_with_the_configured_codec` and
`test_every_materialized_table_carries_a_bloom_filter` (`api/tests/maintenance.rs`).

---

## LSM — Compaction Invariants

### CMP-001: Tombstone preservation in non-bottommost compaction

A tombstone entry MUST NOT be dropped during compaction unless the compaction is bottommost
(no lower levels contain data for this key range). Dropping a non-bottommost tombstone resurrects
the entry it shadows in a lower level.

**Audit**: Find all code paths that skip or drop tombstone entries during compaction output.
For each, verify it is gated on a bottommost check. Cross-reference with RocksDB's
`BottommostLevelCompaction` logic. Note: the `drop_expired` flag controls TTL cleanup (bottommost only),
but tombstone cleanup for dead keys may be a separate code path — verify both.

### CMP-002: Version pruning respects the retained-version floor

`BranchCompactionPruningPolicy` MUST:
- Emit all rows with `commit_version ≥ retained_version_floor` (a version exactly at the floor is kept)
- Keep exactly ONE below-floor survivor per logical key (the newest below-floor value), dropping
  the rest as `OlderVersion`
- Keep below-floor tombstones under `DropOlderVersions` (tombstone elision is CMP-001/CMP-007's
  separate, bottommost-gated policy)
- Respect the `max_versions` cap
- Combine the version floor with the timestamp floor (`row_is_below_floors`)

Recovery relies on this exact shape: a replayed commit or a checkpoint-delta row below both
floors whose every value has such a survivor is one the pruner dropped, and it stays dropped
(ACID-005, #3797, #3800). A policy whose survivor can sit elsewhere needs its own rule there.
Because no row at or above the floor is ever dropped, the flush-watermark coverage check at
open needs a durable row only for versions above both the trusted checkpoint watermark and
`floor - 1` (`flush_coverage_lower_bound`, `lifecycle/recovery.rs`, #3804). That holds for
the release range check and for the debug per-version check alike. It relies on a table
manifest's floor sitting at or above every version pruned from that manifest's own tables:
the floor and the pruned outputs install in one manifest, and the install keeps the higher of
the live and proof floors (#3801). A lost snapshot (a lossy open) leaves the floor out, since
rows below it may have lived only in that snapshot. The cost is detection: below the floor the
release check no longer notices a table missing from the manifest. Telling a prune from a loss
there would need a durable record of what each prune removed. The flush-watermark publish proof
applies the same bound (`coverage_lower_bound_above_floor`, `lifecycle/checkpoint.rs`, #3829).
Without it, a prune of flushed versions above the watermark stopped the watermark until the next
checkpoint. The floor and the pruned outputs land in one durable manifest, but in memory the
floor rises first and can stay ahead when that manifest's publish fails or defers. So the proof
exempts only below the lower of the live floor and its own manifest's floor (DUR-021).

When the floor is 0, all versions pass through unchanged. Every pruning run is additionally
gated by the full safety proof (ARCH-005).

**Audit**: Find `BranchCompactionPruningPolicy` and `decide_below_floor_value`
(`branch/pruning.rs`). Verify the rules above, including floor==0 pass-through, exactly-at-floor
kept, only-tombstone-below-floor kept, and the `row_is_below_floors` version+timestamp combine.
Verify that `table_manifest_covers_flush_watermark` passes the `flush_coverage_lower_bound`
result to both `branch_durable_ranges_cover_interval` and `branch_durable_rows_cover_interval`,
and that `LifecycleTableManifestBranchCoverage::validate_extends_checkpoint` raises its bound
with `coverage_lower_bound_above_floor` over the floor both proof builders record
(`from_branch_manifest_with_floor`, `from_durable_snapshot`; DUR-021). The regression tests are
`test_a_crash_after_pruning_flushed_history_reopens`, `test_pruning_does_not_stall_the_flush_watermark`
(both scheduling paths, then a crash and reopen) and
`table_manifest_flush_proof_needs_no_row_below_the_retained_floor`.

### CMP-003: Grandparent overlap control

When compacting L_n → L_{n+1}, output table splitting MUST respect the per-request
`max_overlap_bytes` threshold to prevent pathological write amplification during the *next*
compaction (L_{n+1} → L_{n+2}). The cut predicate tracks cumulative overlap with
grandparent-level (output_level+1) boundaries and forces a cut when exceeded — but never
mid-key (CMP-008) and never on an empty output.

**Audit**: Find `GrandparentCutTracker::should_cut_before` (`table/compaction.rs`) and its
wiring via `grandparent_cut_hints` at output_level+1 (`branch/state/compaction.rs`). Verify
the accumulation loop handles the output key jumping past multiple grandparent boundaries
at once.

### CMP-004: Compaction publish-before-reclaim ordering

The per-branch table manifest MUST be durably published BEFORE any superseded table object
becomes reclaimable. V1's shape: install the new layout and record objects → publish the
table manifest (crash-safe temp + fsync + rename) → only then enqueue the retention mark;
physical deletion happens in the deferred Quarantine→Purge sweep, never inline with the
install. The sweep cannot delete objects referenced by the last durably-confirmed manifest
or by any in-flight publication (ARCH-009's frontier pin). A crash at any point therefore
leaves recovery a manifest whose every listed object exists.

**Audit**: Trace `install_prepared_durable_compaction` →
`publish_compaction_outcome_manifest` (`lifecycle/rewrite_publication.rs`) → the GC mark
enqueued after publish (`lifecycle/durable/maintenance.rs`). Verify no deletion is reachable
before the manifest publish. The recovery direction is pinned by
`strict_recovery_rejects_missing_manifest_listed_table_object`. The clean close's bounded
reclaim drive (1.2.6, DUR-019) runs the same mark → sweep → purge chain inline during close;
it is still post-publish and uses the same sweep runner, so the ordering is unchanged.

### CMP-005: Dynamic level sizing correctness

The dynamic level target computation (based on RocksDB's `CalculateBaseBytes`) MUST:
1. Find the largest non-empty non-L0 level
2. Compute base = bottom_bytes / multiplier^(bottom_level - 1)
3. Clamp base between MIN_BASE_BYTES and MAX_BASE_BYTES
4. If unclamped base < MIN_BASE_BYTES, raise base_level until base ≥ MIN_BASE_BYTES;
   levels below base_level get MAX_BASE_BYTES as a passive lower-bound clamp
5. Forward-compute targets from base_level with saturation

Targets MUST be refreshed after every compaction and flush.

**Audit**: Find the level target computation function. Step through the algorithm with concrete numbers.
Verify it handles: empty database (all levels empty), single-level spike (L3 has 10GB, others empty),
very small databases (< MIN_BASE_BYTES total), data concentrated in deep levels (tiny unclamped base).
Verify refresh is called after every segment version swap.

### CMP-006: Concurrent compaction and flush safety

A flush may install a new L0 table while a background compaction over older L0 tables is in
flight. The compaction install snapshots the current levels at install time and removes ONLY
its candidate input tables, matched by CONTENT IDENTITY (`table_matches_ref`: identity +
branch + level + kind), never by pointer equality — so a concurrently-flushed table is
preserved, L0 index positions are re-based by identity, and a stale candidate set is refused
("identity is stale"). Tables MUST NOT be lost or duplicated across the swap. Installs are
serialized under the runtime mutex.

**Audit**: Find `remove_compacted_tables` and `require_candidate_current`
(`branch/state/compaction.rs`). Verify identity-based filtering and the stale-candidate
refusal. `branch_compaction_l0_to_l1_prepared_plan_publishes_around_concurrent_flush` pins
the concurrent-flush survival.

### CMP-007: Tombstone elision refuses resurrection risk

Even at bottommost, tombstone elision MUST be refused when dropping a below-floor tombstone
would resurrect a strictly-lower-commit surviving live row of the same key. The bottommost
gate (CMP-001) alone does not capture this: a below-floor live survivor kept by CMP-002's
one-survivor rule can sit UNDER the tombstone being elided in the same output.

**Audit**: Find `candidate_has_tombstone_resurrection_risk` inside
`validate_policy_specific_safety` (`branch/pruning.rs`); verify `DropTombstones` fails closed
with `TombstoneResurrectionRisk` when the risk holds, and that the check runs against the
actual candidate row set, not level shape alone.

### CMP-008: All versions of a physical key land in one output table

Neither the size-split predicate nor the grandparent-cut predicate may cut a compaction
output mid-key: every version of a physical key in the input set lands in the same output
table. A mid-key cut would let table-level bounds separate versions that MVCC candidate
selection assumes co-located.

**Audit**: Verify both `should_split_before` and `GrandparentCutTracker::should_cut_before`
(`table/compaction.rs`) refuse to cut while the next row shares the pending output's last
physical key.

---

## COW — Copy-on-Write Branching Invariants

### COW-001: Shared table deletion requires proven unreachability

A table object referenced by ANY branch — through an owned level, an inherited layer, or an
in-memory pin — MUST NOT be deleted. V1 decides deletability by a stateless reachability
proof, not runtime refcounts: each retention pass unions every branch's durable manifest
references (`live_table_objects`) with every branch's in-memory pins
(`in_memory_pinned_table_objects` iterates ALL branches), and only objects in neither set
become quarantine candidates. There is no "untracked = free to delete" class — an object is
either proven unreachable or it is retained. (The pre-V1 `SegmentRefRegistry`/refcount model
is gone; its names are a forbidden-string guard in the retention tests.)

**Dead manifests (#3834, NAME-006).** The union reads every table manifest on disk
(`load_all_current`), so the set of manifests on disk must be the set recovery honours. A
manifest recovery skips as dead would otherwise keep its tables live forever. Two kinds exist:
a Deleted branch's manifest, and a re-created parentless branch's predecessor's manifest
(#2830). Three sites remove them:
- **At delete.** The delete removes the branch's manifest once its tombstone publish has
  returned durable, holding the branch's publish slot so an in-flight persist cannot write it
  back (`remove_deleted_branch_table_manifest`). The seeded branch is the exception: recovery
  reads its manifest before the branch catalog loads, whatever its status, so it stays.
- **After an in-flight persist.** A busy slot at the delete is a background persist for the
  branch. Its manifest carries the generation it was built for, and its record finds that
  generation deleted, or the id re-created, and removes the manifest it wrote instead of
  confirming it (`record_persisted_manifest`, #3837). It removes only a manifest whose
  sequence is its own, never the seeded branch's, and only once the delete has finished: the
  delete drops the persist's pending publication only after its tombstone is durable. A delete
  whose tombstone publish failed is deleted in memory only, and the branch recovers active from
  the manifest.
- **Not at a failed fork's delete.** A fork that cannot remove its child's landed manifest
  deletes the child while it holds the child's publish slot (DUR-008, #3951), so the delete
  leaves the manifest, which only keeps the source's tables, for the next open or the next fork
  of the id to remove.
- **At every open.** Manifest recovery collects the dead manifests
  (`recover_per_branch_table_manifests`). The open removes them only after a durable re-publish
  of the branch catalog, because both verdicts rest on the catalog, and a visible catalog may
  not yet be durable (#3671's class). It also skips the removal when recovery health stops
  maintenance (`remove_dead_table_manifests`).

The open covers a refused removal, a crash between the tombstone and either removal, and
databases deleted before the fix.

A live branch names whatever it shares with a deleted one in its own manifest's inherited
layers (COW-005), and within a session the in-memory pins cover a
reference not yet published. No live copy-on-write child lacks that record: its fork
publishes the child's manifest or fails and undoes itself (#3475, DUR-008), which replaced
the source delete's publish of it (#3835).

**Audit**: Find `LifecycleTableObjectRetentionOutcome::new`
(`lifecycle/table_reachability.rs`) and the all-branch pin collection
(`lifecycle/durable/maintenance.rs`). Verify the union covers owned + inherited + pinned across
every live branch, and that the only physical delete path is the quarantine sweep over
proven-unreachable objects. Verify that every manifest recovery skips as dead is collected for
removal, and that all three removal sites run only on a durable catalog. The in-flight record
reads the delete's durability from the branch's pending publication, so verify that
`clear_branch_frontier` runs only after the delete's tombstone is durable, and that nothing else
drops a pending publication while its persist holds the slot. Tests:
`test_a_branch_deleted_just_before_a_clean_close_leaves_none_of_its_tables`,
`test_a_branch_deleted_during_its_manifest_publish_leaves_none_of_its_tables`,
`test_a_failed_delete_during_its_manifest_publish_keeps_the_branchs_manifest`,
`test_a_reopen_reclaims_the_tables_of_a_branch_whose_delete_left_its_manifest`,
`test_a_delete_whose_tombstone_never_published_keeps_the_branchs_manifest`,
`test_deleting_the_seeded_branch_keeps_its_manifest_for_recovery`,
`test_a_view_held_across_a_branch_delete_keeps_its_tables` and the control
`test_deleting_a_fork_source_keeps_the_tables_its_child_inherits` (`api/tests/maintenance.rs`);
`recreate_after_flush_does_not_resurrect_predecessor_tables` (`api/tests/branch.rs`) for the
#2830 kind. The tests of the defenses against a dead generation's manifest put it back after
the delete (`delete_leaving_the_manifest`), since the delete no longer leaves it.

**Reader leg (#3047, #3048).** Off-lock readers range-read table objects by name through a
published `BranchReadView`, so the mark also pins every object a CURRENT published view
references (`published_view_pinned_table_objects` over `current_views`, #3639) and defers the
whole sweep while any RETIRED view is still held (`retired_views_alive`). Neither leg is
redundant: a compaction that installs its output while the branch's publish slot is busy
registers no manifest, so when a later rewrite consumes that output, the current view is the
ONLY thing naming it (the #3047 `NotFound`). `retired_views_alive` counts in-flight
`ArcSwap::load_full`s correctly because `swap` pays every outstanding debt on the old value
before `store` returns.

The current-view pin is only as fresh as the last republish, so every in-memory table install
republishes its branch's view in the same lock hold (`publish_branch_snapshot`). A missed
republish is never unsafe: the stale view keeps the replaced tables pinned. But it keeps them
past their last reference, and a clean close's reclaim then leaves them for the next open. The
foreground materialization missed it until #3922. #3923 tracks the paths that still do. The leg
covers only views loaded from the publisher. A view captured under the lock without publishing
(`read_view_for_branch`, used off-lock by `scan_immutable_sources`) is neither current nor
retired, and nothing pins it (#3924). Tests: `a_rewrite_consuming_an_unmanifested_output_never_sweeps_the_current_views_table`
(`lifecycle/tests/durable.rs`);
`test_a_deleted_fork_sources_tables_leave_at_the_close_once_its_child_materializes`,
`test_a_view_held_across_a_childs_materialization_keeps_its_deleted_sources_tables` and
`test_a_sibling_still_inheriting_keeps_a_deleted_sources_tables_when_its_twin_materializes`
(`api/tests/maintenance.rs`); the loom models in `branch/reclaim_loom.rs` (CI `loom` job),
each with a sabotage twin per leg.

### COW-002: Fork capture is atomic against source maintenance

A fork MUST capture the source branch's table set with no window in which concurrent
maintenance on the source could reclaim a table between capture and the child's reference
becoming visible. V1 enforces this by serialization, not refcount ordering: the whole fork
(capture + child attach) runs under the runtime slot lock, and the next retention pass
already sees the child's references (COW-001's all-branch union), so no gap exists in which
the child's inherited tables are unreachable. (The pre-V1 DashMap-guard/refcount race this
entry originally described cannot occur — there are no per-branch guards and no refcounts.)

**Audit**: Find `fork_branch_at_version` (`api/runtime/mod.rs`) and verify the slot lock is
held across capture and attach. Verify the retention pass's reachability union (COW-001)
includes the new child's inherited layers on the first pass after the fork.

### COW-003: Inherited layer version gate

When reading through an inherited layer, the effective version ceiling is `min(max_version, fork_version)`.
Entries with `commit_id > fork_version` MUST be invisible to the child branch. This ensures branch
isolation — parent writes after the fork are invisible to the child.

**Audit**: Find `BranchEffectiveReadBound::for_inherited_layer` and `row_version_in_bound`
(`branch/read.rs`). Verify every inherited-layer access site (point, history, summary, all
scan variants) applies the bound. Tests:
`forked_branch_isolated_from_parent_post_fork_commits`,
`forked_branch_at_timestamp_before_fork_returns_parent_row`.

### COW-004: Materialization preserves commit_ids

When inherited entries are materialized into the child's own segments, the original `commit_id`
MUST be preserved, not reassigned. Reassigning would break: (a) MVCC reads at the fork_version
(the entries would be invisible), (b) merge base computation (ancestor state would be lost).

**Audit**: Find `rewrite_row_branch` (`branch/identity.rs`, called from materialization).
Verify the rewrite swaps only the structured key's branch identity and preserves commit
version and commit timestamp on both the put and tombstone arms.

### COW-005: Recovery loads all branch state before it reattaches fork children

All branch descriptors and all per-branch table manifests MUST be recovered before the open
reattaches any fork child (`reattach_fork_children`). Layered children recover their inherited
layers from their OWN manifest, never from a directory scan of the source. Nothing copies a
source's rows into a child at recovery: no fork copies rows, and the open-time rebuild that
re-materialized layer-less children from their sources is gone (#3918). A layer-less child (one
whose every layer was materialized, or a copy a database written before #3918 holds) recovers
from its own tables alone; a copy such a database held only in memory is not recovered. A child
the branch catalog names with no manifest (a crash between the fork's catalog and child
manifest publishes) is reattached after WAL replay
(`reattach_fork_children`): its layers are rebuilt from its parent link over the source's
recovered tables, and no row is copied. The verdict rests on the branch catalog as recovery
read it, which is visible but not known durable (#3671's class), and a manifest over a
catalog that then reverts names a branch the catalog does not, which every later open
refuses. So once the runtime is assembled, the open re-publishes the catalog durably and
only then the child's manifest (`publish_reattached_fork_manifests`); a failed publish of
either fails the open, and the next open reattaches the child again.
Reattach declines when the source holds rows at or below the fork version outside its
tables, or when its chain at the fork version is empty, names a table that is not durably
cataloged, or does not attach (the depth limit included), and for a Deleted source; the child
then keeps what it recovered, which is nothing. An empty chain is exact (a fork below every
row its source held made an empty child) unless the source's id was deleted and re-created
since, when the reattach lends the child the new generation's tables (the parent link names no
generation, #3818). No single crash reaches another decline: the fork flushed
and published its source before the catalog named the child and held the runtime lock until
the crash, so the source's recovered tables are the ones it referenced; the fork publishes the
child's manifest before it returns; and a source delete publishes a catalog that no longer
names a child the session undid.

A checkpoint covers a layered child like any other branch (#3916), which rests on three
facts. A fork writes nothing to the WAL: its durable record is its source's flushed tables
and manifest (#3475), the branch catalog and the child's manifest, so a WAL
truncation never releases fork state. A
layered child holds no row at or below its `created_at` outside a table its manifest
lists, so the install fence that drops a branch's checkpoint rows at or below `created_at`
drops none of a layered child's own rows. And the non-seeded checkpoint install appends
to the manifest-recovered state, layers included; the snapshot's durable-base record decides
orphan detection, never whether the layers are kept. It counts owned durable tables and,
since #3475, inherited layers (`branch_has_durable_base`, R2): a layered child always has a
manifest, so one lost after the checkpoint is an orphaned delta, reported as a missing
base, rather than a child to reattach to a source that may have changed since.

**Audit**: Find `recover_per_branch_table_manifests` and `reattach_fork_children`
(`lifecycle/durable/bootstrap.rs`). Verify manifest recovery completes before any reattach,
that a source waiting to be reattached goes before its own children, and that nothing at
recovery copies a source's rows into a child. For the checkpoint facts: WAL records carry commit rows only
(`format/wal.rs`); `install_non_seeded_checkpoint_rows` (`lifecycle/durable/bootstrap.rs`)
clones the manifest-recovered branch state before appending;
`test_a_fork_recovers_from_a_checkpoint_and_its_wal_tail_after_a_crash`
(api/tests/fork_reopen.rs) pins both durable-base records, and
`test_a_checkpointed_fork_child_whose_manifest_is_lost_refuses_a_strict_open`
(api/tests/branch.rs) and
`test_a_layered_child_whose_manifest_is_lost_after_a_checkpoint_is_a_missing_base`
(lifecycle/tests/fork_flush.rs) a lost child manifest after a checkpoint. For reattach:
`reattach_fork_children` runs after `replay_wal_into_catalog` and before the timelines
complete, and `publish_reattached_fork_manifests` runs in
`complete_recovery` before any maintenance is queued;
`test_a_fork_child_left_without_its_manifest_reattaches_to_its_sources_tables` and
`test_a_grandchild_left_without_its_manifest_reattaches_to_its_whole_chain`
(api/tests/fork_flush.rs) pin it,
`test_an_open_publishes_a_reattached_childs_manifest_only_over_a_durable_catalog` and
`test_an_open_whose_reattached_manifest_fails_to_publish_fails` the publish order, and
`test_deleting_the_source_of_a_fully_materialized_fork_child_keeps_the_child` (api/tests/branch.rs)
that a layer-less child recovers from its own tables after its source is deleted.

### COW-006: Post-recovery reachability is recomputed, never trusted

Table reachability after a crash MUST be recomputed statelessly from durable state — every
branch's recovered manifest plus live pins — never restored from a persisted counter. There
is no durable refcount to rebuild or trust: the first retention pass after recovery derives
the full reachable set from scratch (COW-001's union), so a crash cannot leave a stale count
that either leaks objects forever or frees a reachable one.

**Audit**: Verify no persisted reachability/refcount state exists (the retention tests'
forbidden-string guard covers the old names); verify the retention pass derives its set
purely from recovered manifests + in-memory pins each time it runs
(`lifecycle/table_reachability.rs`).

### COW-007: WAL replay is generation-fenced by `created_at`

WAL records carry no branch generation, so a record for a branch id whose name was deleted
and re-created is indistinguishable from the current generation's by id alone. Replay MUST
skip records at `commit_version <= descriptor.created_at` (the dead predecessor generation's
band) while still counting the skipped record's version into the recovered clock
(`replayed_max`) — the version was really allocated. Branch creation stamps `created_at`
with the globally visible version at creation, making the fence exact: every predecessor
record is `<= created_at`, every own record is `> created_at`.

**Audit**: Find `record_predates_current_generation` and its replay call site
(`lifecycle/durable/bootstrap.rs`); verify fenced records still fold into `replayed_max`.
Truth table: `generation_fence_truth_table` (`lifecycle/tests/recovery.rs`). Origin:
#2826/#2832. The checkpoint-row twin of this fence lives in DUR-010.

### COW-008: Durable base restore is generation-fenced

A per-branch table manifest surviving from a DEAD generation of a re-created parentless
branch (its max commit version `<= created_at`) MUST be skipped at recovery — restoring it
would resurrect the deleted generation's base state under the new name.

A checkpoint's retained-timeline GROUP for a re-created name is fenced the same way
(#2830/#2856), for parentless branches AND fork children: a parentless branch seeds only
the group's entries above `created_at`; a fork child's group is ignored outright when the
checkpoint watermark is `<= created_at` (the checkpoint predates this generation, so the
group is a dead same-name generation's timeline). A fork child cannot be version-fenced
entry by entry — its legitimate inherited entries also sit `<= created_at` — so an ignored
child recovers exactly like a fork created after the checkpoint: inherited coverage is
completed from the parent chain after WAL replay, own commits (all `> created_at`, hence
above the watermark) are observed by replay. A group from a checkpoint cut after the
child's creation seeds whole: it is the only carrier of the child's own below-watermark
commits.

**Audit**: Find the fence inside `recover_per_branch_table_manifests`
(`lifecycle/durable/bootstrap.rs`); the timeline twin is `checkpoint_timeline_group_seed`
at its `seed_non_seeded_branch_timelines` call site. Truth table:
`checkpoint_timeline_group_seed_truth_table` (`lifecycle/tests/recovery.rs`). End to end
(api/tests/branch.rs): `refork_of_a_deleted_name_does_not_seed_dead_generation_checkpoint_timeline`,
with direction controls `fork_child_own_timeline_survives_reopen_through_the_checkpoint` and
`parentless_recreate_does_not_seed_dead_generation_checkpoint_timeline`. Origin:
#2830/#2834, #2856.

### COW-009: Fork layer structure and flattening precedence

Inherited-layer attach MUST validate structure: layers nearest-first (fork_version
non-increasing), no Unavailable layer, and each (source, fork version) pair at most once.
That is the durable format's own rule (`validate_inherited_layers` in
`format/table_manifest.rs`), and one function, `validate_inherited_chain_shape`
(`branch/state/fork.rs`), checks it for every runtime path that builds or accepts a chain:
`validate_inherited_attach`, the fork's fit test (`fork_chain_attaches`), and manifest
recovery's validation and staged install. The read view (`branch/read.rs`
`validate_inherited_layers`) checks each layer's own contents, not the chain's shape. A source
may appear more than once, and may be the child's
own id: a deleted name re-created as a fork of its descendant inherits its earlier generation's
tables (#3913). The reference kind, never a comparison of branch ids, tells an inherited table
reference from an owned one (`BranchTableRef`), and the scan cursor rewrites an inherited key
onto the child without comparing the two ids. A read through the chain MUST give own rows
precedence over inherited rows on key collision, and cap each inherited layer at
`min(read bound, layer.fork_version)`.

A fork's chain has one definition, `fork_chain_at` (`branch/state/fork.rs`). It is the source's
own tables committed at or below the fork version, then each of the source's readable layers
capped at `min(fork version, layer.fork_version)`, keeping only tables that start at or below
the cap. Materialized layers are skipped, an Unavailable layer refuses the fork, and empty
layers are dropped. A fork of a fork therefore references its source's chain instead of
copying its tables (#3913). No fork copies a row (#3918): `fork_at_retained_version`
(`lifecycle/branch_lifecycle.rs`) refuses a source with unsealed rows at or below the fork
version (`SourceHasUnflushedRows`), attaches the chain, and refuses one that does not fit
(the depth limit or the shape rules, through the attach). An empty chain makes an empty child.

A product fork first prepares its source (#3475, #3917): `prepare_fork_source`
(`lifecycle/durable/fork.rs`) seals every frozen table and the active one, then, while the
source's chain does not fit a child (past the depth limit or against a shape rule,
`layer_to_materialize_for_fork`), materializes the source's deepest inherited layer in the
foreground, and publishes the source's manifest; the cache runtime flushes and materializes
the same way, without the busy refusal below. The source then holds no unsealed rows and a
chain that fits, so a product fork never reaches either refusal. The flush claims the
source's publish slot and holds it until the fork returns. A background flush or
materialization of the source building off the lock, a background publish holding its slot,
or a sweep deleting the flush's or the materialization's output refuses the fork with
`BranchBusyOffLock`, which the storage API waits out for up to five seconds
(`retry_while_branch_busy_off_lock`); a flush, materialization or publish that fails
otherwise, one the storage budget refuses included, fails the fork before the catalog names a
child. Each materialization must leave the source fewer inherited layers, or the fork fails
rather than loop (`require_fork_source_layer_materialized`; the chain itself may stay as
long for one step, when the materialized rows become the source's first tables at or below the
fork version). A materialization whose manifest publish failed (`CompletedManifestDebt`) has
the fork publish the source's manifest again at once, before its catalog, and fail if that
fails too: the catalog cannot see the debt of one that wrote no table. Each records the
replaced layer's tables as reclaim debt and queues the table-object mark, as a `Materialize`
task does. A queued `Materialize` whose layer a fork materialized is canceled when it starts
(`materialization_bound_layer_is_gone` in `materialization_task_is_stale`). The fork's
outputs are named apart from a task's (`fork-materialization-…`); an install that finds its
layer gone recognizes another's replacement by its materialization source, not its name.

Chains stay lazy. Maintenance never materializes a child's inherited layers on its own: no
pressure, score or resubmit queues a materialization, and only an explicit `Materialize` task
runs one. A fork materializes its source's deepest layers, in the foreground and without a
task, only while the source's chain does not fit a child (#3917). What bounds read amplification is the depth limit, `DEFAULT_MAX_INHERITED_LAYERS`
(15; the retired pressure blocked writes from 16 layers on): attach
(`validate_inherited_attach`) and manifest recovery (`validate_against_config`) refuse a longer
chain. A product fork whose chain would exceed it materializes its source first (above);
the catalog's `fork_at_retained_version`, reached without the runtime's materialization (only tests do), refuses it. The limit can only go up: a database holding a chain longer
than the limit fails its open, since recovery's refusal propagates. Lazy chains cost space:
every ancestor's shared tables stay pinned, and the shared-table gate keeps refusing their
prune until a materialization runs (#3492).

**Audit**: Verify `validate_inherited_chain_shape` is the only runtime chain-shape check, and
that attach, the fork's fit test and both manifest-recovery sites call it. Verify `fork_chain_at` is the only
builder of a fork's layers (`fork_into_empty_child_with_chain` attaches its result), and that
no fork path copies a row. Verify
nothing in `lifecycle/compaction.rs` scores, suggests or resubmits a materialization; the
source guard `automatic_maintenance_never_enqueues_a_materialization`
(`tests/lifecycle_source_guard.rs`) enforces that no lifecycle source enqueues one. Tests:
`a_fork_chain_refuses_an_unavailable_layer_and_skips_a_materialized_one` and
`a_fork_chain_attaches_only_within_the_depth_limit_and_the_shape_rules` (`branch/state/fork.rs`),
`a_fork_materializes_its_sources_deepest_layer_only_while_the_chain_does_not_fit`
(`branch/state/fork.rs`), `test_a_fork_past_the_depth_limit_materializes_its_sources_deepest_layer`
and its cache twin, `test_a_fork_past_the_depth_limit_over_the_artifact_budget_fails_cleanly`
and `test_a_fork_past_the_depth_limit_waits_out_its_sources_materialization`
(`api/tests/maintenance.rs`), `test_a_fork_pays_its_sources_materialization_manifest_debt_before_its_catalog`
and `test_a_fork_requires_its_sources_materialization_to_retire_a_layer`
(`lifecycle/tests/fork_flush.rs`), with `test_a_fork_refuses_while_its_sources_materialization_builds_off_the_lock`,
`test_a_queued_materialization_of_a_layer_a_fork_materialized_is_canceled` and
`test_a_fork_that_materializes_its_source_queues_the_reclaim` there,
`an_active_materialization_of_the_branch_holds_its_forks_materialization` and
`materialization_bound_layer_is_gone_truth_table` (`lifecycle/tests/maintenance.rs`),
`no_chain_a_fork_allows_reports_materialization_pressure`,
`a_fork_past_the_depth_limit_does_not_attach`,
`inherited_layers_stay_lazy_across_maintenance_rounds`
(`lifecycle/tests/compaction/mod.rs`),
`test_a_durable_fork_flushes_its_source_and_shares_every_row`,
`test_a_fork_flushes_every_frozen_memtable_of_its_source`,
`test_a_durable_fork_of_a_fork_with_unflushed_rows_shares_both_sources`,
`test_a_cache_fork_flushes_its_source_and_shares_every_row`,
`test_a_fork_waits_out_its_sources_manifest_publish_in_flight` and
`test_a_fork_waits_out_its_sources_flush_building_off_the_lock` (api/tests/fork_flush.rs) pin
the flush at fork;
`test_a_fork_of_a_fork_references_its_sources_chain`,
`test_a_fork_below_the_sources_fork_point_caps_the_inherited_layer` and
`test_a_name_recreated_as_a_fork_of_its_descendant_references_the_chain`
(`lifecycle/tests/branch_lifecycle/fork.rs`); `test_a_fork_of_a_fork_keeps_its_chain_across_a_reopen`
and `test_a_name_recreated_as_a_fork_of_its_descendant_survives_reopen_materialize_and_delete`
(`api/tests/fork_reopen.rs`); the validation tests in
`branch/tests/inheritance_materialization/`.

---

## MVCC — Multi-Version Concurrency Control Invariants

### MVCC-001: Version visibility boundary

A reader at snapshot version V MUST NEVER see an entry with `commit_id > V`. This holds across
active memtable, frozen memtables, all segment levels, and inherited COW layers. This is the
foundational guarantee for snapshot isolation.

**Audit**: Find every point-lookup and scan code path. Verify each filters by `max_version` / `commit_id`.
Check that no fallthrough path bypasses the filter. Check inherited layer reads apply the
`min(max_version, fork_version)` ceiling.

### MVCC-002: Tombstone semantics

A tombstone at `commit_version = V` means "key deleted at version V." For readers at
`max_version ≥ V`, the key MUST return "not found" — the tombstone shadows all older
versions. For readers at `max_version < V`, the key exists at its previous version. Point
lookups MUST treat tombstones as "not found" (`candidate_into_visible_row` returns None);
history queries MUST include tombstones; scans filter them, with explicit
`scan_*_including_tombstones` variants for callers that need them
(`read_point_or_tombstone` is the tombstone-visible point verb).

**Audit**: In `branch/read.rs`: verify `candidate_into_visible_row` maps a tombstone
candidate to None; verify history includes tombstones; verify the plain scan variants filter
while the `_including_tombstones` variants pass them through.

### MVCC-003: Global version counter monotonicity

The commit-version allocator (`CommitVersionAllocator`, lock-serialized `allocate_next`,
overflow-checked via `checked_next` → `VersionAllocatorOverflow`) MUST hand out unique,
strictly increasing values. No two commits may receive the same version. Version gaps are
acceptable (failed commits burn their allocation — see the version-gap contract in the
commit-runtime scaffold).

Monotonicity is WITHIN a durable lineage: after a crash that legally sheds unsynced
acks (Standard mode), recovery resumes the counter above every DURABLE reference and
may re-issue version numbers the shed acks once carried — by design, since the shed
versions left no durable trace. A retained-history floor is the one durable fact that can
name a shed version, and it only bounds reads, so recovery may re-issue the floor version
itself (MVCC-008, #3806). The reopen publishes `recovered_visible_version`
(the open outcome); any consumer holding pre-crash version handles above it must
rebase on that anchor (#2859 family B: the whole-DB DST's model adopted a
state-matched watermark above the recovered domain and its stale acks collided with
re-issued versions — a phantom `LostAck`; the harness now truncates its model at the
reopen's recovered visible version under lossy families).

**Audit**: Find `CommitVersionAllocator::allocate_next` (`commit/allocator.rs`) and its
overflow guard. Verify recovery restores the counter
to at least the maximum of: the checkpoint watermark, the replayed WAL max (fenced records
included), the restored branch states' max committed version (each raised to one below its
retained-history floor, MVCC-008), AND the branch catalog's version
anchors (`descriptor_version_anchor`: `created_at`, fork anchors, deletion watermarks — deleted
descriptors included). The catalog term is load-bearing: lifecycle publishes are durably fenced,
so the catalog can survive a crash that sheds the WAL and every state, and a counter restarted
below its anchors re-issues versions the catalog already attributes to other content (#2850 —
generation fences then eat legitimate commits and (while forks copied rows) fork rebuilds
materialized the wrong parent slice). Re-issue contract: `reopen_version_domain_bound` + the model truncation in
`reconcile_after_reopen` (`testkit/simulation/whole_db.rs`);
`version_domain_truncation_prevents_reissue_poisoning`
(recovery_oracle/verify.rs) pins both directions,
`reopen_version_domain_bound_applies_only_to_lossy_reopens` (simulation/mod.rs) pins
the family gate.

### MVCC-004: Reads snapshot only fully-published state

A read view MUST reflect only commits that are fully applied and published: rows land first,
the visible frontier advances second (monotonic `VisibleVersionTracker::publish_visible`),
and off-lock readers load the frontier (Acquire) BEFORE reading structure — so a reader can
never capture a version whose writes are still in flight. (V1 has no transaction
`start_version`; the per-operation read view plays that role. The exhaustive interleaving
coverage of this ordering is DUR-001/002/003's loom lane — this entry states the MVCC-facing
consequence.)

**Audit**: Verify `publish_visible` (`commit/visibility.rs`) is monotonic and called only
after apply; verify the read path loads the visible frontier before structure
(`branch/read.rs`, the V-before-S order).

### MVCC-005: No read-pinning gap for pruning

Version pruning MUST never drop a row a live read view could still serve. The pruning proof's
`pinned_view_floor` MUST be ≥ `retained_version_floor`, and `retained_version_floor` MUST be
≤ the visible version — enforced as hard proof-validation rules, so a pruning run with any
outstanding older pinned view fails closed rather than pruning under it. (The pre-V1
`gc_safe_version`/active-transaction-drain model is gone; pinned read views are the V1
pinning mechanism, and ARCH-005 holds the full proof-gate law.)

**Audit**: Find `BranchCompactionPruningProof::validate_static` (`branch/pruning.rs`) and
verify both inequalities are rejected on violation. Test:
`row_pruning_proof_pinned_view_below_floor_rejects` (`branch/tests/row_pruning.rs`).

### MVCC-006: TTL expiration does not resurrect old versions

When the newest visible version of a key has expired (TTL elapsed), the read path MUST return
"not found" — it MUST NOT fall through to an older, non-expired version. The expired version
is the authoritative state. (Design decision: expired = gone, not expired = reveal older.)

**Audit**: Find the point lookup path. Verify that when the selected newest candidate is
expired (`row_is_expired_at` via `candidate_into_visible_row`), the function returns `None`
without falling through to older versions. Nuance: this layer evaluates TTL only for
timestamped (as-of) reads; latest-verb TTL is enforced above it.

### MVCC-007: Commit timestamps are monotonically floored

Commit timestamps MUST never regress: generated timestamps clamp UP to the monotonic floor,
an explicit timestamp below the floor is rejected, and recovery catches the floor up to the
recovered maximum. Timeline ordering (DUR-013's derived index) and as-of resolution depend
on this floor.

The recovered maximum has three terms, each load-bearing: the rows the checkpoint snapshot
installs (`timestamp_max`), every replayed WAL stamp (`commit/replay.rs`), and every live
restored branch state's `timestamp_max` (own rows, a materialized layer's included, and
copy-on-write inherited layers). The third covers
commits that live in flushed tables alone. A clean close truncates the WAL behind a
checkpoint that carries no rows for them, and a lossy crash can shed the WAL tail while
keeping the tables. Without the term the floor restarted at the default timestamp, the next
commit landed at or below the history it followed, and an as-of read of that history
answered with the newer value (#3803).
The restored-state term also counts each state's timestamp floor (the `CompleteSince`
start a pruning compaction records), which need not be a row. A compaction under `Standard`
takes its floor from the in-memory clock, so a power loss can shed the floor's own commit
with the unsynced WAL tail while the manifest recording the floor survives. Without the
floor in the term, the next commit's timestamp landed below the branch's coverage and every
as-of read at it was refused as pruned history (#3806).
As with versions (MVCC-003), the floor holds within a durable lineage: it covers every
surviving row, and the timestamps of a deleted generation or a shed commit may be reissued,
since no read can reach anything that still carries them.

**Audit**: Find `CommitTimestampGuard` (`commit/allocator.rs`); verify the clamp-up,
below-floor rejection, and recovery catch-up arms. In the recovered-clock computation
(`lifecycle/durable/bootstrap.rs`), verify the timestamp catch-up takes the greater of the
checkpoint term and `restored_timestamp_max`, which `restored_branch_state_maxima` folds
over the same live branch states as `restored_catalog_max`, each state's
`retained_timestamp_floor` included. Tests:
`commit_timestamp_guard_*` (`commit/tests/allocator.rs`);
`test_commit_timestamps_resume_above_flushed_history_across_a_reopen`
(`api/tests/open_close.rs`);
`test_a_lossy_crash_after_a_prune_resumes_the_clocks_at_the_floor` and its control
`test_a_floor_below_the_surviving_rows_leaves_the_reopened_clocks_alone`
(`api/tests/maintenance.rs`); `as_of_history_survives_a_clean_close_of_a_flushed_branch`
(`crates/engine/tests/clean_close.rs`).

### MVCC-008: The recovered clock resumes above every catalog anchor

After ANY recovery, the version allocator MUST resume strictly above the maximum of: the
checkpoint watermark, the replayed WAL maximum (generation-fenced records included), every
restored branch state's max committed version, raised to one below its retained-history
floor so the next commit can take the floor version itself (#3806: a power loss can shed
every commit at or above a durable floor; the flush-watermark proof needs a row at the floor,
DUR-021), AND every catalog descriptor's version
anchors — `created_at`, fork anchors, deletion watermarks — including DELETED descriptors
(`descriptor_version_anchor` over `list_branches(true)`). The catalog term is load-bearing:
lifecycle publishes are durably fenced, so the catalog can survive a crash that sheds the
WAL and every branch state; a counter restarted below its anchors re-issues versions the
catalog already attributes to other content, generation fences then eat legitimate commits,
and (while forks copied rows) fork rebuilds materialized the wrong parent slice (#2850). Promoted from MVCC-003's
recovery prose because it is regressible independently of allocator monotonicity.

**Audit**: Find `catalog_anchor_max` in the recovered-clock computation
(`lifecycle/durable/bootstrap.rs`). The single regression to check for: a
`list_branches(false)` (excluding deleted) at this site. In `restored_branch_state_maxima`,
verify each state's term is `coverage_lower_bound_above_floor(max_commit_version,
retained_history_floor)`, the bound DUR-021's proofs use
(`test_a_lossy_crash_after_a_prune_resumes_the_clocks_at_the_floor`).
MVCC-003's re-issue contract tests cover the lossy-domain interplay.

### MVCC-009: Every history-access operation honors the published retained-history floor

Once a branch publishes an MVCC `retained_history_floor` F (opt-in version pruning drops the
sub-F versions, keeping at most one below-floor survivor per key — CMP-002), EVERY operation
that accesses history at a caller-chosen version or timestamp MUST refuse a point below F with
`RetainedHistoryUnavailable`, never silently return an absent, stale, or too-new value. This
covers not only point/timestamp/history READS (`require_version_retained` /
`version_below_retained_floor`, `api/runtime/data.rs`) but also FORK operations
(`ForkAtVersion` / `ForkAtTimestamp`, `api/runtime/mod.rs`): a fork below F would inherit the
pruned tables and its child, reading through the inherited layer bounded at the fork version,
would see keys rewritten between the fork point and F as absent. The floor is the DATA-row
`retained_history_floor`, DISTINCT from and NOT substitutable by the never-pruned TIMELINE
minimum — validating only the timeline bounds (as the fork path once did) passes a below-F
version straight through (#3509). A version exactly AT F is retained and allowed.
A timestamp, wall-clock instant or commit version before everything the branch's timeline
holds is refused as before-the-first-commit (`OutsideCommitTimeline`) ONLY when that timeline
proves where the branch began: no floor is published, and the index's provenance proves the
branch's history (DUR-020, `provenance_proves_history`): a complete index not labelled
`UnverifiedFork`, or an unproven one, which leaves the lookup to the branch's rows, own and
inherited (#3790). Otherwise the refusal MUST stay the retention variant: pruning can shed the
earliest commits' stamps, and a fork child's index labelled `UnverifiedFork` leaves its inherited
history out, so "nothing earlier exists" is unprovable (#3588, #3766). An instant, or a version
read or fork, after the latest commit names that edge regardless; a history bound past it is
not a miss. For a version, the latest commit is the higher of the timeline's tip and the
branch's newest row: a tip that a legally shed mapping left below the rows proves nothing past
it (#2853). That relies on every commit writing at least one row (`CommitBatch::new` refuses an
empty batch, `api/commit.rs`), so the newest row's version is the latest commit. A version past
neither edge, between a branch's commits or on a branch with no commits, keeps the retention
variant (`classify_version_miss`, `version_miss_error`, `api/runtime/data.rs`; #3767, #3878,
#3765).
A fork child inherits its source's floor AND the timestamp coverage that attests it
(`BranchLocalState::inherit_retained_history`, `branch/state/fork.rs`, at every fork path).
The floor is durable only inside the manifest's retained-history extension, which is written
only with `CompleteSince` coverage (`build_manifest_with_sequence`,
`lifecycle/table_manifest.rs`); a child that took the floor alone lost it at the next reopen
and answered reads of pruned versions (#3794). A copy-on-write child publishes its manifest at
the fork, where a failed publish fails the fork (#3475), so the manifest carries the floor. An
empty child (a fork below every row its source holds) publishes no manifest and keeps the floor
in memory only, so a reopen loses it and its reads below that floor answer absent instead of
refusing. No product fork makes one above version zero: the pruner keeps a survivor of every
key below its floor, so a source with history at or below the fork version has a table there;
only the lifecycle entry point reaches it. A child that holds its rows in its
own tables keeps its own floor: nothing re-adds its source's rows (#3918), so its source's later
prunes do not reach it, and its own prunes raise its own floor. Not repaired, because recovery
cannot tell them from a healthy child with no floor (#3874, needs a format change, and moot
for new databases since no fork copies): a child a database written before #3794 holds, whose
copy is durable and whose manifest never recorded its floor, and a child that flushed its
rebuilt copy under a binary older than #3822. The open-time rebuild that gave a volatile child
its source's floor (#3822) went with the copies.
The floor never moves down (recovery contract R6). A pruning compaction whose proof floor is
below the live floor (a wider retention window after a reopen, or a fully copied fork child
pruning below the floor it inherited; either needs a timestamp tie at the boundary to pass the
coverage check) drops only rows under the live floor, which reads already refuse. Its install
sets the floor and the coverage start each to the later of the live value and the proof's
(`install_branch_compaction_prepared_plan`, `branch/state/compaction.rs`,
`raised_timestamp_coverage`, #3801). The floor rule is `retained_floor_not_regressed`
(`branch/pruning.rs`), the same one the off-lock background publish defers on (#3526).

**Audit**: Verify every caller of `before_timeline_error` (`api/runtime/data.rs`: the
at-timestamp read, wall-clock resolution, and the `ForkAtTimestamp` arm in
`api/runtime/mod.rs`) and of `version_miss_error` (the at-version read, the history bound in
`require_version_retained`, and `require_retained_version_watermark` for `ForkAtVersion`) passes
`timeline_proves_branch_birth`, evaluated BEFORE the timeline
lookup, since the scan fallback seeds the index on its way through. Verify the read path consults `version_below_retained_floor`
(`api/runtime/data.rs`) and the fork path consults
`require_fork_version_within_retained_floor` in BOTH the `ForkAtVersion` and `ForkAtTimestamp`
arms (`api/runtime/mod.rs::branch`) — a fork arm that validates only
`require_retained_version_watermark` / the timeline is the regression. Verify a pruning
install updates the floor and the timestamp coverage only under
`retained_floor_not_regressed` (`install_branch_compaction_prepared_plan`), and that every
other writer of the floor (manifest recovery, fork inheritance, reattach) copies a floor
rather than deriving a lower one (#3801). Verify nothing at recovery copies a source's rows or
its floor into a child (#3918). The engine's
capability services (KV, JSON, event, vector, graph — single and batch `_at_version` /
`_at` reads alike, #3485, #3581) enforce the floor one layer down, through that same storage
`read_point` / scan check, surfaced by `map_storage_error` in `persistence/adapter.rs` as
`history_unavailable.engine.persistence_history`; an engine read that resolves a version or
timestamp itself instead of passing the `ReadSelector` through is the regression there. A
batch that reads no row (one naming no key, or one whose every key the executor refused)
checks its position through `StorageRuntime::validate_read_bound` (`api/runtime/mod.rs`),
which runs that same `resolve_read_bound`, called from `read_rows` in
`persistence/adapter.rs` (#3763). Tests:
`read_at_version_below_retained_history_floor_is_rejected` (`api/tests/read.rs`),
`validate_read_bound_answers_each_position_as_read_point_does` (`api/tests/read.rs`),
`api_fork_below_retained_history_floor_is_rejected` (`api/tests/maintenance.rs`),
`batch_get_at_outside_the_retained_window_is_a_diagnostic_not_the_latest_state`
(`tests/engine_json_batch_as_of.rs`, `tests/engine_kv_batch_as_of.rs`),
`read_at_timestamp_before_the_timeline_under_a_floor_keeps_the_retention_refusal`
(`api/tests/read.rs`),
`classify_version_miss_truth_table` (`api/runtime/data.rs`),
`test_read_at_a_version_outside_the_timeline_names_the_edge`,
`test_history_bounded_before_the_first_commit_names_the_edge` and
`test_read_at_a_version_below_the_floor_keeps_the_retention_refusal` (`api/tests/read.rs`),
`test_fork_at_a_version_outside_the_timeline_names_the_edge`,
`test_a_version_before_an_unproven_timeline_keeps_the_retention_refusal` and
`test_a_fork_past_a_timeline_its_rows_outlive_keeps_the_retention_refusal`
(`api/tests/branch.rs`),
`a_fork_child_names_its_first_commit_only_from_a_timeline_that_covers_its_birth`
(`api/tests/branch.rs`), `test_fork_child_inherited_floor_persists_across_reopen`
(`api/tests/maintenance.rs`, a real prune, then a current and a historical copy-on-write fork
and a fork past the depth limit, whose source materializes first, after a clean close and after a crash), `a_fork_child_inherits_the_source_floor_with_its_coverage`
(`branch/state/fork.rs`), and `opt_in_retention_prunes_old_versions_end_to_end`
(`tests/version_retention.rs`, through a real pruning compaction),
`test_a_pruning_compaction_below_the_live_floor_keeps_the_floor` and its direction control
`test_a_pruning_compaction_at_or_above_the_live_floor_raises_the_floor`
(`branch/tests/row_pruning.rs`), and
`test_a_foreground_prune_below_the_live_floor_keeps_reads_below_it_refused`
(`api/tests/maintenance.rs`, #3801), and the direction controls
`test_a_durable_fork_child_keeps_versions_its_source_prunes_later` and
`test_a_durable_fork_child_that_pruned_keeps_its_own_floor` (`api/tests/maintenance.rs`, a
layer-less child whose every layer was materialized).

### MVCC-010: Paginated reads seek from version-independent key positions and re-seek past tombstones

A page cursor is a key position, never an offset, and every seek target derived from it
is a pure function of the cursor bytes and the key layout — never of the version being
read. Two consequences carry the contract: a write landing before the cursor can neither
skip nor repeat a row across pages, and the same cursor names the same position at every
`as_of`, so a historical walk and a latest walk over the same cursor chain visit the same
keys. Storage scans are `*_including_tombstones` and the engine filters, so a page loop
bounds *visible* rows by re-seeking: it resumes at `exclusive_after_key` of the last *raw*
row it saw and keeps scanning until it holds `limit` live rows or the range is spent.
Counting tombstones toward the page — the obvious "optimization" — under-fills pages, most
visibly on `as_of` reads at versions where most rows are tombstoned. KV list has relied on
both rules since V1 (`kv/service.rs::scan_keys_after_cursor`); the graph node, type-index
and neighbor pages joined them when they moved from materialize-and-slice to seek-and-bound
(#3458 / #3473 / #3489, `persistence/scan_ordered.rs`). Encoding the read version into a
cursor, seeking by "skip N rows", or requesting `limit` raw rows once and filtering after is
the violation.

The re-seek is linear only because storage stops where its page does. A raw scan with a
`limit` returns the first `limit` rows the caller keeps, tombstones included
(`map_scan_rows`), and its branch walk stops at that row: a tombstone counts toward the walk's
limit, and only a row TTL-expired at the caller's frontier does not
(`row_counts_toward_scan_limit`, `branch/read.rs`). When the walk read on to the `limit`-th
*live* row, a loop paging a run of T tombstones re-walked the rest of the run on every call,
about T²/limit rows, though it received the same rows (#3974).

**Audit**: Verify every cursor-paginated read derives its seek key from the cursor and the
key layout only — `bucket_seek_start(fixed_prefix, len, bound, inclusive)` in
`persistence/scan_ordered.rs` and the `text_bucket_*` / `next_prefix` /
`exclusive_after_key` helpers in `persistence/key.rs` take no version or selector; the
`ReadSelector` reaches the adapter's `scan_range` unchanged. Verify each page loop resumes
at `exclusive_after_key` of the last raw row and filters tombstones after the scan. Tests:
`tombstone_heavy_walk_fills_pages_with_live_rows` (`tests/engine_graph_cursor_contract.rs`),
`kv_list_page_cursor_walk_and_tombstone_skip_cross_raw_page_boundary`
(`tests/kv_pagination.rs`), and `both_direction_walk_crosses_legs_and_holds_at_version`
(`tests/engine_graph_cursor_contract.rs`) for the same-cursor-at-every-`as_of` half. For the
storage walk: verify both merge loops in `branch/read.rs` stop on
`row_counts_toward_scan_limit`, and that it counts exactly the rows
`row_is_expired_at_selected_frontier` keeps
(`a_row_counts_toward_the_scan_limit_exactly_when_the_scan_mapping_keeps_it`,
`api/runtime/data.rs`). Tests: `a_limited_scan_stops_at_its_limit_th_row_tombstones_included`
(`branch/tests/scan_runtime.rs`), `a_limited_scan_over_a_tombstone_run_is_the_oracle_prefix`
and, under `perf-trace`, `a_limited_scan_over_a_tombstone_run_emits_only_its_page`
(`api/tests/historical_scan_limit.rs`).

---

## ACID — Atomicity, Consistency, Isolation, Durability Invariants

### ACID-001: Single WAL record per transaction

Each commit MUST produce exactly ONE `WalRecord` containing its complete stamped writeset.
This ensures atomicity of recovery — a commit is either fully replayed or not at all.
Partial (torn) final records are detected at decode and repaired as provably-unacked
(DUR-005 bounds when a repair is legal). Since W3.1c the payload is the user rows only —
the commit stamp is durable on the record itself, not as materialized timeline rows
(DUR-013).

**Audit**: Find `prepare_commit_rows` (`commit/cache.rs`) and `build_wal_record`
(`commit/durable.rs`). Verify all mutations compose into one `WalCommitPayload` → one
`WalRecord`, appended once; verify no path writes multiple records per commit. Tests:
`single_record` (testkit durable contract), `single_record_service`
(`service/wal/tests/corruption.rs`).

### ACID-002: WAL before storage; post-WAL failure fail-closes through the gate

The durable commit protocol MUST order: validate → admit → conflict-check → allocate → WAL
append → storage apply → visible publish. A WAL-append failure returns before any apply.
A storage-apply or publish failure AFTER a durable WAL append is NOT reported as success
and NOT swallowed: it records a `CommitUnresolvedDurable` gate fact and returns a
durability-uncertain error; the global unresolved-durable gate then blocks cross-branch
visible-version advance past the in-flight version until replay reconciles and clears
exactly the matching fact. BS5 write groups preserve the same law with caller-sequenced
durability: `append_deferring_durability` accumulates like Standard, and one covering
`force_durable` must precede any covered ack or visible publish.

**Audit**: Trace `commit/durable.rs`: WAL-failure early return; the durable-but-not-visible
arm recording the gate fact and erroring; the gate check at admission. Verify replay clears
only the exact matching fact (`commit/replay.rs`). For groups: verify the covering-sync
ordering (`api/runtime/commit_group.rs`, DUR-003/DUR-004 hold the adjacent ordering law).

### ACID-003: Per-branch commit guard prevents TOCTOU

Every mutating commit MUST hold the per-branch commit guard from admission through apply and
publish. The guard is a nonblocking fail-fast token (`CommitBranchGuard`, RAII), not a
blocking lock: same-branch contention is a documented fail-fast; retry policy belongs above
the commit runtime. Without the guard, a concurrent commit could mutate the branch between
conflict validation and apply, acting on a stale validation.

**Audit**: Find `admit_mutating_commit` (`commit/branch_registry.rs`) and verify it is
unconditional for every mutating batch, and the RAII `_admission_guard` lives through apply +
publish in both `commit/durable.rs` and `commit/cache.rs`.

### ACID-004: Blind writes are guarded commits that skip only conflict sources

There is NO blind-write fast path in V1: writes without read facts take the same admission,
per-branch guard, allocation, WAL, apply, and publish path as every mutating commit. What a
blind write legitimately skips is conflict-SOURCE capture — with no read/CAS facts there is
nothing to validate against, so the (potentially expensive) conflict source is not built.
Safety needs no special argument: the guard serializes same-branch commits, and MVCC-004
keeps unpublished versions invisible.

**Audit**: Verify `commit_conflict_validation_needs_source` gates only source construction
(`commit/durable.rs`) and that no code path bypasses `admit_mutating_commit` for an
empty-read-set batch. Grep for any resurrected "blind" fast path — its existence would be
the regression.

### ACID-005: Recovery replay is idempotent

WAL replay MUST be idempotent — replaying the same record twice produces the same state as
replaying it once (a crash during recovery can cause re-replay). V1 enforces this by
EXPLICIT duplicate classification, not silent overwrite: `classify_replay_rows` inspects the
target state and maps each record to Absent → apply, byte-identical Exact → AlreadyApplied
(skipped and counted), value Mismatch / Partial overlap → fail closed. Divergent bytes at a
replayed internal key are corruption, never resolved by overwrite. One Partial is expected,
not damage: a commit a pruning compaction dropped part of after it was flushed. A commit's rows
reach the durable tables together (a flush seals whole commits; compaction only rewrites and
prunes them), so its installed rows prove it was flushed, and `settle_pruned_replay` takes it
as AlreadyApplied, re-applying nothing, exactly when the pruner could have dropped the rest
(CMP-002): the commit is below the branch's restored version floor AND below the timestamp
floor its `CompleteSince` coverage records, and every missing row is a value with a newer value
of its key below both floors (`missing_rows_superseded`) — the survivor `DropOlderVersions`
keeps before dropping older values; it never drops tombstones, so a missing tombstone is damage.
Anything else, at or above a floor, without that survivor, or a missing tombstone, still fails
closed (#3797 — it failed the open after a crash under
version retention). A fully pruned commit classifies Absent, and settles by the same rule:
below both floors with a survivor for every row, it is AlreadyApplied rather than re-applied,
so a prune stays durable across a crash (recovery contract R4, #3800). An Absent commit that
fails the rule replays: it may never have been flushed. One that meets it was flushed: its
survivors are in the tables, and flushes seal commits in version order. The rule matches
`DropOlderVersions`, the only policy production prunes with; a policy whose survivor can sit
at or above the floor (`DropExpired`) would need its own. The checkpoint delta holds the same hazard (rows still volatile when
the checkpoint was taken, pruned from the tables since), and every delta install point that can
meet a floor drops a row under the same rule against the manifest-recovered state
(`drop_pruned_checkpoint_rows`, `lifecycle/recovery.rs`: the seeded branch's
checkpoint-and-manifest combine and the non-seeded combine in
`install_non_seeded_checkpoint_rows`, which every recovered non-seeded branch takes since #3903).
The seeded branch with no table manifest has no floor, so its arm installs every row. The rule's
two halves are shared:
`below_retained_floors` and `pruned_row_has_survivor` (`commit/replay.rs`). The last route back,
the fork rebuild that re-added a copied child's pruned versions from its source on every
reopen (#3824), went with the copies (#3918).

**Audit**: Find `classify_replay_rows` / `ReplayDuplicateState` / `settle_pruned_replay`
(`commit/replay.rs`). Verify all four arms, that the fail-closed arms are reachable from the
recovery path, and that only a Partial or Absent commit strictly below both of the view's
floors with a survivor for every missing row settles. Verify every checkpoint-delta install
into a branch that has a floor passes through `drop_pruned_checkpoint_rows`; the seeded branch
recovered with no table manifest has no floor and no survivor, so its arm needs none (the
non-seeded path filters every branch, empty or not). Tests:
`commit/tests/replay.rs` (`replay_takes_a_partly_pruned_commit_below_the_floor_as_applied`
with its at-floor control, `replay_takes_a_fully_pruned_commit_below_the_floor_as_applied`
with its no-survivor control), `settle_pruned_replay_truth_table` and
`below_retained_floors_truth_table` (`commit/replay.rs`),
`test_checkpoint_rows_go_only_when_the_pruner_could_have_dropped_them` and
`test_a_survivor_is_a_newer_value_below_both_floors`
(`lifecycle/tests/branch_lifecycle/pruned_checkpoint.rs`),
`test_a_crash_after_pruning_part_of_a_commit_reopens` and
`test_a_crash_after_pruning_does_not_bring_pruned_versions_back` (`api/tests/maintenance.rs`,
the seeded and a created branch).

### ACID-006: Always mode is fsync-before-visible

In `Always` mode, the WAL bytes covering a commit MUST be fsynced before the commit's
visibility publishes and before its ack returns; a crash after the ack MUST NOT lose the
commit. Solo path: `force_durable()` runs inline (flush the pending append buffer, THEN
sync — flush-before-fsync is load-bearing), and `require_append_satisfies_policy` rejects an
unforced Always append. Group path: the leader's ONE covering fsync precedes the phase-2
publish for every member (DUR-003/DUR-004 hold the surrounding ordering).

**Audit**: Verify `force_durable` orders flush-then-sync (`service/wal.rs`); verify the
unforced-Always rejection (`commit/durable.rs`); verify the group's covering-sync-before-
publish (`lifecycle/durable/bootstrap.rs`, `api/runtime/commit_group.rs`). Contract tests:
`check_always_success`, `check_unforced_always_rejection` (testkit durable contract).

### ACID-007: Standard mode is deferred durability — shed-on-crash is the contract

`Standard` mode promises NO time-bounded fsync window. Commits publish visibility with no
covering fsync; unsynced acks are LEGALLY shed by a crash. Durability advances only at
explicit events — segment rotation seals, checkpoints, and close all `force_durable` — and
the sync-attested watermark (DUR-005) records exactly what is promised, so recovery restores
a prefix of acknowledged history and never fabricates beyond it. The 500ms append-buffer
trickle-flush is a WRITE (bounding abrupt-kill exposure of buffered bytes), not an fsync,
and promises nothing. There is no interval/batch fsync configuration and no background sync
thread; `DurabilityPolicy` is bare `Standard | Always`.

**Audit**: Verify the Standard group finish captures no sync ticket and publishes without a
covering fsync (`lifecycle/durable/bootstrap.rs`); verify durability events at rotation,
checkpoint, and close (`service/wal.rs`); verify no time-based fsync mechanism exists. The
shed-prefix direction is pinned by the process-crash testkit
(`sigkilled_child_recovers_a_prefix_of_acknowledged_history`).

### ACID-008: A write holds its branch's writer from its first read to its last commit; a read answers from one snapshot

The engine's capability services borrow `&self`, so threads sharing one `Database` run
operations at once. Strata's model is that reads are concurrent and writes are exclusive per
branch (`docs/architecture/engine/write-isolation-contract.md`). Every engine write operation
takes its branch's `BranchWriter` (`persistence/writer.rs`) at its public boundary, before its
first read of the branch, and keeps it through its last commit. `StoragePersistence::commit`
requires `&BranchWriter`, so no commit reaches storage without one, and it asserts, in
release builds too, that the plan's branch is the writer's.

So nothing commits to the branch between a write's reads and its commit. A value derived
from what the write read cannot overwrite a commit it never saw: an event log's next sequence
and head hash, a JSON document under a path write, the space index, graph counts and
adjacency. A multi-commit operation (a chunked graph or space deletion, `bulk_insert`, the
pending-deletion sweep) holds the writer across all its commits, so no other write lands
between them.

The rules:
- Writers on different branches never wait for each other.
- Deleting a branch drops its lock only if nothing holds or waits on it
  (`BranchWriters::forget_if_idle`, from `StoragePersistence::delete_branch`), so the map
  does not keep one lock per branch name ever written (#3785). Every `acquire` takes its
  reference while the map is locked, so the check cannot race one. Dropping a lock in use
  would hand the next writer a fresh lock beside it: two writers on one branch.
- A write takes its branch once. Helpers receive the writer as `&BranchWriter`, and a
  public write that another public write calls is split so that only the outer one takes
  it. The lock records its holding thread and panics on same-thread re-entry ("re-entered"),
  so a nested acquisition fails a test instead of deadlocking.
- No caller code runs under a writer. A batch write drains the caller's iterator before it
  takes its branch, because the iterator may itself write the branch: drained under the
  writer, it would re-enter on one thread or deadlock against a producer on another.
- A write that hands off to another write of the same branch drops its writer first (the
  promotion commit before the catalog publish seeds the target's space rows).
- Paths that run only under `&mut Database` take the writer too, uncontended: bootstrap,
  branch operations, space administration, vector. Control rows commit under the system
  branch's writer. Promotion plans from the target's rows before it takes the target's
  writer, and drops it between the pending-sweep commits and the promotion commit; that is
  sound only because the `&mut` borrow already excludes every other writer, and it must
  take the writer before planning if branch operations ever move to `&self`.
- Reads take no writer, and never wait for one.

The read half: a read operation made of more than one storage read answers from one
snapshot. It runs against one `PersistenceReadView` (`StoragePersistence::read_view`, over
storage's `BranchReadSnapshot`), which answers every point read, prefix scan and range scan
from the frontier loaded when the view was taken. A commit that lands while the read runs is
visible to all of it or to none of it: an existence check and the read it guards, an index
and the rows it hydrates, a log's metadata and the events it counts, every refill of a page.

The rules:
- A capability service makes its point reads and scans through its `reads: RowReads`
  field, never on `persistence` directly. A service reads live; its `in_one_view` runs a
  read operation's body on a copy whose `reads` is one view. Writes read live, under their
  writer. The reads a service still makes on `persistence` are one snapshot each by
  construction: `read_rows`, and `get_versions`' history read, whose commit-time lookup is
  keyed by versions that never change.
- A multi-read public read runs its body in one view (graph's readers, event `range`,
  `verify_chain` and `list_types`, kv and json paged scans). A read running in a view never opens another
  (debug-asserted): a second view would tear the read again.
- A batch of point reads with nothing else to read may use `read_rows`, which reads its
  batch from one snapshot (`batch_get`, `batch_exists`).
- A read that makes one storage read, or reads a pinned `as_of` position, needs no view:
  history at a pinned position does not change.
- The view is released before work that needs no more reads (`adjacency_index` decodes its
  edges after it), so a read pins old tables no longer than its reads need them.
- Vector readers are not on views yet. They are latent while `Database::vector` takes
  `&mut self`, and must move before it takes `&self` (#3787).

The cost, accepted: same-branch writes are serial, covering fsync included, so under
`Always` durability concurrent writers of one branch no longer share an fsync (the #3782
measurement put that sharing at 2.0–3.3× for eight threads; cache and `Standard` modes
gained nothing from it). Cross-branch writers keep group commit.

A write path that reads before taking its writer, or commits under another branch's, can
silently lose an acknowledged write (#3776: 400 acknowledged appends, 200 stored). That is
the regression.

**Audit**: For every `StoragePersistence::commit` call site, verify that:
- the writer it passes was taken at the operation's public boundary, before the operation's
  first read of that branch, and stays alive through the operation's last commit;
- it is the writer of the plan's branch;
- no path reachable while it is held takes the same branch's writer again, or runs caller
  code (an iterator or closure the caller passed in).

For every public read of the `&self` capability services (kv, json, event, graph), verify
that it makes one storage read, or reads `read_rows` alone, or runs its body in
`in_one_view`; and that no point read or scan goes through `persistence` instead of
`reads`.

Verify that `commit` still requires `&BranchWriter`, and that the conformance harness
(`concurrency_conformance/`) lists nothing in `KNOWN_GAPS`. Verify that nothing removes a
lock from the writer map except `forget_if_idle`, and that it removes one only when the map
holds its sole reference.

Tests:
- `a_branch_has_one_writer_at_a_time_and_branches_do_not_wait_for_each_other`,
  `a_write_that_takes_its_branch_twice_panics_instead_of_waiting_for_itself`,
  `forgetting_an_idle_branch_drops_its_lock_and_the_branch_writes_again`,
  `forgetting_a_held_branch_keeps_its_writer_exclusive` and
  `forgetting_a_branch_while_its_writers_come_and_go_never_admits_two_at_once`
  (`persistence/writer.rs`);
- `test_a_deleted_branch_leaves_no_writer_lock_behind` (`branch/service.rs`): deleted
  branches keep no lock, and a name created again writes;
- the `caller_iterator_tests` module (`data/`): kv and json batch writes whose iterator
  appends to the same branch land both writes;
- the `concurrent_append_tests` module (`data/event/`): a second append, and a replay, wait
  for a held append and land after it, in cache and durable mode; the writer is held through
  the commit; an append to another branch is not held up;
- the concurrency conformance harness: every ordered pair of kv, json, event, graph and
  space-registration operations, readers held between their reads included (paged kv and
  json reads among them), is serializable at every window, in cache mode and in durable
  mode (the event family per PR, every family nightly);
- the randomized linearizability checker (`concurrency_conformance/checker.rs`): random
  histories of two or three threads, with random pauses at persistence calls, each explained
  by a serial order that keeps program order and real-time precedence and replays every
  answer and the final state (128 histories per catalog per PR; a soak in both modes
  nightly, in the `concurrency-conformance` lane);
- the `read_view_tests` module (`data/`): kv and json paged scans and list pages held between
  their raw scans, kv and json `batch_exists` held between their keys, and event
  `list_types` held between its probes each answer from the snapshot they began on;
- the `read_snapshot_*` tests (`storage/src/api/tests/read.rs`): a snapshot answers each
  point read, prefix scan and range scan as the lone read does, from the frontier it loaded;
- `concurrent_appenders_through_one_handle_keep_every_acknowledged_event`
  (`tests/engine_event.rs`).

---

## ARCH — Cross-Cutting Architectural Invariants

### ARCH-001: One version domain for GC

All data-bearing entries (KV pairs, JSON documents, event-log events, vector records, graph
elements, and branch metadata) are stored as branch-aware KV rows stamped with ONE
commit_version domain. Retention floors and pruning operate in that single domain and
protect ALL rows regardless of primitive type.

Event sequence numbers (`EventSequence(u64)`) are payload metadata stored within the row,
not an independent version axis. Pruning by commit_version therefore correctly governs every
primitive.

**Audit**: Verify every engine primitive persists through one `CommitPlan` → one
commit_version (engine `persistence/adapter.rs`, the per-primitive services). Verify
`EventSequence` lives in the key/value payload (engine `data/event/types.rs`), never as a
version axis. Verify pruning floors are commit-version-domain only (`branch/pruning.rs`).

### ARCH-002: One atomic publication boundary

All writes in a transaction share a single commit_version. A reader at `max_version < commit_version`
sees NONE of them. A reader at `max_version ≥ commit_version` sees ALL of them. There is no
intermediate state where some writes are visible and others are not.

The vector index (V1's only secondary index) is updated AFTER storage application, in a
separate commit off the write path — eventually consistent by design; a query through the
index may temporarily miss newly-committed entries. KV rows are always authoritative.

The boundary holds across a read verb's entries, not only within one read: a verb that
answers several entries and promises one snapshot (`json.batch_get`, `kv.batch_get`) reads
them all from one view, so a commit landing mid-batch is visible to every entry or to none
(#3582, #3581).

**Audit**: Verify all rows in a commit share one stamp (`prepare_commit_rows`,
`commit/cache.rs`). Verify no reader can observe version V while its apply is in flight
(the guard + MVCC-004's publish ordering). Verify the vector index update is a separate
post-apply commit (engine `data/vector/service.rs`). Verify every multi-entry point read
that promises one snapshot goes through `StorageRuntime::read_points` (one
`load_published_snapshot` per batch, DUR-001's order) via the engine's
`StoragePersistence::read_rows`, never a `read_row` per entry; pinned by the off-lock stress
readers' `read_points_checked` (`api/tests/off_lock_concurrency.rs`) and the engine's
`data/json/batch_snapshot_tests.rs` and `data/kv/batch_snapshot_tests.rs`.

### ARCH-003: KV rows are the single source of truth

All persistent state lives in branch-aware KV rows. Derived state (vector index artifacts —
V1's only secondary index) can be fully rebuilt from the rows; losing it MUST NOT lose data —
queries degrade to exact KV scans until rebuild. Source rows are authoritative; derived
state may accelerate retrieval, never replace it (engine charter rule 26).

**Audit**: Verify vector artifacts rebuild fully from KV (engine `data/vector/artifact.rs`)
and index loss degrades to the exact scan path (`data/vector/service.rs`). KNOWN GAP: the
production recovery path does not auto-rebuild vector artifacts (the seal/build primitives
are testkit-wired); data-safety holds via the scan fallback — verify that fallback is
reachable when artifacts are absent.

### ARCH-004: One recovery model with deterministic ordering

Recovery follows one fixed sequence (stated per step in
`docs/architecture/storage/recovery-contract.md`):
1. Assembly.
2. The seeded branch: checkpoint install and timeline seed, quarantine inventory, its table
   manifest, flush-watermark validation, orphaned-delta detection, the WAL fence scan, then
   its checkpoint/manifest COMBINE and timeline re-seed.
3. Catalog replay, pending releases, then the non-seeded branches' manifests, orphans,
   checkpoint rows, COMBINE and timeline groups.
4. WAL replay, ending with recovered-clock restoration.
5. Fork-child reattach (a child the branch catalog names with no manifest, #3475), then
   timeline completion: parentless branches from their own rows, then fork children from
   their parents (DUR-020). Nothing re-materializes a child from its source (#3918).
6. Timestamp-coverage re-establishment, then format upgrade.
7. The reattach publish: the branch catalog, then each reattached child's manifest (COW-005).

Each step's output MUST NOT depend on a later step's output. Clock restoration precedes the
fork reattach safely: a reattach adds no row. Replay MUST be deterministic (same records → same state)
and idempotent (ACID-005). There is one version domain — `WalRecord` is keyed by
commit_version; no separate txn-id axis exists to diverge.

**Audit**: Trace `LifecycleRecoveryRuntime::recover` (`lifecycle/recovery.rs`) and
`complete_recovery` (`lifecycle/durable/bootstrap.rs`). Verify the step order and the
absence of forward dependencies. The DST whole-DB simulation is the volume lane for
determinism/idempotence.

### ARCH-005: Pruning proceeds only under a complete, fresh safety proof

Below-floor row deletion MUST be gated by a `BranchCompactionPruningProof` that jointly
attests, in ONE validation: `retained_version_floor ≤ visible_version`,
`pinned_view_floor ≥ retained_version_floor` (MVCC-005), no readable inherited layers over
the candidates, candidate tables not shared with any other branch, table-manifest coverage
≥ the floor, healthy recovery state — and a branch-state fingerprint binding the proof to
the actual current contents (a stale proof is refused). This proof-gate model replaces the
pre-V1 global `gc_safe_point`; COW children remain safe because shared tables are excluded
by the not-shared gate and retained by COW-001's reachability. The proof BUILDER is a
partner to this gate, not a bypass: when it cannot satisfy a gate it returns NO proof, so
the compaction degrades to KeepAll rather than building a proof that will be rejected at
apply. In particular a floor whose timestamp coverage is `Unknown` skips pruning up front
instead of hard-failing the maintenance task (#3520) — the coverage-vs-floor rule
(`BranchTimestampCoverage::covers_timestamp_floor`) is one predicate shared by the builder's
skip and the apply-time `validate_timestamp_floor` rejection.

REOPEN COVERAGE (#3524): a recovered branch defaults to `Unknown` coverage (only a
born-in-process branch is marked complete; the manifest's retained-history extension
restores a PRUNED branch's `CompleteSince` boundary, but a never-pruned branch has no
extension). Left as-is, opt-in retention would silently never prune after any restart. So a
HEALTHY recovery fills in coverage for a never-pruned branch (no floor, currently `Unknown`)
as `Complete` — its full durable history is provably present — while never overwriting a
pruned branch's restored `CompleteSince`, and a degraded/failed recovery stays the
conservative `Unknown` (shed history must not be attested). `Complete` and `Unknown` are
read-identical, so this enables pruning without changing any read
(`reestablish_recovered_timestamp_coverage` / the pure `recovered_timestamp_coverage`,
`lifecycle/durable/bootstrap.rs`, run once at recovery after floors + timelines are restored).

OFF-LOCK PRUNING (#3526): background compaction builds the proof under the lock at START but
prunes on a start-time SNAPSHOT off-lock and installs under the lock at PUBLISH — so the
proof cannot be trusted at install by its build-time fingerprint alone. The fingerprint is
content-bound to the active memtable, so a benign above-floor commit would trip it, and the
proof's `candidate_tables_not_shared` gate is a FROZEN boolean that a concurrent fork of this
branch (changing neither this branch's fingerprint nor that boolean) does not flip. So the
publish path RE-VALIDATES against the LIVE branch, checking only the safety gates a
concurrent op can flip — live shared-table safety,
retained-history-floor movement, inherited layers, recovery health, timestamp coverage — and
DEFERS (discarding the pruned output) when
any fails, mirroring the stale-candidate deferral. The content fingerprint is deliberately
NOT re-checked there: dropping below-floor versions is invariant to concurrent above-floor
commits (input-table freshness is covered by `require_candidate_current`, the floor rises
monotonically). Below-floor deletion still happens only under gates validated at the moment
of install, under the lock — so ARCH-005 holds for the off-lock path too, with the
authoritative gate at publish rather than build.

The recovery-health gate refuses on ANY degraded health, telemetry debt included, so a
routine operation must not record health debt. A branch delete records none for the tables
its release plan protects (#3831). That plan is built without a runtime registry, so every
protection is `StillReachable`: another live branch (or a test-only reachability pin) still
names the table, as a copy-on-write parent does for every table it has not rewritten since
the fork. Reclaim keeps such tables by reachability (COW-001). The debt it used to record
turned version pruning off until the next reopen. Test:
`test_deleting_a_fork_keeps_health_and_version_pruning` (`api/tests/maintenance.rs`).

**Audit**: Find `BranchCompactionPruningProof::{validate_static, validate_for_branch}`
(`branch/pruning.rs`) and the call site before policy execution
(`branch/state/compaction.rs`). Verify a proof missing ANY gate is rejected and the
fingerprint freshness check is load-bearing. Off-lock re-validation:
`revalidate_pruning_for_publish` + the pure `pruning_publish_gates_hold`
(`lifecycle/durable/maintenance.rs`), called in `begin_compaction_publish` before the
install. Reopen-coverage pins: `test_retention_optin_on_reopened_db_prunes_after_coverage_reestablished`
(`api/tests/maintenance.rs`, a reopened never-pruned branch prunes) + the
`recovered_timestamp_coverage` truth table (`lifecycle/durable/bootstrap.rs`); the
`covers_timestamp_floor` / `validate_timestamp_floor` truth tables (`branch/pruning.rs`)
pin the coverage-vs-floor rule; the prune-when-covered direction stays pinned by
`api_opt_in_version_retention_prunes_old_versions`. Routine operations record no health
debt (#3831): verify durable `delete_branch` records none for its release plan's protected
tables, and that the plan is built with no runtime registry
(`release_plan_after_removing`, `lifecycle/branch_lifecycle.rs`), so every protection is
`StillReachable` (debug-asserted). Pinned by
`test_deleting_a_fork_keeps_health_and_version_pruning`. Off-lock pins
(`lifecycle/tests/durable.rs`): `test_background_compaction_prunes_under_retention` (prunes),
`test_background_prune_defers_when_fork_shares_tables_mid_window` (Hazard A → defer),
`test_background_prune_publishes_despite_concurrent_above_floor_commit` (Hazard B → still
prunes), and the `pruning_publish_gates_hold` truth table.

### ARCH-006: RETIRED (2026-08-19) — transaction timeout

Retired: its subject was removed. V1 has no public manual transactions, no long-lived
transaction handles, and no `gc_safe_version` to starve — reads capture short-lived
per-operation read views, and pruning safety is the proof-gate law (ARCH-005/MVCC-005).
The ID is preserved per the no-renumber rule. If long-lived read pins ever return (e.g. a
public snapshot surface), resurrect this entry as a pin-lifetime bound.

### ARCH-007: Durable authorities are enumerated, with declared coupling points

V1's durable authorities are: the `DatabaseManifest` (identity, codec, active WAL segment,
snapshot watermark/id, `flushed_through_commit_id`), per-branch `TableManifest`s, the
`BranchCatalogManifest`, the `PendingReleasesManifest`, and the sync-attested
`meta/wal-watermark` singleton (deliberately OUTSIDE the manifest family — DUR-005). Each
governs its own domain; cross-domain reads are limited to DECLARED coupling points, of which
the load-bearing one is `flushed_through_commit_id`: recovery reads it to detect an orphaned
delta and to run the checkpoint/manifest COMBINE (DUR-010). It also bounds the replay start
once the recovered table manifest covers it. That coverage check reads the manifest's
retained-history floor, because a version below the floor needs no row (#3804). The publish
proof exempts no more than that floor does, so the open accepts every watermark it publishes
(DUR-021, #3829). Undeclared cross-authority reads
are the regression this entry guards against. The `DatabaseManifest` is additionally the
FIRST durable publish of a new store (only lock and temporary objects legally precede it),
and its replace is atomic — so a store holding any WAL/meta/table/snapshot/quarantine object
without a manifest has LOST its authority and MUST refuse to open rather than fabricate a
fresh one (#3015: fabrication silently reset the snapshot-id floor and checkpoint lineage).

**Audit**: Enumerate the authorities (`format/manifest.rs`, `layout/mod.rs` for the
watermark). Verify recovery's cross-domain reads are exactly the declared set
(`lifecycle/recovery.rs` — orphaned-delta detection, the COMBINE, and the flush-watermark
coverage check in `validate_flush_watermark_is_recoverable`); flag any new
durability-manifest field consulted for table-loading decisions or vice versa. For the
creation-ordering law, verify `load_or_create_manifest` (`lifecycle/durable.rs`) refuses on
`durable_residue_exists` and that no creation-path publish precedes `create_initial`.

### ARCH-008: Fork version creates an implicit retention floor for shared tables

When branch B inherits tables from A at fork version V, rows with `commit_version ≤ V` in
those tables MUST remain accessible to B for as long as B's layer references them. The chain:
tables are immutable (LSM-007); A's compaction creates NEW tables; the superseded shared
tables stay retained because B's inherited-layer references keep them reachable
(`SharedTableRegistry` runtime references + COW-001's manifest reachability + ARCH-005's
not-shared pruning gate); B reads the unchanged old tables. A layer-less child owns its rows,
so no retention rides its source (#3918).

**Audit**: Verify the chain end to end: `is_runtime_referenced`/`is_reachable`
(`branch/facts.rs`), the reachability snapshot rebuild, and the `candidate_tables_not_shared`
pruning gate. A pruning or sweep path that consults none of these is the regression.

### ARCH-009: Manifest-frontier deletion pin

A table object is physically deletable ONLY when referenced by neither the last
durably-confirmed per-branch manifest nor any in-flight (pending) publication. Deletion is
always a post-publish Quarantine→Purge sweep — never inline with an install (CMP-004's
ordering law generalized to every object class). This is the object-store generalization
that makes crash-at-any-point recovery sound: whatever manifest recovery selects, its listed
objects exist.

**Audit**: Find `manifest_frontier_pinned_objects` (`lifecycle/table_manifest.rs`) and its
consumption in `reclaim_pinned_table_objects` (`lifecycle/durable/maintenance.rs`). Verify
both frontier legs (confirmed + pending) pin, and no deletion path bypasses the sweep —
including the close-time reclaim drive (`lifecycle/durable/close.rs`), whose quarantine arm
reuses `DurableTableObjectSweepRunner`. A swept object also leaves the durable table
catalogue (`forget_objects`, #3619); only objects the sweep already proved unreachable and
moved are forgotten.

**Stage mechanics (#3721).** The sweep's stage publishes the quarantine inventory entry,
then creates the quarantine object, and only then deletes the source. On a backend that
advertises `DurableLink` (local-fs), the quarantine object is created by a hard link to the
source: `link(2)` is atomic and no-clobber, and it is durable once the quarantine parent is
fsynced. No payload byte is copied. Every other backend keeps the durable byte copy, and so
does a link that fails before becoming visible because this filesystem cannot link these
paths (`quarantine_stage_mode` / `link_failure_action`, `service/quarantine/mutation.rs`).
Either way, every crash state is one the copy already produced:
- the inventory entry with the quarantine object absent (the purge clears it and the source is re-swept);
- both names present with the same bytes (the retry deletes the source);
- the quarantine object alone.

The source's removal is the ordinary `delete_object`, including its #3692 directory
pruning. Pins:
- `link_failure_action_truth_table`
- `quarantine_stage_mode_truth_table`
- the local-fs crash windows in `service/quarantine/tests/local_fs_link.rs`
- `api_sweep_moves_superseded_tables_into_quarantine_and_never_the_live_output`

### ARCH-010: The error-code registry is the single authority for an error's row

An error's public class, retry policy, commit outcome and suggested fix are the registry
row for its code — always, and never a per-site or per-class table beside the registry.
In engine, every `EngineError` constructor resolves its row through one lookup
(`diagnostics/registry.rs::registry_row`) inside one private builder, and the status
constructor is crate-private with that builder as its sole caller (#3280). In executor, the
row is resolved unconditionally at the boundary (`ExecutorError::new` → `resolve_row` →
`status_from_row` in `error.rs`), and a status arriving from a peer — an engine status, an
inference error, a status over IPC from another build — is re-resolved the same way, keeping
only the peer's message, ids, structured `details` and `hints` (#3244). A construction site
therefore owns exactly four things: the code, the message, `details` and site `hints`; a hint
that would restate the row's fix is omitted rather than duplicated (#3241). The regression
this guards against is the class that produced #3237 / #3241 / #3243: a private
`match` on a code or a class that returns a retry policy, a commit outcome or a remedy string,
which then drifts from the registry while `strata agents errors` keeps publishing the row.

**Audit**: (1) `EngineErrorStatus::new` has no caller outside `EngineError::build`
(`diagnostics/error.rs`). (2) No `match` on `EngineErrorClass` / `ErrorClass` / an error
code returns a `RetryPolicy`, a `CommitOutcomeStatus` or a `&'static str` remedy outside
`engine/diagnostics/registry.rs` and `executor/error_registry.rs`; the old names to grep for
are `default_retry_policy`, `default_commit_outcome`, `public_class_for_legacy` and
`suggested_fix_for_class` — all must stay absent. (3) The sweeps still cover every code and
every storage variant: `diagnostics::error::tests::test_constructed_errors_carry_the_registry_row`
and `persistence::adapter::tests::every_storage_error_maps_to_its_registry_row` in engine;
`test_executor_errors_carry_the_whole_registry_row` (`tests/error_contract.rs`),
`from_status_re_derives_the_registry_row_and_keeps_the_site_fields` (`tests/error_and_guards.rs`)
and `error::tests::engine_error_status_re_derives_the_row_and_keeps_the_site_fields` in
executor. A new peer path into the executor that does not go through `from_status` /
`engine_error_status` / `From<InferenceError>` is the regression.

### ARCH-011: Commit admission is mode-independent

Whether a mutation is a legal write is decided once, for every `CommitDurabilityMode`. A
write cache mode accepts is a write durable mode accepts, and vice versa. Cache mode has no
WAL, manifest, snapshot or durable table (hard rule 14), so every limit those artifacts
impose is invisible there unless admission enforces it — and cache is the mode the
quickstart, the compiled rustdoc examples and the browser playground all run, so a
divergence surfaces at the moment a developer goes to production, on code they had already
proven. The regression this guards against is #3391: a 16 MiB row committed in cache and was
refused in durable, and the refusal advised a retry that could never succeed (#3383).

A downstream-encoder limit therefore belongs at admission, expressed as an *exact* length
from the encoder's own module — never a constant restated in the checking layer (which rots
silently) and never a conservative upper bound (which refuses writes that would have
succeeded).

**Audit**: Find `validate_batch_shape` (`commit/batch.rs`) and confirm both runtimes reach it
— `CommitCacheRuntime::execute` and `CommitDurableRuntime::execute_with_role` must each call
`batch.validate(...)` as their first act, before any allocation, guard or WAL work. Verify
each size or shape limit it enforces is read from the module that owns the artifact
(`MAX_WAL_COMMIT_PAYLOAD_ROW_BYTES`, `storage_row_encoded_len`) rather than re-declared, and
that each computed length is pinned against its encoder by a test
(`physical_key_encoded_len_matches_the_encoder`, `internal_key_encoded_len_matches_the_encoder`,
`storage_row_encoded_len_matches_the_encoder`). A limit enforced in only one durability mode
— or enforced only by the artifact's own encoder, which cache never reaches — is the
violation.

Two caps are enforced today and neither subsumes the other: the WAL's on a whole encoded row
(`MAX_WAL_COMMIT_PAYLOAD_ROW_BYTES`) and the table's on an encoded internal key
(`MAX_TABLE_KEY_BYTES`). The second is the sharper lesson: the WAL accepted an oversized key,
so the write was acknowledged and the branch's next rotation could not build its table, after
which the branch refused every write until reopen (#3396). A downstream limit that admission
does not enforce is not merely a mode divergence — it can be an acknowledged write that later
takes the branch down. A new durable artifact with a size or shape limit of its own must
extend `validate_mutation_encodable_size`.

### ARCH-012: Capability accessors gate open → healthy → branch before construction

No capability service is constructible on a closed database, an unhealthy database, or
(where the service is branch-scoped) a missing branch — and the checks run in that order.
Every accessor on `Database` that returns a capability service (`kv`, `json`, `vector`,
`event`, `graph`, `spaces`, `branches`) calls `require_open()`, then
`control.require_healthy()`, then `require_branch(&branch)` for the branch-scoped five,
before `*Service::new(...)` runs (`api/database.rs`). This is the API-layer face of
DUR-007: lossy recovery health fail-closes mutating admission inside the runtime, but the
accessor gate is what makes an unhealthy or closed database refuse *before any service
exists*, so no capability method can run against it at all. `AdminService` is the
deliberate exception — it gates on `require_open()` only, because health must be
inspectable on a degraded database. #3191 moved the branch-name conversion between the
health gate and the branch check and preserved this order on purpose; an accessor that
skips `require_healthy`, or constructs the service and gates afterwards, is the regression.

**Audit**: In `api/database.rs`, for every `pub fn` returning a `*Service<'_>`, confirm
the body reaches `Service::new(` only after `require_open()` and
`control.require_healthy()` in that order, and after `require_branch` where the service
takes a branch; `grep -n "Service::new(" api/database.rs` and read each site upward. The
only accessor without `require_healthy` must be `admin`. Tests:
`closed_database_rejects_new_operations` (`tests/persistence_adapter.rs`),
`closed_runtime_rejected` (`tests/capability_conformance.rs`),
`fail_closed_control_plane_degrades_health_and_rejects_work`
(`tests/control_plane_lifecycle.rs`), and DUR-007's guards.

### ARCH-013: Graph analytics are a pure function of the visible snapshot

Every graph analytic and traversal (wcc, lcc, sssp, pagerank, cdlp, bfs, subgraph) runs on
one immutable `GraphAdjacencyIndex` built from the visible KV rows at the read selector, and
its result depends only on that snapshot's content — never on row insertion order, the
walk's own history, or wall-clock. The index makes this structural: `finish_nodes` sorts
node ids so index order is id order, `finish` name-sorts the interned edge types and sorts
every adjacency list by `(edge type, neighbor)`, so two builds over the same visible rows
are byte-identical (`adjacency.rs`). The algorithms inherit it: the Dijkstra frontier pops
by `(distance, node index)`, edges relax in list order, and a predecessor is recorded only
on a *strict* distance drop, so ties resolve to the first-discovered walk and
`predecessors` / `path_to` are as deterministic as `distances` (#3456); bfs visits in list
order; wcc labels are canonical (smallest index in the component). Because the snapshot is
the whole input, an `as_of` run equals a latest run over the same rows — the property the
`historical == latest` integration tests pin. Derived rows never enter the snapshot as
authority (ARCH-003). A `HashMap`-ordered iteration, an unsorted adjacency list, a
`>=` in the relaxation, or a time-seeded tie-break is the violation.

**Audit**: Verify the sorts in `GraphAdjacencyIndexBuilder::finish_nodes` and `finish`
(`data/graph/adjacency.rs`). Where an analytic uses a `HashMap`/`HashSet` (the CDLP label
tally in `data/graph/iterative.rs`, the WCC root set in `analytics.rs`), verify every
reduction over it is order-independent — CDLP breaks a frequency tie with `min` over the
tied labels, WCC only takes `len` — and no output order or choice comes from map iteration
order. Verify the sssp relaxation compares with `<` and records the predecessor inside that
branch (`data/graph/analytics.rs::sssp_with`). Tests:
`index_is_deterministic_and_id_ordered` (`adjacency.rs`),
`sssp_tie_break_keeps_the_first_discovered_path` (`analytics.rs`),
`subgraph_keeps_self_loops_and_is_deterministic` (`traversal.rs`), and the `historical ==
latest` comparisons in `tests/engine_graph_analytics.rs`.

The snapshot is ONE storage read: `adjacency_index_with_selector` takes its existence check,
its node scan and its edge scan from one read view (`in_one_view`, over
`StoragePersistence::read_view`), so all three answer from the frontier loaded with it and a
commit between them is visible to all or to none (#3758, ACID-008). Two independently loaded
`Latest` scans let an edge reach the builder without its endpoint, failing a healthy database
with `data_loss.engine.graph_index`; a build that reads outside the view is the regression.
Tests: `test_graph_adjacency_reads_one_version_across_concurrent_commits_*`
(`data/graph/adjacency_snapshot_tests.rs`), the harness's `read graph.adjacency` pairs, and
`read_snapshot_answers_from_the_view_loaded_when_it_was_taken` (storage `api/tests/read.rs`).

### ARCH-014: A graph's metadata row is rewritten by every commit that changes its nodes or edges

A graph's metadata row (`data/graph/record.rs::GraphMetadataRecord`) carries the graph's
live node and edge counts and its create commit, and every commit that changes a node or
forward edge — `upsert_node`, `delete_node` (with its incident edges), `upsert_edge`,
`delete_edge`, each `bulk_insert` chunk, `batch_write`, and a binding cascade or detach —
puts the rewritten row into the same atomic batch (`GraphService::metadata_mutation`, #3474).
That makes `graph_info` one point read instead of an O(N + E) decode, and makes the row's
own commit the graph's `updated_version`: a per-graph revision token that moves exactly when
a node or edge changes and never when only the ontology does. Because the row is an
ordinary versioned KV row, an `as_of` read, a fork child and recovery all see the counts as
of that version with no extra machinery (MVCC-001, COW, ACID-005). The rewrite is engine
bookkeeping like a reverse-edge row: `commit_batch_maintaining` leaves it out of the
user-facing put count, so a node upsert still reports one row written. The scan remains the
oracle: a row written before counts were kept decodes with `counts: None`, is answered by
scan, and is backfilled by the graph's next write — no migration. A count that would go
below zero is `data_loss.engine.graph_metadata`, never a clamp. Source rows stay
authoritative (ARCH-003); the counts are a maintained aggregate of them. Graph is
compare-only in promotion today; the day promote carries graph rows it must merge this row,
not copy it.

**Audit**: In `data/graph/service.rs`, every call to `commit_batch_maintaining` is paired
with a `metadata_mutation` (or `metadata_mutation_marking`, its import-watermark variant
that delegates to the same read-modify-write, ARCH-016) whose deltas match the rows the
batch adds or removes (a replace
is 0; a node delete carries `-incident edges`; bulk and batch use created/deleted flags with
per-chunk seen-sets for duplicates). The callers still on plain `commit_batch` must be only
`create_graph`, `delete_graph`, the ontology writers and the testkit legacy seam — any new
node/edge writer on `commit_batch` is the regression. Tests: `tests/engine_graph_info.rs`
(every write kind against a full listing, `as_of` replay, recreate, cascade/detach across
graphs, fork, and the create/update commit timestamps against each write's outcome), the in-crate
`service::tests::legacy_graph_rows_fall_back_to_the_scan_and_backfill_on_the_next_write`
(a pre-#3474-shaped graph answered by scan, then backfilled — in-crate so the
default-feature mutation lane judges the fallback),
`graph_commit_counts_exclude_derived_rows_in_cache_and_durable_modes` (`tests/engine_graph.rs`),
and the record round-trip / underflow tests in `data/graph/record.rs`.

### ARCH-015: A graph deletion is visibly atomic at its first commit and physically resumable

A graph is deleted through the public API whatever its size (#3477). A graph whose rows fit
the sweep chunk (`GraphService::DELETE_CHUNK_ROWS`, half the storage commit budget) goes in
the single commit it always did. A larger one goes in three or more: the first rewrites the
metadata row with the `deleting` mark, and from that commit the graph is absent to every
reader and writer — `graph_metadata_row` (the choke point behind `require_graph`,
`graph_info`, every service method), `list_graphs`, `bindings_for_entity` and the binding
delete policy all treat a marked row as no graph; the sweep then tombstones the rows in
commits of at most the chunk, index rows first; the marked row is tombstoned last, in a
commit of its own. So a crash at any point leaves a marked row and some rows, never an
orphaned graph: the next `delete_graph` of the name reports it deleted and finishes the
sweep, and `create_graph` of the name finishes the sweep before creating, so no row of the
old graph surfaces under the new one. `as_of` reads before the mark see the graph as it
was (MVCC-001); a fork mid-sweep inherits the marked row and resumes independently. The
two surfaces that read rows by physical presence — `space usage` and `branch compare` —
leave a marked graph and its unswept rows out (#3575): usage subtracts them through
`data::graph::marked_graphs` at the version it reads, and compare skips them through the
adapters' `graph_of` hook at the comparison's selector, so a graph mid-sweep counts and
diffs exactly as a deleted one. The regression is a
data-plane read path that resolves the metadata row without going through
`graph_metadata_row` (and so sees a marked graph), a writer that re-creates the name
without sweeping, or a new surface that counts or compares graph rows by physical presence
without consulting `marked_graphs`.

**Audit**: In `data/graph/service.rs`, `graph_metadata_row` filters `deleting` rows and is
the only metadata read used by readers and writers (`require_graph`, `graph_info`,
`metadata_mutation`, the binding paths, the test seam); `stored_graph_metadata_row` (which
does not filter) is called only by `graph_metadata_row` itself, `create_graph` and
`delete_graph`. Verify
`list_graphs_with_selector` and `bindings_for_entity_with_selector` filter marked graphs,
`apply_binding_delete_policy` skips candidates in a marked graph, and
`sweep_deleted_graph_rows` commits the metadata tombstone after the last chunk. Tests:
`tests/engine_graph_delete.rs` (the issue's 3,000-node ring in both modes; the exact
single-commit / three-commit boundary), in-crate
`service::tests::a_marked_graph_is_absent_and_its_deletion_resumes` (absence to every read
and write, `as_of` before the mark, cross-graph bindings, resume by delete and by create),
and `metadata_deleting_mark_round_trips_and_is_omitted_when_clear` (`record.rs`);
`api::space::tests::usage_hides_a_graph_and_a_space_mid_deletion` and
`branch::compare::tests::a_graph_or_space_mid_deletion_compares_as_absent` for the two
presence-reading surfaces (#3575).

### ARCH-017: A space deletion is unregistered at its first commit and physically resumable

A product space is deleted through the public API whatever its size (#3574), the sibling
of ARCH-015 for graphs. A space with fewer rows than the shared sweep chunk
(`control::space::DELETE_CHUNK_ROWS`, half the storage commit budget) goes in the single
commit it always did: the index rewritten without it, its catalog row tombstoned, and its
rows. A larger one goes in three or more: the first rewrites the index without the space
and rewrites its catalog row with the `deleting` mark (`records::SpaceCatalogRecord`, one
trailing byte an older row simply lacks), and from that commit the space is unregistered —
`list`, `exists`, promotion's space reconciliation and every writer's registration path
see no space; the sweep then tombstones the rows in commits of at most the chunk, the rows
other capabilities' readers gate on first (graph metadata, vector collections); the marked
row is tombstoned last, in a commit of its own. So a crash at any point leaves a marked row
and some rows, never a half-registered space: the next `delete` of the name reports it
deleted and finishes the sweep without needing `force`; `create` and the first capability
write that would register the name finish the sweep before registering, and a promotion
that re-registers it finishes the sweep in `BranchService::promote` only after its refusal
decision and before its own atomic commit — so a refused promotion and a preview write
nothing (rule 20), and the plan merely names the pending sweeps
(`PromotionPlan::pending_space_sweeps`). All four go through
`control::space::finish_pending_deletion`, the one path, so no row of the old space
surfaces under the new one. `as_of` reads before the mark see the
space as it was (MVCC-001); a fork mid-sweep inherits the marked row and each branch
resumes independently (COW-003). `space usage` reports a marked space as zeros and
`branch compare` treats every row of a marked space as absent on that branch, both at the
version they read (`control::space::pending_deletion_at`, #3575), so a space mid-sweep
counts and diffs exactly as a deleted one. Compare also enumerates each branch's spaces at
the version it reads (`control::space::registered_spaces_at`, #3589): the index as it was
then, each listed catalog row validated at that same version. So a space deleted or
unregistered since, on every branch compared, still diffs at an instant it existed, and
corruption at that version is refused as it is at the latest state. One window is
documented rather than closed: capability reads have no registration choke point the way
graph reads have `graph_metadata_row`, so a data read of a mid-sweep space can still
return a row the sweep has not yet reached, until the chunk that removes it (#3585). The
regression is a new surface that counts or compares a space's rows by physical presence
without consulting `pending_deletion_at`, an as-of surface that lists spaces from the live
index (`registered_spaces`) while it reads rows at a past selector, a registering path
that skips `finish_pending_deletion`, a sweep that tombstones the catalog row before the
last chunk,
or a catalog row listed in the index while marked (`validate_space_catalog_row` treats that
as corruption).

**Audit**: In `control/space.rs`, `registration_mutations` calls `finish_pending_deletion`
for the space it would add before building the index rewrite, while
`registration_and_deletion_mutations` (promotion planning) stays read-only and
`plan_promotion` records `pending_deletions_among` the source spaces for `promote` to sweep
after the refusal guard and before `commit_promotion_with_lineage`; `sweep_space_rows`
commits the catalog tombstone only after the last chunk; `validate_space_catalog_row` refuses a marked row
that the index lists. In `api/space.rs`, `delete` takes the single-commit path only below
`DELETE_CHUNK_ROWS`, otherwise commits `unregister_mutations(.., marked = true)` before
`sweep_space_rows`, and resumes a marked unregistered name through
`finish_pending_deletion`. In `branch/compare.rs`, `compare_records` enumerates each
branch's spaces with `registered_spaces_at` at the compared selector, never the live index
for a past instant; `registered_spaces` is `registered_spaces_at` at the latest state.
Tests: `tests/engine_space_delete.rs` (the issue's shape in
both modes; the exact one-commit / three-commit boundary; a read pinned before the mark),
`tests/engine_event_space_refusals.rs::deleting_an_oversized_space_succeeds_in_chunks`
(the former refusal), in-crate
`api::space::tests::a_marked_space_is_unregistered_and_its_deletion_resumes` (resume by
delete, by create, by a registering write, after a durable reopen, and independently on
each side of a fork; a promotion sweeps only when it commits — a refused one and a preview
leave the sweep owed),
`records::tests::space_record_deleting_mark_round_trips_and_is_omitted_when_clear`, the
as-of compare in `tests/branch_compare.rs`
(`test_compare_at_a_timestamp_reads_a_space_deleted_since_on_every_branch`, its
after-reopen and mid-sweep twins), and in-crate
`control::space::tests::registered_spaces_at_*` (a space deleted since is listed; a catalog
row corrupt at that version, a version with no index, or a missing storage branch is
refused as corruption; an instant outside history raises `history_unavailable`).

### ARCH-016: A multi-commit bulk import leaves a durable watermark until its last commit

`bulk_insert` commits one chunk at a time, so an interruption keeps the chunks that landed
(#3464). What the engine owes the caller is not a rollback — the storage commit budget is
why the chunks exist — but a way to tell a finished import from one cut short, and a way to
finish it. An import that spans more than one commit therefore sets the `importing`
watermark on the graph's metadata row with its first chunk commit and clears it with its
last (`GraphService::metadata_mutation_marking`, riding the per-chunk metadata rewrite of
ARCH-014, so it costs no extra commit); a one-commit import never carries it. `graph_info`
reports it as `import_pending`, at every `as_of`. The graph stays readable and writable
throughout — an ordinary write during a pending import keeps the mark, because
`metadata_mutation` passes the stored value through — and every bulk row is an upsert with
counts taken by point read, so re-running the same payload completes the import without
doubling anything and clears the mark. The mark is coarse — "a multi-commit import is in
progress", not "this payload is incomplete" — so whichever bulk import's last chunk lands
next clears it; finishing an interrupted import means re-running its own payload. A crash
between chunks thus leaves exactly the documented state and a documented way out. A fork
mid-import inherits the mark as it stood at the fork, and each branch clears it only by its
own re-run (COW-003). The regression is a bulk chunk committed without the mark decision, a
non-bulk writer that clears the mark, or a `graph_info` that reads it from anywhere but the
row at the requested version.

**Audit**: In `data/graph/service.rs`, both chunk loops of `bulk_insert_limited` call
`metadata_mutation_marking` with `Some(chunk_index + 1 < total_chunks)` — the only callers
that pass `Some` — and every other count-updating writer calls `metadata_mutation` (which
passes `None`, so the stored mark is preserved). The two lifecycle writers rewrite the row
outside that path and so decide the mark directly: `create_graph` writes a fresh row
(`GraphMetadataRecord::new`, mark clear) and `delete_graph` a `marked_deleting` one. So a
fresh graph is never pending, and a delete does not clear a mark it has made moot.
`graph_info_from_row` takes `import_pending` from the decoded row at the requested version.
Tests:
`bulk_resume_tests::an_interrupted_import_stays_pending_until_the_same_payload_is_rerun`
(in-crate, via `bulk_insert_interrupted_for_test`: pending after a cut, kept across an
ordinary write, cleared and un-doubled by the re-run, true at the cut's version),
`tests/engine_graph_bulk_resume.rs` (a one-commit import never pending; a many-commit
import pending at every inner version and not before or after), and
`metadata_import_watermark_round_trips_and_is_omitted_when_clear` (`record.rs`).

### ARCH-018: A graph edge's forward and reverse rows are one pair, written and deleted in one commit

Every graph edge is two rows carrying the same encoded record: the authored forward row
(`RowClass::GraphEdge`, keyed `graph ‖ src ‖ type ‖ dst`) and the derived reverse row
(`RowClass::GraphReverseEdge`, keyed `graph ‖ dst ‖ type ‖ src`). Every writer that puts or
tombstones one puts or tombstones the other in the same `MutationMap` / mutation list, so
the pair shares one commit version (ARCH-002) and the reverse rows are an exact mirror of
the forward rows at every version a reader can select — latest, `as_of`, a fork child,
recovery. The one place the two halves of a pair may land in different commits is a
chunked deletion sweep (ARCH-015's graph sweep, which tombstones reverse rows before
forward rows, and ARCH-017's space sweep): there the graph or space is already absent to
every reader and writer from the marking commit, so no read observes the split.

The roles are asymmetric. The forward row decides **existence**: `get_edge`, `list_edges`,
the `created` / `deleted` decision of `upsert_edge`, `delete_edge` and every `batch_write`
edge op (`edge_record`, `overlay_edge`), `graph_info`'s scan fallback, the analytics
adjacency snapshot (ARCH-013) and branch compare (the graph adapters in
`data/graph/adapter.rs` cover metadata, node, edge and ontology rows only; reverse rows have
no adapter and are excluded as derived) all read forward rows and never reverse ones. The reverse row is trusted, without consulting its forward twin, as the **incoming
adjacency** on exactly two paths: `neighbor_leg`'s incoming leg (#3489) and
`stored_incident_edges` (#3472), which feeds the node-delete cascade of `delete_node`,
`batch_write`'s `DeleteNode` and the binding `Cascade` policy, and therefore the edge-count
delta ARCH-014 writes into the metadata row. A reverse row is validated only against
itself on read — `edge_record_from_reverse_row` decodes its key and
`decode_graph_edge_record` refuses a record whose identity does not match that key
(`data_loss.engine.graph_edge_record`). Reverse rows are engine bookkeeping:
`commit_batch_maintaining` counts only authored rows, so one edge upsert reports one put.

The cascade deliberately keeps trusting the mirror, as `neighbors` does, rather than
point-reading the forward twin of every incoming edge: that cross-check would add one read
per incoming edge to every node delete (against SCALE-013) to defend against a state no
engine path produces. A diverged pair is corruption, and its consequences are documented
rather than defended: an orphan reverse row surfaces as a phantom incoming neighbor and is
counted by the cascade (an over-decrement ARCH-014 catches as `data_loss.engine.graph_metadata`
only when it would go below zero); an orphan forward row is listed by `get_edge` /
`list_edges` but is invisible to its destination's cascade, so deleting the destination
leaves it dangling. The regression is an edge writer that emits one half of the pair, a
pair split across commits outside a marked-absent sweep, or an existence decision taken
from a reverse row.

**Audit**: In `data/graph/service.rs`, every `RowClass::GraphEdge` put or tombstone has its
`RowClass::GraphReverseEdge` twin in the same batch: `upsert_edge` and the edge loop of
`bulk_insert_limited` build the pair inline; `batch_write`'s `UpsertEdge` goes through
`put_edge_mutations`; `delete_edge`, `delete_node`, `batch_write`'s `DeleteEdge` /
`DeleteNode` and `apply_binding_delete_policy`'s `Cascade` go through
`delete_edge_mutations`; `graph_row_tombstones` (graph sweep) and
`control/space.rs`'s space-sweep class list include both classes. Grep
`edge_address(` / `reverse_edge_address(` — a call to one without the other in the same
mutation set is the violation. Verify `get_edge_with_selector`, `list_edges_with_selector`,
`edge_record`, `overlay_edge`, `scan_graph_state` and `adjacency_index_with_selector` read
`GraphEdge` rows only, and that `GraphReverseEdge` is read only by `neighbor_leg`,
`stored_incident_edges` and the sweep. Tests — each write site's twin, observed by a later
stored read of the incoming adjacency: `upsert_edge` by
`graph_lifecycle_node_edge_and_binding_contract_runs_in_cache_and_durable_modes`
(`tests/engine_graph.rs`); the `delete_node` cascade by
`graph_dense_edges_self_loop_and_neighbor_pages_run_in_cache_and_durable_modes`;
`bulk_insert` by `both_direction_walk_crosses_legs_and_holds_at_version`
(`tests/engine_graph_cursor_contract.rs`); `put_edge_mutations` by
`batch_delete_then_recreate_reports_the_edge_as_created_again` and
`delete_edge_mutations` by `batch_delete_node_ignores_tombstoned_incident_edges` (a
surviving reverse row would be recounted by the later cascade), both in
`tests/engine_graph_batch_overlay.rs`, which also pins the cascade's identity dedup
(`batch_delete_node_cascades_every_stored_incident_edge_once`,
`binding_cascade_removes_an_edge_between_two_cascaded_nodes_once`,
`single_delete_node_cascades_every_stored_incident_edge_once`); the sweep by
`a_graph_larger_than_one_commit_can_still_be_deleted_in_cache_and_durable_modes`
(`tests/engine_graph_delete.rs`); the derived rows' exclusion from commit counts by
`graph_commit_counts_exclude_derived_rows_in_cache_and_durable_modes`. KNOWN GAP (#3705):
no test asserts the pairing structurally (forward-identity set == reverse-identity set
after a mixed workload), and no test plants a lone forward or reverse row to pin the
divergence behavior above — the coverage is per write site and behavioral only.

### ARCH-019: A branch name's next generation is past every generation the engine or storage holds for it

The engine and storage each keep a branch catalog with generations, and storage's is the
stricter: the storage branch id comes from the name alone (`storage_branch_id_for_name`), and
storage re-creates a deleted branch only at a generation strictly above its tombstone's
(`require_destination_available`, `recreate_deleted_branch`). Storage can hold a generation
the engine never recorded: a failed fork deletes a child it could not undo (DUR-008, #3951),
reopen recovery rolls back an unpublished create or fork (#3954), and a fork whose undo could
not finish leaves a live child the engine does not know (#3946). So the engine derives a
name's next generation from both catalogs: one past its own record or one past storage's,
whichever is higher (`next_generation_for_name`). Derived from the engine's catalog alone, it
poisoned the name for good: every later create or fork asked for a spent generation, and
storage refused it (`conflict.engine.branch_generation`).

Reopen recovery follows the same rule from the other side. An interrupted create or fork left
its pending marker at the generation it asked for, which is past storage's. The name is
unpublished, so recovery rolls back the live storage branch the name holds at the generation
storage holds it (`live_branch_generation`), whether the pending operation created it or an
older failed fork left it (#3946). Deleting at the marker's generation refused a branch at an
older one, and every open failed. A live storage branch the engine does not know still refuses
the name (`already_exists`) until a reopen finds a pending marker for it (#3946).

**Audit**: every engine create or fork takes its generation from `next_generation_for_name`
(`branch/service.rs`: `create`, `fork_current` and the fork-at-version path); grep
`create_branch(` and `fork_branch_` in engine `src` outside tests for another source.
`next_generation_for_name` reads storage through `StoragePersistence::branch_generation`,
which, like `branch_exists`, reads past the test fault seam so fault schedules count only
operations. `recover_one_pending_branch_operation`'s unpublished leg deletes at
`live_branch_generation`. Tests: `next_generation_is_one_past_the_engines_record_or_storages`,
`interrupted_create_over_an_older_unrecorded_storage_branch_rolls_it_back` and
`interrupted_create_rolls_back_an_orphaned_storage_branch` (engine `control/bootstrap.rs`,
cache mode), `interrupted_create_rolled_back_at_reopen_leaves_the_name_reusable` and
`interrupted_fork_rolled_back_at_reopen_leaves_the_name_reusable`
(`tests/control_plane_lifecycle.rs`, durable). Origin: U12 (`roll_back_forked_branch`); #3951;
#3954; #3946.

### ARCH-020: An event log's type index names every live event, and no live event lies at or above its head's next sequence

An event log is three row classes: the events (`RowClass::Event`, keyed by big-endian
sequence), the type index (`RowClass::EventIndex`, keyed `type ‖ sequence`, one row per
event) and the log's head (`RowClass::EventMetadata`, carrying `next_sequence` and the chain's
head hash). Every commit that puts an event puts its index row and the rewritten head in the
same batch, the head's `next_sequence` past every event it counts: `batch_append` and
`replay_append` (`data/event/service.rs`; clone-artifact import appends through
`replay_append`). Nothing else writes these classes — events are not promotable
(`EventBranchAdapter::supports_promotion` is `false`), and a fork inherits all three
together. The space sweep is the only deleter, and it tombstones a log's events before its
head and its index rows, in commits of `DELETE_CHUNK_ROWS` (ARCH-017).

So at every version a reader can select, two things hold, and event pages rely on both
(#3736). **Every live event has a live index row of its own type**: a typed page
(`list_page`, `get_by_type(_at)`, a typed `range`) takes its membership from the index and
reads each event it names, as `list_types` takes the log's types from it (#3595). **Every
live event lies below the head's `next_sequence`**: `list_page` and `range` stop there, read
in one view with the page (#3782), so the old log's tombstones above a restarted log's end
are never read. The converse of the first does not hold mid-sweep: a delete part-way
through its sweep, as a crash between chunks or an `as_of` between two of them sees it,
leaves index rows naming events already tombstoned. A typed read treats such an event as
absent, as it is, and reads on (`indexed_event_from_row`), so it returns what an untyped
read of that type returns. An index row naming a live event of another type is corruption
(`data_loss.engine.event_index_key`).

The regression is an event put without its index row or its head in the same batch; a
delete of any of the three classes outside the sweep; a sweep that tombstones index rows
before events (a typed read would then miss events an untyped read still returns); or
promotion carrying events without their index rows and head.

**Audit**: In `data/event/service.rs`, each `event_address` put in `batch_append` and
`replay_append` shares its mutation list with a `type_index_address` put for the same
sequence and one `metadata_address` put. Grep `RowClass::Event`, `RowClass::EventIndex` and
`RowClass::EventMetadata` in engine `src` outside tests: the only deleter is
`data_delete_prefixes` (`control/space.rs`), which lists `Event` before `EventMetadata` and
`EventIndex`. Verify `EventBranchAdapter::supports_promotion` is `false`, and that
`list_page` reads the head in the same view as its scans. Tests:
`every_event_page_shape_matches_the_log_read_event_by_event` (`tests/engine_event.rs`, cache
and durable, across a forced delete that restarts the log);
`a_typed_read_of_a_space_delete_part_way_through_pages_past_the_swept_events`,
`a_typed_page_reads_past_tombstones_without_reading_past_its_lookahead` and
`an_event_page_scans_exactly_its_rows_and_the_lookahead` (`data/event/page_work_tests.rs`);
`an_indexed_event_is_read_from_its_own_row` (`data/event/service.rs`). Origin: #3595; #3736.

---

## SCALE — Scale-Span Invariants (Pi Zero to Billion-Key Server)

### SCALE-001: One memory budget scales the engine; the default derives from the host

All memory sizing derives from ONE knob: `StorageMemoryBudget` (minimum 1 MiB) splits a
declared total into the seven runtime pools (`StorageRuntimeBudget`), and level sizing is
data-derived (`nonzero_level_targets_from_level_bytes` — no server-scale byte constants).
The budget is a CEILING, never a reservation: the block cache and memtables grow with use,
so an empty database occupies structs, not its budget. When no budget is set, the product
open path (`StorageBudgetPolicy::DerivedFromHost`) derives the default at open time from
the host: 25% of usable memory — the smaller of `MemAvailable` and the cgroup limit, so a
container limit wins over host RAM — clamped to `[1 MiB, 8 GiB]` (#2905: a 384 GiB host
must not derive 96 GiB; a 350 MiB device derives ~87 MiB and opens). A host that reports no
facts (macOS/Windows/wasm today) falls back to the fixed 512 MiB default; the open summary
records the provenance (`StorageBudgetSource`). `StorageBudgetPolicy::Default` stays the
fixed budget so test lanes remain deterministic; `STRATA_HOST_MEMORY_BYTES` overrides the
probe for CI/DST/perf lanes.

**Audit**: `derive_default_budget_bytes` + the probe (`host_memory.rs`) and
`resolve_budget_policy` (`api/runtime/open_close.rs`) — verify the 25%/min/clamp truth
table, the cgroup-wins-over-host case, the no-facts fallback, and that engine's
`apply_memory_budget` selects `DerivedFromHost` only when no explicit budget is given. Verify
no allocation reserves against the ceiling (`TableBlockCache::new` starts empty;
`StorageBudgetLedger` usage is 0 at open).

### SCALE-002: The budget splits into validated pools; durable totals gauge, cache totals cap

The declared total splits into seven pools whose sum MUST validate ≤ total. Enforcement
differs BY MODE, by design: cache mode fail-closes on the total
(`resource_exhausted.storage_api.memory_budget`); durable mode treats the projected total as
a soft observability gauge — `require_projected_mutating_commit_budget` admits over budget
and warns (BS4.5a: durable progress is never wedged by a gauge). Individual pools still
bound their consumers (reader metadata under `table_reader_bytes`, memtables under the
mutable pools).

The cache total is every live branch's memtables plus every distinct table the live
branches hold, owned or inherited through a fork's layers, counted once (#3912,
`distinct_table_resident_bytes`): a table only a fork child keeps alive, after its source
compacted it away or was deleted, still counts, and a fork that shares its source's tables
costs nothing. Tables are one table when they share the allocation holding their resident
bytes (`ImmutableTableReader::resident_allocation`); names and content are not identity, since
a table rebuilt from equal bytes is resident twice and cache flush names carry no generation.
The O(tables) fold is kept (`DistinctTableBytes`) until a live branch's
`(id, generation, table_set_epoch)` changes. The epoch is bumped at the two hooks every change
to a branch's table set goes through (`refresh_observed_row_facts`, the flush-install shape
delta); flipping a layer Active to Materializing keeps the same tables and bumps nothing. A
commit's refresh stays O(branches) in release builds; a debug build checks the kept total
against a fresh fold on every refresh. The stamps rely on cache mode's catalog: an id and
generation name one state for its life (re-creation and fork take a higher generation) and the
epoch only rises within it. Durable manifest recovery resets the epoch and fork undo can reuse
a generation, so the stamps are not for the durable total, which still counts owned tables only
(a gauge). The cache total does not count tables held only by a retired read view or an
in-flight background build's snapshot.

**Audit**: Verify the pool-sum validation (`lifecycle/budget.rs`), the cache hard-cap test
(`cache_memory_budget_cap_still_fails_closed`, `api/tests/cache.rs`), the durable soft-gauge
arm (`lifecycle/durable/bootstrap.rs`), and the differential soak
(`config_differential_soak_across_seeds`). For the cache total's table term: any new code
that changes a branch's owned levels or inherited layers must reach one of the two epoch
hooks (the debug oracle in `DistinctTableBytes::refresh` fails a debug-build test that
refreshes after the missed change; release builds keep a stale total); check
`cache_memory_budget_counts_tables_only_fork_children_keep` and
`cache_memory_budget_counts_a_table_a_source_and_its_fork_children_share_once`
(`api/tests/cache.rs`), `cache_runtime_total_counts_a_table_only_a_fork_child_keeps`,
`cache_runtime_total_counts_each_table_fork_children_share_once` and
`cache_runtime_total_refolds_the_tables_only_after_a_table_set_changes`
(`lifecycle/tests/budget_runtime.rs`), `distinct_table_bytes_refolds_only_when_a_stamp_changes`
(`lifecycle/budget.rs`), and `distinct_table_resident_bytes_counts_each_allocation_once`
(`lifecycle/tests/budget_runtime.rs`).

### SCALE-003: On-disk format is word-size portable

A database created on a 64-bit server MUST be openable on a 32-bit ARM device, and vice versa.
All on-disk formats (segment files, WAL records, manifests, snapshots) MUST use fixed-width integer
types (`u32`, `u64`), not `usize`. Endianness MUST be explicitly little-endian (`to_le_bytes`),
never native (`to_ne_bytes`).

**Audit**: Find every serialization/deserialization path in segment, WAL, manifest, and snapshot code.
Grep for `usize` in any `to_bytes` / `from_bytes` / serialization function. Grep for `to_ne_bytes`.
Verify all on-disk integers are explicit-width and explicit-endian.

### SCALE-004: AtomicU64 operations are bounded per user operation

On 32-bit ARM (Pi Zero 1 / ARMv6), `AtomicU64` is emulated via a global lock — every `fetch_add`,
`load`, and `store` on any `AtomicU64` contends on the same mutex. The number of `AtomicU64`
operations per read and per write MUST be bounded and small (ideally ≤ 5 per operation).

**Audit**: Trace one point read (`select_ordered_visible_point_candidate`) and one commit
(`commit/cache.rs` execute) through the engine. Count `AtomicU64` touches — the hot ones are
the visible frontier (`api/runtime/background.rs`), the timestamp floor
(`api/runtime/mod.rs`), and the budget gauge (`lifecycle/budget.rs`). No guard currently
bounds the count — flag any new per-row (rather than per-operation) atomic.

### SCALE-005: Write amplification is bounded and documented

LSM write amplification directly impacts SD card write endurance. The theoretical write amplification
for the default configuration MUST be documented. On flash storage, total write amplification
(user writes × LSM amplification × filesystem/FTL amplification) determines device lifetime.

The derivation lives in `docs/architecture/storage/write-amplification-and-flash-endurance.md`
(#2906):

```text
WA = W_wal + W_ckpt + c × (1 + W_L0 + Σ W_mid + W_term) + W_q
```

- `W_wal ≈ 1`: the WAL is written once and is not compressed.
- `W_ckpt ≤ 0.25`: at most a 64 MiB delta per 256 MiB of retained WAL, plus one per clean close.
- `c` is the Zstd table ratio.
- Fork materialization is outside the formula: it writes a fork child's inherited rows once
  more, into tables the child owns, at `c` since #3927 (LSM-009).
- `W_L0 ≤ 1 + |L1| / (P − |L1|)`.
- Each of the five middle crossings costs 0 (a metadata-only move) to `1 + 3T/S`.
- `W_term ≈ 1 + D / P`, where `D` is the terminal-level bytes and `P ≈ min(256 MiB, 4R + |L1|)` is
  the L0 pass size.
- `W_q`: the quarantine stage of reclaim. On local-fs it is a hard link and costs 0 (#3721/#3723).
  Backends without a durable link copy every retired compaction input, which roughly doubles the
  compaction share.

The terminal term is **linear** in the dataset rather than the textbook `≈ 10`. At the maintenance
fixed point, the non-final table-count trigger holds L1-L6 to ≤ 3 tables each, so almost all data
sits in L7 and each `P`-sized batch rewrites its share of it.

**Measured (#3710):** fixed point, uniform keys, incompressible 1 KiB values, local-fs, after
#3723. The shape is confirmed, but the linear term overpredicts:
- 512 MiB budget, marginal WA: 5.9 at 1 GiB, 8.5 at 2-2.5 GiB, 11.9 at 3.5 GiB. The L7 term grows
  at ≈ 2.1/GiB against the derived 4/GiB.
- 64 MiB budget, marginal WA: 14.2-14.7 at 0.75-1 GiB. The L7 term plateaus near 10.
- Before #3723 the quarantine copy made these 21.6 (3.5 GiB, 512 MiB) and 26-27 (64 MiB).
- The 5 and 10 GiB points are unmeasured. The derived 10 GiB figures (WA ≈ 44-65 at 512 MiB,
  ≈ 260-280 at 64 MiB) are an upper envelope.
- Time-ordered keys: WA ≈ 1.25 + 2c (derived).

#3710 stays open for the count-versus-byte policy redesign. Byte targets alone measured 1.5-2.2x
worse.

The operator levers are key locality, `memory_budget` (sets `R`, `T`, `P`) and `version_retention`.
The doc gives the SD/TBW envelope for each.

**Audit**: Current shape:

| Setting | Value | Anchor |
|---|---|---|
| L0 trigger | 4 | `LEVEL_ZERO_COMPACTION_THRESHOLD` |
| Non-final nonzero trigger | 4 tables **or** bytes ≥ target | `NONZERO_LEVEL_COMPACTION_THRESHOLD` |
| Growth factor | 10 | `NONZERO_LEVEL_TARGET_GROWTH_FACTOR` |
| L0 pass bound | 256 MiB | `L0_PASS_MAX_INPUT_BYTES` |
| Grandparent cut | 256 MiB | `OUTPUT_GRANDPARENT_OVERLAP_MAX_BYTES` |
| Output table | `min(64 MiB, artifact pool / 2)` | `table_compaction_config_with_storage_budget`, all in `lifecycle/compaction.rs` |
| Levels | 8 | `DEFAULT_MAX_LEVEL_COUNT`, `branch/config.rs` |
| Rotation | `min(active pool, 64 MiB)` | `lifecycle/budget.rs` |

If any of these moves, re-derive the doc's table and worked example.

`SCALED_COMPACTION_AMPLIFICATION_GATE = 4` (`api/tests/mod.rs`) is a small-workload observation
(~7 MB, where `D / P ≈ 0`), not a bound at scale. KNOWN GAP (#3709): it is also enforced nowhere.
Its only caller is the `#[ignore]`d cache closed-loop test in `api/tests/background_scale.rs`,
which the nightly perf-trace lane runs without `--ignored`, and `tests/lifecycle_source_guard.rs`
only checks that the string exists. The #3710 measurements came from a worktree-only harness. No
harness in the tree measures write amplification at a scale where the terminal term matters.

### SCALE-006: Maintenance pressure control is deferral + throttle + lanes, not a bandwidth limiter

Compaction/user contention is controlled by three mechanisms, none a byte-rate limiter:
(1) budget-pressure deferral of OPTIONAL maintenance (`defers_optional_maintenance` gates
the optional compaction arms; required admission maintenance never defers — SCALE-011);
(2) graded write admission (`LifecycleWriteThrottlePolicy` delays writers under pressure);
(3) lane caps — compaction lanes and subcompactions each reducible to 1
(`STRATA_COMPACTION_LANES`, `STRATA_SUBCOMPACTIONS`). There is no bandwidth limiter and no
full-pause knob; a "pause compaction" need is met by lane reduction plus deferral.

**Audit**: Verify the three mechanisms at their sites (`lifecycle/budget.rs`,
`lifecycle/config.rs` + the delay site in `api/runtime/mod.rs`,
`lifecycle/durable/maintenance.rs` for the lane env knobs).

### SCALE-007: Thread count is bounded and configurable

On a single-core device, each background thread adds scheduling overhead and stack memory.
The engine's thread count MUST be bounded and configurable: background workers via
`with_background_worker_count` (default 4; durable minimum 1; cache mode runs 0),
subcompactions as bounded ephemeral `thread::scope` teams (`STRATA_SUBCOMPACTIONS`,
default 1). A constrained device runs durable with 1 worker.

**Audit**: Find the worker spawn loop (`lifecycle/background.rs`) and the option surface
(`api/options.rs` — including the durable ≥1 rejection). Grep for any unbounded
`thread::spawn` outside the worker pool and subcompaction scopes.

### SCALE-008: Billion-key table metadata is budget-bounded, disk-resident by default

At billion-key scale with thousands of table objects, reader metadata MUST stay within its
OWN budget pool — `table_reader_bytes` (default 32 MiB) — with table content disk-resident
and block-cached (the BS4.4 disk-resident flip), not pinned in memory. There is no "pinned
10% of block cache" tier; exceeding the reader pool evicts readers rather than failing or
growing unboundedly. Note "pinned" elsewhere in this catalog means GC reachability, not
memory.

**Audit**: Verify the reader pool bound (`DEFAULT_TABLE_READER_BYTES`,
`lifecycle/budget.rs`) and reader eviction under pressure (`service/table.rs`). For a
1B-key/100GB dataset at `DEFAULT_COMPACTION_TARGET_OUTPUT_BYTES` (64 MiB), sanity-check
open-reader metadata against the pool.

### SCALE-009: Merge cursor scales to high source counts

The compaction/read merge cursor MUST not degrade linearly at high source counts: V1's
`MergeTableCursor` switches from linear scan to a `BinaryHeap` at `MERGE_HEAP_THRESHOLD`
(4 sources). The requirement this entry once flagged as a cliff is satisfied — the audit's
job is to keep it satisfied.

**Audit**: Verify the threshold switch (`table/cursor.rs`) and the heap-path test
(`heap_merge_covers_sixteen_sources_with_shared_key_order`, `table/tests/cursor.rs`).

### SCALE-010: Feature degradation is explicit, not OOM (engine/intelligence scope)

Memory-heavy optional features (vector index artifacts, autoembedding model loading) MUST be
absent-by-default and degrade explicitly: vector search without an index falls back to the
exact KV scan (ARCH-003); a missing embedding provider surfaces a typed error
(`inference.missing_api_key` class), never a crash; core KV/JSON/event/graph primitives
never depend on any of them. NOTE: this entry's subject lives in the engine and intelligence
crates — it is the one entry in this catalog audited OUTSIDE crates/storage.

**Audit**: In crates/engine: verify the vector scan fallback (`data/vector/service.rs`) and
that no core primitive imports the vector/intelligence surfaces. In crates/intelligence:
verify the missing-provider typed-error path.

### SCALE-011: Optional maintenance defers under pressure; required maintenance never does

Budget pressure MUST defer only OPTIONAL maintenance (shape-improving compaction); REQUIRED
admission maintenance (whatever unblocks writes or durability) runs regardless — deferring
it would wedge the engine exactly when pressure is highest. The split is the
`defers_optional_maintenance` predicate consulted at the optional arms only.

**Audit**: Verify `defers_optional_maintenance` (`lifecycle/budget.rs`) gates the optional
compaction sites (`lifecycle/compaction.rs`, `lifecycle/durable/maintenance.rs`) and that no
required-admission arm consults it. DUR-009's mirroring rule governs the predicate's
authority.

### SCALE-012: The graph analytics budget gates snapshot construction only

`GraphAnalyticsBudget` bounds what an analytic may *load* — `add_node` refuses past
`max_nodes` and `add_edge` past `max_edges`, each with the typed
`resource_exhausted.engine.graph_analytics_budget` before the snapshot exists
(`data/graph/adjacency.rs`) — and nothing else. Query-time options that narrow a run over an
already-built snapshot (`edge_types` on bfs and sssp, `max_depth` / `max_nodes` on bfs,
direction) are budget-neutral: they filter during the walk and never consult the budget, so
a filtered run can never be refused that an unfiltered run over the same snapshot admits,
and a caller cannot dodge the budget by filtering. This is what keeps the budget an honest
memory bound (SCALE-010's "explicit degradation, never OOM" for graphs): the snapshot's
size is decided entirely at build time from the visible rows. Moving the budget check into
a walk, or letting a walk option change what the builder loads, is the violation.

**Audit**: Verify the only `budget` consults are in `GraphAdjacencyIndexBuilder::add_node`
and `add_edge` (`grep -n budget data/graph/{adjacency,traversal,analytics,iterative}.rs`
must hit `adjacency.rs` alone) and that `GraphService::adjacency_index` passes the budget to
the builder only. Tests: `budget_refusals_are_typed` (`adjacency.rs`),
`adjacency_budget_refusals_surface_by_code_in_cache_and_durable_modes`
(`tests/engine_graph_analytics.rs`), and the filtered-run tests
(`sssp_edge_type_filter_excludes_other_types`, `bfs_edge_type_filter_applies_at_every_hop`)
that succeed under the same budget as their unfiltered siblings.

---

### SCALE-013: A graph mutation's read cost is bounded by the rows it touches, never the graph

A graph write MUST read only the rows it needs to apply and count its change — its
endpoints and the edge by point read, a deleted node's own adjacency by its two node-scoped
prefixes — never a scan of every node or edge in the graph (#3472). `batch_write` stages
over a `BatchOverlay` that point-reads each node and edge the first time an operation needs
it and serves the batch's own earlier writes thereafter; `delete_node` and the `Cascade`
binding policy read a node's incident edges through the single `stored_incident_edges`
helper (its outgoing forward rows and incoming reverse rows, keyed by identity so a
self-loop is one edge). So a one-edge batch over a million-node graph reads a handful of
rows and a node delete reads its degree — the write-side counterpart of MVCC-010's
seek-and-bound pagination and ARCH-014's point-read `graph_info`, and what keeps graph
writes usable at billion-key scale. The one documented exception is the ARCH-014
legacy-count backfill: a graph whose metadata row predates maintained counts scans once, on
its next write, to seed them. A whole-graph `scan_prefix` over `RowClass::GraphNode` or
`RowClass::GraphEdge` reintroduced on a per-element write path — the pre-#3472
`node_record_map` / `edge_record_map` shape — is the violation.

**Audit**: In `data/graph/service.rs`, `batch_write` builds no whole-graph map before its
loop, reading through `overlay_node` / `overlay_edge` / `overlay_endpoints` (point reads via
`node_record` / `edge_record`) and `overlay_incident_edges` / `stored_incident_edges`
(node-scoped `scan_prefix` over the outgoing and incoming prefixes only). Every remaining
whole-graph `scan_prefix` over `encode_graph_node_prefix` / `encode_graph_edge_prefix` must
be a genuine graph-wide reader (`list_nodes`, `list_edges`, `scan_graph_state`,
`sample_nodes`, `adjacency_index`, `ontology_summary`) or the `delete_graph` teardown
(ARCH-015) — never a per-element mutation — and `metadata_mutation`'s only scan is its
`counts == None` backfill branch. Tests: `tests/engine_graph_batch_cost.rs` (testkit) pins
the scanned-row count per batch shape (`edge_batches_scan_nothing`,
`node_batches_scan_nothing`, `delete_node_batch_scans_the_node_degree`,
`single_delete_node_scans_the_node_degree`); `tests/engine_graph_batch_overlay.rs` pins
that the overlay reproduces the whole-graph semantics without the testkit.

### SCALE-014: A branch merge or comparison holds a page of each side; only its result grows with the diff

Promotion and its preview read every promotable row of each space on three sides: the branch
point (at its version or timestamp), the source and the target. They MUST read each side a
page at a time (`MERGE_SCAN_PAGE` rows), never a whole prefix in one scan or in one
in-memory map (#3904). `PrefixCursor` (`branch/preview.rs`) pages one row class under one
prefix of one branch, and `next_rows` walks N cursors in key order, handing back each side's
row at the next key. For KV, JSON and vector rows an identity is its key minus a constant
space prefix, so the walk meets each identity once, in the order the old identity-keyed maps
produced. The same walk serves every other whole-prefix question a merge asks:
- `space_has_unpromoted_target_rows` (`branch/promote.rs`) returns on the first live row;
- `target_retains_vectors` and `source_carries_vectors` (`data/vector/adapter.rs`) return on
  the first vector that decides them.

A comparison walks the same way (#3168). `differences` (`branch/compare.rs`) pairs two
cursors per (space, capability) with `next_rows`, for every authored capability; each one's
identity is also its key minus a constant space prefix. It feeds one `Tally`: `Entities`
keeps the changed entities for `compare`, `Counts` keeps three integers for
`compare_summary`. So `branch diff`'s output is O(diff), and `branch diff-summary`'s is
O(spaces × capabilities), whatever the diff. Its time is still O(rows): both commands read
every authored row of both branches. Only a comparison's rows come from its two views; the
space list and the deletion marks (`pending_deletion_at`, `marked_graphs`) are read live,
which is consistent only while a comparison holds the database exclusively
(`Database::branches` takes `&mut self`). A comparison under a shared borrow must read them
through its views.

Each side reads from one snapshot (`read_view`), so a commit landing mid-walk is in all of a
side's pages or in none. The merge's output — the changed entities, conflicts and mutations —
is O(diff), as is the plan it commits. What may not grow with the database is the working set
that produces them.

Known exceptions:
- collection configs (`collection_config_rows`) and space lists are read whole, O(collections)
  and O(spaces);
- a comparison reads each space's graph metadata whole to find the graphs a deletion marks
  (`marked_graphs`), O(graphs).

A paged walk is linear only because a limited storage scan stops at its `limit`-th returned
row, tombstones included (MVCC-010, #3974). A source that deleted a large space otherwise
re-walks its tombstone run on every page. A `scan_prefix(..., None)` or a whole-prefix
`BTreeMap` / `BTreeSet` reintroduced on a merge, preview or compare path is the violation.

**Audit**: Grep `branch/preview.rs`, `branch/promote.rs`, `branch/compare.rs` and
`data/vector/adapter.rs` for
`scan_prefix(` with a `None` limit and for maps built from a scan: each must be one of the
named exceptions. Verify `three_way` and `differences` each open one `read_view` per side
before their loops, and that
`PrefixCursor::peek` reads at most `MERGE_SCAN_PAGE` rows per call and moves its cursor only
after a successful read. Verify `next_rows` errors rather than returning no row on every
side. Tests (`branch/merge_memory_tests.rs`, in-crate so the mutation lane builds the
`largest_scan` seam) pin the most rows one scan hands the engine to exactly one page, with
the merge's outcome beside it:
- `a_merge_and_its_preview_read_each_side_a_page_at_a_time`;
- `a_merge_pairs_each_identity_across_page_boundaries`;
- `a_source_deleted_space_is_kept_on_the_first_live_target_row`;
- `a_source_deleted_space_is_kept_past_target_tombstones_and_only_for_a_live_row`;
- `a_collection_the_source_deleted_is_planned_a_page_at_a_time`;
- `a_reshaped_collection_the_source_adds_to_is_planned_a_page_at_a_time`;
- `a_comparison_and_its_summary_read_each_side_a_page_at_a_time`.

`compare_summary_counts_exactly_what_compare_reports` (`tests/branch_compare.rs`) holds the
summary's counts equal to the comparison's list lengths, in both directions and as of a past
instant.

---

## DUR — V1 Durability, Publish-Ordering, and Scheduling Invariants

Contracts established by the V1 test-coverage program (2026-07). Each is pinned by a live
guard — the Audit instruction names it; a verdict must confirm the guard still exists and
still fails on the inverted contract.

### DUR-001: Off-lock reads bound by V-before-S

The off-lock read protocol loads the visible frontier `V` (Acquire) BEFORE the published
snapshot `S`; a reader observing `V = v` must see every structural change published under
the lock before `v`. Writers publish structure first, frontier second.

**Audit**: `load_published_snapshot` (api/runtime/mod.rs) documents and implements the
ordering; the loom lane (`crates/storage/src/branch/visibility_loom.rs`) explores it
exhaustively on the real structures. Verify the loom job is green and the sabotage twin
(`loom_frontier_published_before_apply_is_caught`) still panics as expected.

### DUR-002: Structural republish precedes the visible-mirror advance

Every structural change on the commit path (commit-triggered rotation; flush, compaction and
materialization installs on the maintenance path) republishes the branch snapshot BEFORE the
visible mirror's Release store. A reader at the new frontier must always find a covering
snapshot. A materialization advances no frontier, so for it the republish is a reclaim
requirement rather than an ordering one (COW-001's reader leg, #3922).

**Audit**: every commit path (solo, eager member, deferred wrapper, parallel check-in) calls
`republish_branch_snapshot_after_rotation` before `mirror_visible_and_evaluate_wal_growth`.
The loom twin `loom_rotation_without_republish_is_caught` pins the failure shape.

### DUR-003: Group applies complete before visibility publishes

BS5.4c parallel branch applies are collected by the exchange barrier under the leader's
lock hold; the group's visibility publish happens only after every apply outcome (or the
group goes fatal). No schedule may show a reader a torn batch.

**Audit**: `run_group_applies_parallel` barriers before `publish_commit_group`;
`loom_visibility_publish_after_barrier_forbids_torn_reads` and the 4.3a exchange model
explore it. Verify the loom job covers both models.

### DUR-004: No dependent publish over unsynced WAL bytes

A manifest, snapshot, or table publish must not become durably visible while a WAL segment
holds appended-but-unsynced bytes it depends on. Pending-vs-confirmed semantics: a flagged
publish is exonerated only by a later covering durability event; discarded raced bytes
confirm the violation.

Two dependencies on version-domain facts are tolerated rather than ordered, and recovery
repairs both by raising the clocks past them. The branch catalog publishes its version anchors
over unsynced WAL, and recovery resumes the version clock above them (MVCC-008, #2850). A
pruning compaction takes its retained-history floor from the in-memory clock, so under
`Standard` its manifest can publish while the floor's own commit is still in the unsynced WAL
tail, and a power loss can shed every commit at or above a floor that survives. Recovery
resumes both clocks so the next commit lands at or above the floor and its timestamp (MVCC-007,
MVCC-008, #3806). That costs no fsync under the lock and repairs a database that already holds
such a floor.

**Audit**: `WriteOrderingWatchdog` (testkit) is the tripwire; `tests/write_ordering.rs`
keeps the strict barrier-free lane; the DST fault/crash lanes run the watchdog stacked over
every trajectory and fail on any CONFIRMED violation. The tolerated floor dependency is pinned
by `test_a_lossy_crash_after_a_prune_resumes_the_clocks_at_the_floor`.

### DUR-005: The commit-version watermark is sync-attested and monotonic

The durable watermark (`meta/wal-watermark`) is published only AFTER the sync it attests,
never regresses, and recovery refuses any state the watermark proves incomplete (missing
attested segments; sole-segment deletion). Torn final WAL records are provably unacked and
repairable without violating this. Above the checkpoint/flush floor the WAL must hold the
attested record ITSELF (#2768 partial, `attested_commit_is_recoverable`): a surviving record
above the watermark proves nothing, because deleting the lowest sealed segments leaves a
contiguous suffix whose max passes. The watermark names a real sealed record, never a burned
(allocated-but-failed) version, so the check cannot false-positive on a version gap. KNOWN GAP
until the parked format change (#2768): losing segments BELOW the one holding the attested
record while it survives (e.g. the lowest of several sealed segments above the checkpoint)
is still undetected. Pins: `deleting_the_watermark_record_segment_refuses_strict_recovery`
and the burned-version control `burned_version_at_the_checkpoint_boundary_recovers_healthy`
(a clean WAL append failure burns checkpoint+1; `lifecycle/tests/checkpoint/remaining.rs`),
the `wal_segment_loss` testkit lane's watermark-record refusal and its direction controls
(crash with the record present, close seal+truncate, multi-branch, cache mode).

**Audit**: the #2769 watermark tests + `wal_segment_loss` testkit lane + the promoted 4.9a
pins (permanent contracts since the fix). Verify `verify_commit_watermark_recoverable` runs
BEFORE any tail repair mutates bytes.

### DUR-006: Timed waits are safety nets, never load-bearing

Every blocking coordination protocol must reach completion under direct notification alone;
a timed wait may only absorb lost wake-ups, never structural gaps. Under loom (whose
`wait_timeout` never fires) a protocol needing the timeout deadlocks — that detection is
the contract's enforcement.

**Audit**: the per-PR loom job explores every seam-migrated protocol with timeouts
unreachable. Precedent: the #2815 completion-counter condvar was load-bearing and was
replaced by the token queue. New blocking protocols must join the loom seam.

### DUR-007: Degraded data-loss health fail-closes mutating admission

`RecoveryHealth::Degraded { DataLoss }` (lossy recovery) blocks mutating commit admission
non-retryably, with no silent resume path. The engine never opens lossy; the storage-level
lossy surface is read-only after loss by design.

**Audit**: `maintenance_ready_for_recovery_health` + the admission check in
`require_write_admission_recovery_health`. The whole-DB DST records `degraded_read_only`
and ends trajectories there — verify the harness still treats it as terminal, not
retryable.

### DUR-008: A fork is durable or undone before it returns

Until #3918 this entry was the fork-source delete refusal: a durable delete refused while a
layer-less, copied fork child lived, because every open rebuilt that child's rows from its
source (#2820, #3196). No fork copies rows and nothing rebuilds a child from its source
(#3918), so a fork source deletes while its children live, in a durable database as in a cache
one, and the refusal and its codes (`failed_precondition.engine.branch_has_children` and the
storage codes under it) are gone. A child either references its source's tables, which stay
while any branch's manifest names them (COW-001), or holds its rows in its own tables (a
materialized layer). What remains here is the fork's own durable record.

A layered child's layers are durable only once a manifest records them (#3835). The fork
publishes the child's manifest before it returns, and a failed publish fails the fork and
undoes it (`undo_failed_fork`, #3475), so no live child the production fork made holds
layers that no manifest records, and there is no other fork entry point (#3918 deleted the
test-only `fork_current` and `fork_at_retained_timestamp`, which published without the undo). A fork
below every row its source holds makes an empty child, which has nothing a manifest could name
and publishes none.

A failed publish can still have landed: a rename whose directory sync failed reports
`VisibleDurabilityUnconfirmed` with the bytes in place, and `VisibilityUnknown` may have
landed. So the undo treats every failed fork publish as possibly landed and removes what the
fork may have written, newest first: the child's manifest (after a failed child-manifest
publish), then the child's catalog entry, by republishing the catalog without it (after
either failure). A manifest left behind would name a branch the catalog does not, which
every later open refuses (`recover_per_branch_table_manifests`); a catalog entry left behind
would bring back a child the caller saw fail. Two legs keep what the disk may hold:
- The manifest removal fails. The catalog cannot drop the branch the manifest names, and the
  child cannot stay live: it would be a layered branch whose manifest may not be durable, and
  every other subsystem assumes a live layered child's manifest is. A child that committed, or
  that a checkpoint recorded as a durable base, would lose its inherited rows to a crash that
  drops the manifest (#3951). So the fork deletes the child at the generation it forked
  (`tombstone_branch`, the delete's own path, at the child's `created_at`, which keeps an
  earlier generation's WAL tail replayable under the deleted-branch guard). No engine path
  commits to a deleted branch (a storage-API commit to one panics, #3955), no checkpoint
  records it, and its manifest is dead, which the next open removes
  (`remove_dead_table_manifests`, #3834; COW-001); until then the manifest only keeps the
  source's tables. The generation is spent: a retry forks at the next one, which the engine
  derives past storage's tombstone (ARCH-019).

  A delete whose catalog publish fails (a third fault) records health debt, and the durable
  catalog still names the child live. The session committed nothing to it, and the engine
  holds no record of it. The next open recovers it from the manifest that stayed, or, if the
  manifest did not survive, reattaches it, as the next leg. Two residuals remain there
  (#3946): the engine cannot reach or reuse the name while that live child stands, and a child
  recovered from a manifest that was never made durable becomes a base the next checkpoint
  records, so a power loss before that manifest syncs fails a strict open. One failing disk
  correlates the three faults rather than making them independent.
- The catalog republish fails. The durable catalog names the child until the next catalog
  publish (a clean close is not one), and the undo records health debt; an open before then
  reattaches it (COW-005).

A child the durable catalog names without a manifest is reattached at the next open
(COW-005): a crash between the fork's catalog and child manifest publishes, or the second leg
above. The table catalog's confirmed frontier is exact only for the id's current generation,
so a fork that removes a dead generation's manifest also forgets that generation's confirmed
entry (`forget_confirmed_manifest`). Otherwise a delete that could not finish would leave an entry
that makes the re-forked child look recorded.

A child's layers name only durably cataloged tables. The fork flushes its source and
publishes the source's manifest before it names the child (#3475), so the source's tables are
recorded, and the source's own layers name tables earlier manifests recorded. The child's
manifest publish is the backstop: a manifest naming a table with no durable catalog entry
refuses to publish, and the fork is undone. (#2855's fork-time durability gate guarded a fork
over an eager child's volatile copy; #3918 deleted both.)

A prune never takes rows a child reads. A copy-on-write child's inherited layers are its
source's tables, and while the source holds them the shared-table gate refuses the prune. A
fork whose catalog or child manifest publish fails is undone (#3475), or its child deleted
(#3951). What is left is the disk naming a child the session does not: an undo whose catalog
republish failed, after either publish failed, or a child's delete whose publish failed,
after the child manifest failed. The durable catalog names the child until the next catalog
publish, and the fork records health debt, which stops all pruning for the session
(ARCH-005), so the source keeps the tables the next open recovers or reattaches the child
over. That leg
rests on the debt: a change that stops recording it must add the leg here. Reattach does not
check the source's floor against the fork version, so it rests on the same debt. (#3822's
gate, which held a source's prune while a child held a volatile copy of its rows, went with
the copies, #3918.)

A destructive branch operation must leave a durable record every recovery path respects
(recovery contract R4). Branch clear swapped in an empty in-memory state with no durable
record (#3809) and came back on every recovery path (#3793); recovery contract D3 removed it,
and `crates/storage/tests/branch_clear_absence.rs` keeps it out.

**Audit**: no durable delete consults a branch's fork children (`delete_branch`,
`lifecycle/durable/bootstrap.rs`).
`test_deleting_the_source_of_a_fully_materialized_fork_child_keeps_the_child`,
`branch_delete_of_layered_fork_source_stays_allowed`, `fork_parent_deletion_cannot_brick_recovery`
(api tests) and `durable_delete_of_the_source_of_a_fork_past_the_depth_limit_proceeds` (engine
tests) pin it. The fork refuses rather than copies (`fork_at_retained_version`,
`lifecycle/branch_lifecycle.rs`): `test_a_fork_refuses_a_source_with_unflushed_rows_at_or_below_the_fork_version`,
`test_a_fork_whose_chain_does_not_fit_a_child_is_refused` and the control
`test_a_fork_below_its_sources_first_row_is_an_empty_child`
(lifecycle/tests/branch_lifecycle/fork.rs). The required child manifest publish
(`publish_fork_child_table_manifest`, undone by `undo_failed_fork` in
`lifecycle/durable/fork.rs`) and `forget_confirmed_manifest` (the fork's stale-manifest removal,
which runs only once the fork validates in memory) implement #3835, pinned by
`test_a_fork_whose_child_manifest_fails_to_publish_fails_and_leaves_no_child`,
`test_a_fork_whose_catalog_fails_to_publish_fails_and_leaves_no_child`, the landed-publish
tests `test_a_fork_whose_child_manifest_lands_but_fails_leaves_no_manifest_behind`,
`test_a_fork_whose_landed_child_manifest_cannot_be_removed_deletes_the_child`,
`test_a_failed_forks_child_is_not_a_checkpointed_base_when_its_manifest_is_lost`,
`test_a_failed_reforks_deleted_child_keeps_its_earlier_generations_wal_replayable` and the
debt leg `test_a_failed_fork_whose_child_cannot_be_durably_deleted_records_debt` (#3951),
`test_a_fork_whose_catalog_lands_but_fails_leaves_no_child_after_a_reopen` and
`test_a_fork_whose_landed_catalog_cannot_be_republished_records_debt`, and
`test_a_fork_refused_in_memory_leaves_a_dead_generations_manifest`
(lifecycle/tests/fork_flush.rs),
`test_a_refork_over_an_unfinished_delete_does_not_look_recorded` and the control
`test_a_child_with_a_durable_manifest_never_blocks_its_source_delete` (api tests).
`a_fork_of_a_fork_keeps_inheritance_across_its_sources_delete_and_a_reopen` and
`refork_over_a_deleted_name_does_not_adopt_the_dead_generations_manifest` (api tests) keep
#2855's two oracles. The retry's generation past the failed fork's tombstone is ARCH-019's.
Origin: #2820 (the refusal, retired by #3918); #2855; #3475; #3835; #3951.

### DUR-009: Enqueue mirrors execution

Every maintenance scheduling site (enqueue, pacing, growth policy) consults the same
structural-deferral predicates as the execution-time deferral arms. A task kind whose
scheduling and execution disagree churns (#2792) or hard-fails (#2798). The checkpoint's
registry (`checkpoint_structural_deferral`) held one variant, the copy-on-write fork
window (`any_branch_holds_unmaterialized_inherited_layers`, #2798): any branch holding an
inherited layer deferred every checkpoint. It was vestigial once checkpoints stored only
each branch's unflushed rows (`6a69e296d`, June 2026), and while such a fork lived a
multi-branch database, which reclaims WAL only through a checkpoint, never reclaimed its
WAL (#3916). It was deleted with the registry and its guard
(`scheduling_composition_guard.rs`), so no guard test enforces this rule today. The
checkpoint keeps one execution-time deferral the scheduling sites do not consult:
outstanding table-manifest publish debt (`has_outstanding_manifest_debt`, checked by
the foreground checkpoint runner and the background starter), which the next manifest
publish clears.

A branch-scoped task legally races a branch delete (#2859 family F): the target's
descriptor survives with status Deleted. Every consumption point cancels such a task
terminally — Canceled, consumed, ring-silent — never Failed (a legal race is not a
failure), never Deferred (a re-created name shares the branch id under a new
generation, and the stale task must not run against it), never propagated (the old
foreground behavior failed the whole drain). The race has three windows, all covered:
the foreground runner (started after delete), the background starter (started after
delete), and the background publish phase (deleted between the off-lock build and the
install — the built objects are unreferenced and the sweep reclaims them).

A materialization names more than its branch: one inherited layer of the generation it
was enqueued for, and once the id is recreated the branch's descriptor is no longer
Deleted, so the deleted-scope check alone cannot see that the layer died with the old
generation. A materialization therefore carries the generation of its branch
(`materialization_generation`). The runtime stamps it in `enqueue_maintenance`, before
the queue's coalesce lookup, and it is part of the coalesce key: a live branch's
repeated requests fold into its one queued task, and a recreated branch's own request
never folds into the dead generation's. Its consumption points cancel it when the
branch is Deleted *or* holds another generation (#3934: before, the foreground drain
failed with `InvalidRuntimeState { reason: "deleted" }` on a deleted branch and with
`failed_precondition.lifecycle.branch_runtime` on a recreated one). Cache mode cancels a
stale materialization at the same three points.

**Audit**: a new structural deferral is one function consulted by the enqueue, pacing
and execution sites alike (raw predicates private, so a divergent consumer is
uncompilable), with a guard test pinning that shape and an anti-churn test; never
ad-hoc arms. A fork is not a structural deferral:
`test_a_checkpoint_covers_a_branch_that_is_a_fork` (api/tests/maintenance.rs),
`close_checkpoint_covers_a_fresh_fork` (lifecycle/tests/close_checkpoint.rs) and
`wal_growth_policy_enqueues_a_checkpoint_while_a_branch_is_a_fork`
(lifecycle/tests/commit_hardening.rs) pin the three surfaces;
`test_a_close_reclaims_the_wal_while_a_branch_is_a_fork` (api/tests/fork_reopen.rs) is
the end-to-end repro, and `test_a_fork_recovers_from_a_checkpoint_and_its_wal_tail_after_a_crash`
(same file) pins recovery through such a checkpoint. Deleted-scope cancel: `branch_is_deleted` (`branch_lifecycle.rs`) +
`deleted_scope_canceled_outcome` arms in `run_compaction_maintenance_task`,
`start_background_compaction_task`, `run_flush_maintenance_task`, the background flush
starter, `begin_flush_publish`, and `begin_compaction_publish`
(`lifecycle/durable/maintenance.rs`);
`drain_cancels_branch_scoped_compaction_enqueued_before_the_branch_was_deleted`
(api/tests/branch.rs) pins the drain surface across the race. Stale-materialization
cancel: `with_current_materialization_generation` stamps the generation and
`materialization_task_is_stale` over
`materialization_binding_is_stale` (`lifecycle/maintenance.rs`, truth-tabled by
`materialization_binding_staleness_truth_table`), consulted by
`run_materialization_maintenance_task`, `start_background_materialization_task` and
`begin_materialization_publish` (durable) and by the cache runner, starter and
`finish_background_materialization_task`; the four
`test_a_*_materialization_is_cancelled*` / `*_cancels_its_dead_generations_materialization`
tests (api/tests/maintenance.rs) pin the drain in both modes;
`test_a_recreated_forks_own_materialization_runs_beside_its_dead_generations` and
`test_a_live_forks_materialization_requests_coalesce` (with its cache twin) are the
direction controls. Finally,
`branch_is_deleted_answers_only_for_surviving_deleted_descriptors`
(lifecycle/tests/branch_lifecycle/delete.rs) pins the predicate truth table. The
whole-DB DST deep seeds 24 30 38 88 122 220 237 332 364 are the volume lane.

One documented exception (1.2.6, slice 6): the checkpoint's size-based
`DeferredDeltaExceedsCap` is decided when the rows are collected, not at enqueue,
because the delta size is unknown until then. It does not break mirroring: the
deferral chains exactly one flush per active branch and one retried checkpoint
(`chain_flush_and_checkpoint_after_delta_cap`), each of which is admitted normally.

### DUR-010: Recovery combines a checkpoint with whatever base the branch has

A snapshot MAY legitimately coexist with a non-seeded branch's durable table-manifest
base — since the space-reclamation contract §3.2 (slice 12) a checkpoint completes
over an existing base and records the branch in the snapshot's durable-base set, and
a flush that runs after the checkpoint publishes the branch's manifest and creates the
coexistence unrecorded (#2847). Recovery MUST therefore COMBINE, never refuse: an occupied non-seeded target
dedups the checkpoint's rows against its manifest-recovered owned levels by internal
key (byte-identical duplicates drop; divergent bytes fail closed), and appends only the
uncovered remainder — Recovery Protocol rule 9 extended beyond the seeded branch. A
leftover row is always strictly newer than any manifest row at its physical key (the
flush covered a superset of the snapshot's rows), so active-first newest-wins holds. With
version retention a later prune can drop a delta row and keep a newer survivor in the
manifest; `drop_pruned_checkpoint_rows` removes such rows first, so the claim still holds
(#3800, ACID-005).

The base may be EMPTY, and the rule is the same (#3903): a branch with no table manifest
(seeded or not) combines its checkpoint with an empty base, so its rows append to the
active memtable and the next flush seals them into a cataloged table. No recovered
branch keeps its checkpoint rows in owned tables (the seeded path still builds temporary
tables to compute the delta, then discards them). It used to, for a branch recovered
empty, and those tables had no durable catalog entry: every later manifest publish for the branch
refused, every table it flushed was orphaned on the next open, and each checkpoint
re-captured the whole branch into the snapshot.

Before any install, checkpoint rows are generation-fenced exactly like WAL records
(#2826/#2833): NO branch — parentless or fork child — installs a row at
`version <= created_at`. A stale pre-delete checkpoint for a re-created name is
indistinguishable from legitimate inheritance by (branch, key, version) alone; the
checkpoint is never the authority for a fork child's inherited content (a child reads it
through its manifest's layers, or from the own tables a materialization wrote it into), so
the whole `<= created_at` band drops.

The checkpoint's delta premise — "owned-table rows may be skipped because a durable
manifest covers them" — is enforced at CAPTURE time (#2863): a VOLATILE owned table
(one no confirmed manifest of its branch lists, `is_durable_base`: a table with no
durable catalog entry, or a flush or compaction output whose manifest has not landed) is
not a base. Recovery no longer builds a table with no catalog entry (#3903), and no fork
does (#3918: the eager fork child's in-memory copy was the last). A volatile table's rows are
captured into the snapshot (their only durable home is the snapshot being
superseded), and it contributes to neither `has_durable_rows` nor the recorded
`flushed_through` floor. Without this, a checkpoint over a volatile base
deltas over coverage no manifest holds, the WAL truncates, and the rows are
durably lost — the reopen then correctly refuses the orphaned delta (strict) or
recovers an empty prefix (lossy). The recorded `flushed_through` floor is the
highest durable-only floor across branches; a snapshot that carries the
durable-base set (section kind 4) decides the seeded branch's orphan case from
that set, and only a pre-section snapshot falls back to the seeded-only floor
heuristic (space-reclamation contract §3.2, slice 12).

**Audit**: `combine_non_seeded_checkpoint_rows` and the
`record_predates_current_generation` row fence in
`install_non_seeded_checkpoint_rows` (`lifecycle/durable/bootstrap.rs`), and the seeded
branch's `(Some(recovered_branch), None)` arm in `lifecycle/recovery.rs` — neither may
install checkpoint rows as owned tables;
capture-side: `branch_checkpoint_collection` + the durability predicate on
`branch_checkpoint_flush_boundary` (`lifecycle/checkpoint.rs`), threaded from the
table catalog by all three collectors (sync runtime, close drain, background
starter's per-branch durable-identity sets);
`checkpoint_over_a_snapshot_recovered_base_stays_self_contained` (api/tests/branch.rs)
pins the strict-reopen choreography end to end,
`sync_checkpoint_after_a_snapshot_only_reopen_carries_every_row_and_no_flush_floor`
(lifecycle/tests/durable.rs) pins it through the foreground lane;
`test_checkpoint_collection_captures_volatile_table_rows_and_skips_durable_ones`
(lifecycle/tests/flush_watermark.rs) pins both capture halves for an owned table with no
catalog entry;
the whole-DB DST seeds 483/1655 are the volume lane;
`checkpoint_then_flush_of_non_seeded_branch_survives_reopen` (api/tests/branch.rs) pins
the choreography end to end, `non_seeded_checkpoint_combine_dedups_appends_and_fails_closed`
(lifecycle/tests/recovery.rs) pins the dedup/append/fail-closed truth table.
`test_a_close_flush_defers_while_an_older_manifest_publish_is_in_flight`
(lifecycle/tests/close_checkpoint.rs) pins the seeded branch's rule 9 case: a manifest
that lands after the close checkpoint lists a table that checkpoint captured as volatile.
`test_a_branch_recovered_from_its_snapshot_alone_publishes_its_next_flush`, its
created-branch twin, and `test_a_fork_after_a_small_first_session_shares_the_source_tables`
(api/tests/branch.rs) pin the empty-base combine for the seeded and non-seeded paths;
`committed_at_survives_a_durable_reopen_through_the_checkpoint_section` (api/tests/read.rs)
pins the seeded arm's timeline re-seed.
`refork_of_a_deleted_name_does_not_resurrect_dead_generation_checkpoint_rows` and
`fork_child_own_rows_survive_reopen_through_the_checkpoint` (api/tests/branch.rs) pin
both directions of the fence. The whole-DB DST sweep (seeds 52 72 76 86 120 150 152
162 176 188; fence seeds 94 142 180) is the volume lane.

### DUR-011: Durable content is authoritative over retained-timeline coverage

After a lossy recovery, flush-published content legally outlives the WAL that recorded
it: rows recover from durable tables while their WAL records shed, and a checkpoint's
timeline groups cover only their own watermark. The rows still carry each commit's
(version→timestamp) stamp, so recovery completes the timeline from them (DUR-020, #3798);
what sheds with the WAL is only the wall-clock instant. A fork child's inherited part comes
from its parent chain instead; a child no parent chain covers reads it from the rows its
inherited layers serve, each capped at its layer's fork version (#3790). Operations anchored
on CONTENT (fork-current above all) MUST resolve from row-source facts
(`max_commit_version` across active/frozen/owned/inherited), never from timeline bounds
(#2852: the timeline-based resolution silently forked an EMPTY child over a populated
source). Temporal operations (fork-at-version/at-timestamp, at-timestamp reads) may
refuse on missing coverage, but must not deny coverage the index provably retains —
the availability leg, closed by #2853: retained history past the index tip SHRINKS to
the provable prefix, it never vanishes. Three rules enforce it: (1) the index's
bounded lookups CLAMP a view bound above the tip to the tip's prefix (a shed
version's mapping is Unproven, never proven-Absent; queries past the tip's timestamp
keep the after-latest refusal shape); (2) the scan-fallback surfaces re-consult the
index after seeding it, and the fallback REBUILDS the timeline from the branch's own
data rows — the durable carrier of the (version→timestamp) stamp (DUR-013) — not from
the post-elision timeline space, which is empty (#3519: a commit flushed below the WAL
replay floor and never captured in a checkpoint group has no observed entry and no
timeline row, yet its stamp survives on every data row it wrote; the old empty-space
scan seeded nothing and denied that provably-retained coverage even under KeepAll);
(3) recovery's checkpoint/manifest COMBINE re-seeds the snapshot's
timeline group onto the SURVIVING branch instance — the group is the only durable
carrier of retired (version→timestamp) facts, and the combine's instance swap
previously discarded it, force-completing the index EMPTY.

**Audit**: `current_branch_version` (`api/runtime/mod.rs`, the fork-current anchor)
reads branch read-view facts, not `timeline_view` bounds; the `retained_floor` fallback
maps a degraded timeline to a ZERO floor only where content or prior timeline validation
bounds the fork version. `fork_current_captures_content_that_outlives_timeline_coverage`
(api/tests/branch.rs) pins the choreography;
`fork_current_of_a_rowless_source_stays_a_legitimate_empty_fork` pins the #2521 empty-fork
direction control. Availability leg: `bounded_prefix` clamp + the tip guard in
`timestamp_for_version` (`timeline_index.rs`;
`bound_above_tip_serves_the_clamped_prefix` is the truth table), the post-seed
re-consults in `timeline_view_or_index` / `timeline_version_at_or_before` /
`timeline_timestamp_for_version` (`api/runtime/data.rs`) over
`timeline_view_from_read_view`, which rebuilds from `BranchReadView::commit_timestamps`
(`branch/read.rs`: the branch's own active/frozen/owned rows, and each inherited layer's rows
at or below its fork version, #3790), and the COMBINE-arm
`seed_branch_timeline_from_groups` re-seed (`lifecycle/recovery.rs`);
`fork_at_version_inside_surviving_timeline_coverage_succeeds_after_lossy_crash`
(api/tests/branch.rs) pins the end-to-end choreography: a version whose WAL record shed
forks from its rows, and a version past the content keeps refusing. `test_keepall_reopen_retains_historical_reads` /
`test_pruned_history_stays_unavailable_after_reopen` (api/tests/maintenance.rs) and
`keep_all_history_survives_close_and_reopen_end_to_end` (engine
tests/version_retention.rs) pin the #3519 flush-without-checkpoint reopen with its
pruned-history refusal control. The whole-DB DST sweep (seeds 83 154 164 178) is the
volume lane.

### DUR-012: A checkpoint-attesting manifest requires its WAL chain on disk

A `DatabaseManifest` that attests a published checkpoint proves durable history existed, so
the WAL chain through that watermark MUST exist on disk at open. With zero segment objects,
a fresh empty log would present a gutted store as a healthy empty database — strict open
REFUSES (`recovery corruption`); explicit lossy open proceeds, recovers what the checkpoint
holds, and records `WalCommittedSuffixMissing` (never healthy). A manifest with no
checkpoint attestation (first creation torn early) may recreate freely — nothing
acknowledged can exist yet. Testkit corollary: every checkpoint-attesting fixture must seed
its attested segment (the #2902 class).

**Audit**: Find `checkpoint_attested_wal_chain_missing` and the strict refusal
(`lifecycle/durable.rs`); the lossy fault push (`lifecycle/recovery.rs`). Direction pins:
`strict_open_still_refuses_a_checkpoint_attested_store_with_no_wal`,
`lossy_recovery_degrades_when_checkpoint_attested_wal_chain_is_missing`
(`lifecycle/tests/recovery.rs`). Origin: #2765/#2777.

### DUR-013: The timeline is derived — single observation funnel, provable bounds

Commits materialize NO timeline rows (W3.1c). The retained-timeline index is the only
current timeline source: it observes each commit's stamp at the single apply funnel —
`retained_timeline().observe(...)` in `append_committed_rows_atomically` /
`append_committed_row` (`branch/state/append.rs`), with the batch path observing only after
full-batch success so a rollback leaves no trace. The one other observer is WAL replay of a
commit whose rows are already durable, or were pruned since (#3797, #3800) (`AlreadyApplied` in `commit/replay.rs`, through
`CommitBranchApplyTarget::observe_already_applied_commit`, #3792): a flush seals them, so the
funnel never runs, and a commit the last checkpoint's group predates would otherwise drop out
of an index that still claims to be complete — an as-of read inside that run answered from the
older commit before it. The record is the commit's own stamp and carries its wall-clock
instant. This covers every commit replay visits; on a single-branch runtime a flush also
advances the replay start past flushed commits no group covers, which replay then never sees,
and recovery fills those from rows (DUR-020). A commit that a prune emptied below the retained
floor has no rows to fill from, so after a crash the index can lack its stamp; every read that
would land on it resolves below the floor and is refused (MVCC-009, #3804). Completeness is a LIFECYCLE-layer mark
(`mark_complete_from_birth` for in-process creation; recovery completes per DUR-020) —
direct state construction is incomplete-by-default. Consumers materialize views from the
index (`timeline_view_or_index`), re-consult after seeding on the scan fallback, and CLAMP
any bound above the index tip to the tip's provable prefix (`bounded_prefix`) — a bound
beyond the tip is unprovable, never proven-absent. Testkit corollary: harness oracles read
the index, never a timeline-space scan (the #2848/#2896 class).

**Audit**: Verify `prepare_commit_rows` emits no timeline rows (`commit/cache.rs`); verify
`observe` has no caller outside the append funnel and the replay `AlreadyApplied` arm, and that
the arm also restores `committed_at`
(`test_a_crash_after_a_flush_keeps_the_flushed_commits_on_the_timeline`,
`test_a_crash_after_a_flush_keeps_the_flushed_commits_wall_clock_instant` in
`api/tests/read.rs`); verify the batch-path late observation;
verify `timeline_view_or_index` and both lookup surfaces clamp and re-seed
(`api/runtime/data.rs`, `timeline_index.rs`). DUR-011 holds the content-vs-coverage
authority law this mechanism serves.

### DUR-014: Maintenance failures are classified into the ring, never bare-counted

Every maintenance task failure MUST route through `record_failure_detail` into the bounded
failure ring (`MaintenanceFailureRecord { kind, reason, source_error_code }`, capacity 4) —
the bare `failed` counter is never the only evidence. The ring is what lets test lanes and
operators classify a red instantly (#2763/#2773); a failure path that skips it regresses
triage to archaeology. Legal-race cancellations are ring-SILENT by DUR-009 (Canceled is not
a failure).

**Audit**: Verify every failure arm in the maintenance executor calls
`record_failure_detail` (`lifecycle/durable/maintenance.rs`); verify ring capacity and
shape. Test: `active_task_failure_during_close_drain_records_kind_and_error_code`
(`lifecycle/tests/maintenance.rs`).

### DUR-015: Durable assembly's object listings are exactly the two WAL scans

Durable assembly performs exactly TWO directory listings, both of the WAL prefix: the
segment-loss inventory check (#2690) and the writer-resume reconciliation scan (#2555).
Anything else listing objects during assembly is a side-effect violation — assembly must
not browse the store it has not yet recovered.

**Audit**: The testkit pin (`testkit/lifecycle/durable.rs`, the two-scan listing law in
`check_durable_standard_create`) instruments the backend and fails on any third listing.
Verify the pin still asserts exactly two and the fault-injection CI lane runs it.

### DUR-016: An adopted publish output raced by the sweep defers, never fails

This entry is the mechanism. The rules it serves, and where they do not yet hold, are
NAME-001 to NAME-003.

Flush and rewrite builds publish outputs under content-deterministic ids and ADOPT an
existing id (idempotent-retry dedupe). An adopted object may be an orphan of an abandoned
attempt — legitimate garbage a concurrent table-object sweep is entitled to delete at any
moment, because build-stage deletion I/O runs off the runtime lock. Every consumer of an
adopted object must therefore classify "the adopted object is gone" as the typed benign
race (`RewriteOutputRacedSweep`), which the dispatcher DEFERS (the retry publishes fresh
bytes once the sweep completes; DUR-009's law: a legal race is not a failure). This holds
at BOTH phases: install (#2553 — the staged-set + existence check in
`verify_output_objects_not_swept`) and the off-lock build's own reads of the adopted
object (#3382 — exact-bytes, reader reopen, cache warm, row verify). Fail-closed stays
for everything else: a FRESH output's read failure (its name is sweep-pinned by the
in-flight registry, so it cannot legally vanish) and an adopted object that still EXISTS
with conflicting bytes (a content conflict on a content-deterministic id is corruption).
That last arm is sound only because compaction output ids are CONTENT-COMPLETE (#3469).
Materialization output ids are positional (`{prefix}-layer-{i}-table-{n}`) and are not. Their
prefix folds the builder config (#3927), so a retry under another codec or block size never
meets an earlier session's bytes; whether two different contents can reach one materialization
id otherwise is unchecked (NAME-001).
For compaction, the id hash folds every input that decides the output's bytes — source table ids, the
compaction and builder configs (split target, output bound, block size, rows per block,
codec, filter frame), the grandparent cut hints, the row policy with the proof floors it
reads (version/timestamp floor, TTL cutoff, max versions, proof branch), and the
subcompaction key bounds — so id-equal implies byte-equal, and a retry whose inputs
drifted derives a DISTINCT id instead of adopting a stale orphan. Proof freshness gates
(epochs, state fingerprint, coverage, attestations) stay out: they never change a kept
row, and keeping them out preserves retry dedupe.

A fork publishes no table of its own (#3918 deleted the fork tables: the hybrid fork's
unsealed-rows table, #2527, and an eager child's chunks, #3795, whose ids named the child's
generation, #3845, and which checked the sweep before they were built, #3823). The flush a
fork runs on its source (#3475) publishes under a content-derived id and adopts on a retry,
like any flush, and its install checks the sweep's staged names: adopting an object the stage
is deleting would let it vanish under the source's manifest, and publishing it afresh after
the stage has deleted it but before the stage folds back would have the fold-back forget it
from the table catalog (#3619), and the catalog is what pins a held table in memory. That
rests on one ordering: the fold-back releases the stage's names in the same lock hold as
`forget_swept_table_objects`, so no fork can pass the check between them. The fork's source
flush and source materialization refuse with `BranchBusyOffLock`, a transient state rather
than the deferred race because a fork is a foreground call, which the storage API waits out
(#3475, #3917; `fork_source_busy_while_swept`); an earlier step of the same fork (a flush, a
layer materialized) may already have published, and stays, which no read can tell apart.

**Audit**: Flush — `adopted_output_swept` (`lifecycle/flush.rs`) guards the reader-open,
warm, and row-verify arms of both prepare paths, and `publish_or_load_existing` returns
the adoption marker. Rewrite — `adopted_read_failure_error`
(`lifecycle/rewrite_publication.rs`) guards the adoption exact-bytes check and the
adopted reopen/warm arms of `publish_rewrite_artifact`; `partial_publish_error` passes
the typed race through unwrapped. Dispatcher — `is_rewrite_output_sweep_race` arms in
`finish_background_build_error`, `begin_flush_publish`, `begin_compaction_publish`,
`materialization_install_failure_outcome` (the background materialization install) and the
foreground `DurableCompactionMaintenanceRunner` and `DurableMaterializationMaintenanceRunner`
(`lifecycle/durable/maintenance.rs`), the compaction drain behind `maintenance(Compact)`
(`compact_branch_to_fixed_point_with_resource_policy`, `lifecycle/compaction.rs`), and
`FlushDrainOutcome::record_error` (`lifecycle/flush.rs`), all defer. The install-phase arms
for materialization and the foreground and drain compaction arms came late (#3940): until
then those races failed, and in the foreground failed the whole drain. Their deferral
(`rewrite_output_raced_sweep_outcome`, `lifecycle/compaction.rs`) is retryable and keeps the
race as its source error, as the flush drain does. The error is what keeps
`table_rewrite_outcome_allows_chain_resubmit` from re-queueing the rewrite: a foreground
deferral leaves the branch's score unchanged, so a resubmit would race the same held stage
again, and a drain would loop on it until the stage folds back. Tests:
`adopted_flush_output_vanishing_mid_build_is_a_sweep_race_not_a_failure`,
`adopted_rewrite_output_vanishing_mid_build_is_a_sweep_race_not_a_failure`,
`background_build_sweep_race_defers_instead_of_recording_failure`, and in
`lifecycle/tests/durable.rs` `test_a_materialization_that_races_a_sweep_defers` (background
and foreground) and `test_a_foreground_compaction_that_races_a_sweep_defers` (which also
checks the deferral does not resubmit itself); the truth tables
`a_materialization_install_failure_defers_only_on_a_sweep_race`
(`lifecycle/durable/maintenance.rs`) and
`a_compaction_drain_defers_on_a_sweep_race_and_fails_on_anything_else`
(`lifecycle/tests/compaction/mod.rs`); and the fail-closed directions
`test_a_foreground_rewrite_that_fails_for_another_reason_still_fails`,
`fresh_flush_output_vanishing_mid_build_still_fails_closed`,
`fresh_rewrite_output_vanishing_mid_build_still_fails_closed`,
`adopted_rewrite_output_with_conflicting_bytes_still_fails_closed`. Content-complete ids:
`output_content_identity` (`table/compaction.rs`) and `rewrite_output_identity_salt`
(`branch/state/compaction.rs`), pinned by the truth tables
`compaction_output_identity_covers_every_byte_affecting_compactor_input` and
`rewrite_output_identity_salt_truth_table`, the call sites
`pruned_retry_of_keep_all_candidate_derives_distinct_output_identity` and
`retried_rewrite_with_changed_codec_publishes_distinct_output_instead_of_failing`, and
the dedupe direction `durable_compaction_output_identities_are_retry_stable`. Fork —
`verify_output_objects_not_swept` before the source flush's install in `flush_fork_source_frozen`
(`lifecycle/durable/fork.rs`), and the source materialization's install check
(`verify_rewrite_outputs_not_swept`, `lifecycle/rewrite_publication.rs`) behind
`materialize_fork_source_to_fit`, both mapped to busy by `fork_source_busy_while_swept`; the
fold-back ordering is the
`finish_quarantine_sweep` then `forget_swept_table_objects` pair in
`api/runtime/maintenance.rs` and `lifecycle/durable/maintenance.rs`. Tests:
`test_a_retried_fork_waits_out_a_sweep_deleting_its_source_flush_output` and
`test_a_fork_whose_source_materialization_races_a_sweep_waits_it_out`.

**The fresh-output pin is an ORDERING (#3720).** Builds reserve an output name before
publishing its bytes, but off the runtime lock — concurrently with a mark. The pin holds
only if the mark reads the in-flight registry AFTER it lists the inventory it filters: then
every listed build output was reserved first. A mark that snapshotted the registry BEFORE
listing (every mark site did, until #3720) saw a build that reserved and published in
between as listed-but-unpinned, and the sweep deleted a fresh output mid-build — the build's
read-back then failed closed as `ambiguous_commit.lifecycle.rewrite_publication_orphan`
(flush: `flush_publication_orphan`), the #3353/#3720 flake. `ReclaimPins` carries the
in-flight component unresolved and `table_object_retention_request` — the one request
builder every mark site uses (background and inline sweeps, retention mark, inline
`Reclaim`, close sweep, footprint audit) — resolves it only after its listing.
**Audit**: in `table_object_retention_request` (`lifecycle/durable/maintenance.rs`),
`pins.resolve_after_listing()` must follow `list_inventory()`, and no mark site may call
`with_pinned_objects` on its own. Tests: the truth table
`a_reserved_build_output_survives_the_sweep_whenever_it_lands` (both sweep entry points;
the `ReservedDuringMark` row lands a reserve-then-publish between the mark's start and its
listing via `inventory_listing_seam`) and the call site
`a_compaction_publishing_during_the_sweep_mark_installs_its_output` (a real L0→L1 build
inside the mark keeps its output and installs `Completed`).

### DUR-017: Recovery memory is bounded — streamed reads, flushed installs

Recovery must never materialize the unreclaimed WAL tail: the decoded-record
working set was O(tail) three times over (service read, recovery copy,
carried replay package) and the kernel OOM killer was the backstop for a
large-tail reopen (#3319's 18 GiB field case; #2567 path D).
`WalService::visit_records_after` is the ONLY replay read path: chunked
ranged reads, incremental decode, records visited and dropped. Its contract
is byte-equivalence with the materializing read — same records, same order,
same watermark filter, same truncation facts — and both recovery passes
(recover_wal's fence/attestation scan and bootstrap's fused validate+replay)
consume it. The contiguity fence and the #2690 attestation input are
computed incrementally and must equal their whole-tail formulations
(attestation sees only the replayed max under the fence).

The INSTALLED state is bounded too (S3b): replay's appends rotate at the
budget-derived threshold, and the streamed replay pre-rotates at HALF that
threshold (so every sealed table's flush artifact fits its own
generated-artifact budget — the #2541 tension) and drains the frozen
backlog to disk-resident L0 tables immediately
(`flush_replayed_state_if_over_threshold`, `lifecycle/durable/bootstrap.rs`).
Flushed tables are RECORDED in the durable catalog but the manifest publish
is deferred to the post-open machinery (a mid-recovery publish walked the
checkpoint-recovered volatile base and refused — #2855's class; recovery has
built no such base since #3903, and the deferral stands). Both
crash-window legs are sound: live, the sweep's in-memory-reachability
mapping (`object_for_identity`) pins the recorded objects; after a crash,
the unlisted objects are unreferenced sweep fodder and the intact WAL
replays their rows again. Replay flush failures fail the open closed — an
I/O refusal at open time, where the unbounded path OOM-killed.

**Audit**: `recover_wal` and `replay_wal_into_catalog` hold no
`Vec<WalRecord>` of the tail (`LifecycleRecoveredWal` carries the fence and
counts, never records); `visit_records_after` is their only record source.
Equivalence: `visit_records_after_matches_the_materializing_read` and
`visit_records_after_reports_the_same_torn_tail`
(`service/wal/tests/read.rs`). Transient bound:
`recovery_transient_stays_within_a_small_multiple_of_the_wal_tail`; the
full envelope (budget + documented allowance, and budgeted materially below
unbudgeted): `budgeted_recovery_peak_stays_within_the_budget_envelope`,
whose budgeted phase also proves read-back completeness and post-recovery
operability (write + close over the replay-flushed tables) — both in
`crates/engine/tests/recovery_budget.rs` (the retired `pin_2567_*`'s
replacement). Fence enforcement:
`bootstrap_replay_honors_the_contiguity_ceiling`; fence-aware attestation:
`strict_recovery_refuses_attested_commits_hidden_in_the_orphaned_tail`
(`lifecycle/tests/recovery.rs`).

Since 1.2.6 the envelope also holds for the checkpoint path itself: the
checkpoint delta is capped (`checkpoint_delta_cap_decision`; an over-cap delta
defers as `DeferredDeltaExceedsCap` and flushes first), and a clean close
flushes any branch whose unflushed delta reaches `CLOSE_FLUSH_MIN_DELTA_BYTES`
before its checkpoint (#3625), so no snapshot a close writes decodes to more
than the cap. `recovery_budget.rs`'s seeding phase exits without `close()` on
purpose: a large WAL tail is the crash scenario the envelope bounds, and a clean
close would checkpoint it away.

The retained timeline does not count toward that cap (#3643). It lives in sealed
segment objects of at most 65,536 entries (`TIMELINE_CHUNK_ENTRIES`), each
decoded on its own at recovery; the snapshot carries only bounded references
(kind 5). Every durable decode on the recovery path is therefore bounded per
object, and a database whose retained history alone exceeds the cap still
checkpoints (the pre-1.2.6 kind-3 section counted toward it, so past about
2.8 M retained commits every checkpoint deferred forever). The in-memory index
stays proportional to the retained commits, as it always was.
**Audit (#3643)**: `api_timeline_history_above_the_payload_cap_still_checkpoints`
(`api/tests/maintenance.rs`); `segment_decode_rejects_each_header_defect` and
the `TIMELINE_CHUNK_ENTRIES` bound in `format/timeline_segment.rs`.

### DUR-018: Covered WAL is released — a fully-covered active segment seals at truncation

Retained WAL whose every record sits at or below the retention watermark is
reclaimable debt, and the truncation pass must be ABLE to release it: before
#3494, `delete_covered_segments`' active-id protection plus the size-based
rotation threshold (64 MiB cap) meant a database whose WAL never crossed the
threshold retained it FOREVER — a 2.53 MB dataset written four times held
111 MB with no reclaim path, while the flush-chained truncation task ran
after every flush and deleted nothing. Both truncation entry points now
seal a fully-covered active segment first (`rotate_active_segment_for_reclaim`,
reusing `rotate_segment`'s #2690 ordering — bytes durable, commit watermark
published, then the pointer advances), on the LOCK in both paths: the sync
runner before its delete pass, the background start before the retention
clone (rotation mutates writer state and must never run off-lock; the sealed
segment is immutable, exactly what the off-lock delete pass touches). The
converse is absolute: an active segment holding ANY commit above the proof's
watermark is the only copy of that data and is never sealed away by reclaim.
Truncation failures surface TYPED: a failed segment delete is a Failed
outcome with a source error; a failed best-effort sidecar delete stays
Completed but carries the source (never a silent absorb). The delete pass
trims a strict oldest-first PREFIX (#3697): it stops at the first segment it
does not remove (uncovered, or its delete failed) and protects everything
above it unread, so a failure — or a vacuously covered empty segment above an
uncovered one — can never open the interior hole the #2690 inventory check
reads as segment loss. A later pass resumes from the lowest remaining segment.
Pins: `delete_failure_stops_the_pass_so_no_interior_hole_opens`,
`uncovered_segment_stops_the_pass_before_a_vacuously_covered_empty_one`
(`service/wal/tests/fault_windows.rs`),
`checkpoint_truncation_delete_failure_leaves_a_strictly_reopenable_log`
(`lifecycle/tests/checkpoint/remaining.rs`).

This entry establishes the reclaim MECHANISM (seal a covered active segment so
the existing truncation delete pass can free it) and its safety envelope. What
DRIVES reclaim is the space-reclamation contract, DUR-019 (1.2.6): a clean close
checkpoints every branch and truncates the WAL behind the snapshot, and the
open, operation and idle phases each have their own reclaim trigger. Earlier
prototype triggers each surfaced a hazard (a boot-time flush pruned pre-fork
as-of history and masked a recovery-scan fault; an unbounded checkpoint-driven
trigger regressed the DUR-017 envelope), and two invariants still bound every
trigger. First, `open` itself reclaims nothing: it only ARMS a reclaim-only wake
that the worker (or the inline executor's next progress wait) runs, and that
wake admits only the reclaim tier until the first commit. The clean-close flush
and checkpoint are operation-time work: they run inside `close`, after the
writers stopped, never inside `open`. Second, no trigger may create recovery
state whose decode is unbounded under a small budget: the checkpoint delta is
capped and flushed first (slice 6), and the close flushes any large delta into
tables before snapshotting (#3625). The safety oracle for the first is
`aggressive_reclaim_preserves_pre_fork_as_of_across_reopens` (reclaim on every
commit must still resolve a pre-fork as-of read); for the second, the
`recovery_budget` envelope tests (`crates/engine/tests/recovery_budget.rs`).

**Audit**: `active_segment_is_reclaimable` requires records present AND
`max_commit <= covered_through`; both `run_next_wal_truncation_maintenance`
and `start_next_background_wal_truncation_maintenance` call
`rotate_active_segment_for_reclaim` with the validated proof's watermark
(`lifecycle/durable/maintenance.rs`). Tests
(`lifecycle/tests/commit_hardening.rs`):
`wal_truncation_reclaims_a_covered_active_segment`,
`wal_truncation_leaves_an_uncovered_active_tail_in_place`,
`background_wal_truncation_start_rotates_a_covered_active_segment`,
`covered_wal_is_reclaimed_as_flushes_advance_the_watermark` (convergence once a
flush advances the watermark — the safe reclaim path), and the time-travel
safety guard `aggressive_reclaim_preserves_pre_fork_as_of_across_reopens`
(`api/tests/fork_reopen.rs`: reclaim must never prune as-of history — an
earlier boot-time reclaim variant did, and this pins that it cannot recur),
`active_segment_reclaim_eligibility_is_watermark_gated`; typed surfacing:
the compound-fault harness's maintenance sweep
(`maintenance_publish_faults_surface_typed_and_resume`).

### DUR-019: Space reclamation runs at every session boundary

Every reclaim family (table objects, quarantine, checkpoint snapshots, WAL) has a
trigger in every phase of a database's life, and nothing a session owes is lost at
a session boundary (the 952 MB field report, #3492 round 2, was reclaim cancelled
at close and never woken at open). The proofs are unchanged (COW-001, ARCH-005,
ARCH-009, CMP-004, MVCC-009, DUR-016); this contract fixes WHEN they run.

The snapshot family has two object kinds since #3643: snapshots and the sealed
timeline segments they reference. A snapshot prune reclaims both under one
proof. `Superseded` deletes a segment only when the manifest-live snapshot does
not reference it AND it was sealed below the live id; a checkpoint in flight
seals under a higher id and re-uses only segments the live snapshot references,
so nothing live or in flight is ever a candidate. `ReconcileToAttested` deletes
every unreferenced segment; it runs only where no publish is in flight.
Newest-N (`RetainNewest`) deletes none. The footprint reports segments as
their own facts (`timeline_segment_*`, included in the total), superseded
exactly when the next `Superseded` prune would delete them; the whole-database
simulation's oracle and the engine ratchet both require none superseded.

Directories are reclaimed with the objects they held (#3692). Segments nest
one directory per checkpoint (`timeline/<sealing id>/`), and 1.2.6 left every
emptied one behind: 4 KiB each on ext4, unbounded, invisible to the byte
ledger. The local-fs delete now `rmdir`s the directories an unlink empties,
deepest first, never a family root (`timeline/`, `tables/`, ...) or the
database root; `rmdir` refuses a non-empty directory, so nothing holding an
object or a publish's temp file is ever removed, and a removal failure never
fails the delete. The removal is garbage collection, not a durability
commitment: the unlink is fsynced first and a forgotten `rmdir` resurrects only
an empty directory, so no parent fsync follows it. Object creation re-creates a
parent a concurrent prune removed and retries (bounded). The open
`ReconcileToAttested` prune also sweeps the timeline family's empty directories
(`remove_empty_dirs_under`), which reclaims a 1.2.6 database's leftovers on the
wake, never inline in `open`. No object name or durable format changes.

Every destructive reclaim acts only on a database manifest **confirmed durable**
in the current session (#3671): a manifest replacement can be visible while its
directory sync failed, and a crash may then restore the previous manifest, so
both checkpoints remain recovery states until one is confirmed. The
`ManifestDurabilityGate` confirms by a durable re-publish of the manifest's
bytes (or records a `Completed` checkpoint's own publish); an unconfirmed
manifest yields an incomplete proof (`manifest_durability`), so no snapshot,
timeline segment or WAL object is deleted on its word. Audit: every snapshot
prune and WAL truncation must obtain its manifest from `confirmed_manifest()`,
never from `manifest().load_*` directly.

- **Open** (reopened databases only): bootstrap queues the table-object mark, a
  `ReconcileToAttested` snapshot prune (every snapshot but the attested one), and
  a quarantine purge whenever the recovered quarantine inventory is non-empty
  (#3626). `open` arms ONE reclaim-only wake and runs no reclaim inline (DUR-018).
  It does remove the table manifests recovery skipped as dead, after a durable
  branch-catalog re-publish, before it queues the mark (#3834, COW-001). That is
  a manifest removal, not a table-object delete: the objects still go through
  mark, sweep and purge.
  The wake admits only the reclaim tier until the first commit.
- **Operation**: every completed checkpoint chains a `Superseded` snapshot prune
  (never an id at or above the live one) and its WAL truncation. The low tier is
  serviced by suspected debt (`should_service_low_tier`), not a fixed ratio, so a
  write firehose cannot starve reclaim. Every checkpoint's delta is capped
  (DUR-017).
- **Idle**: while reclaim is owed, one delayed low-tier wake arms after the
  writer goes quiet (`quiescence_should_arm`). It also re-runs a sweep a held
  reader deferred. It fires once per quiet period and is cancelled at close or drop.
  When a sweep deferred on a held reader, the release of the last retired view
  re-arms it (`ViewReleaseSignal`, #3645), so a reader released after the quiet
  period's wake still gets its debt reclaimed without another write; the waker
  only schedules the debounced wake, never a drain inline.
- **Clean close**: the close stops the background workers and joins them,
  with no deadline (DUR-022). A task already running goes on through its
  publish, and none starts after, so every publish has recorded before the
  close takes the runtime lock. A worker that panics after the close starts
  fails the close (`failed_precondition.storage_api.maintenance`) and leaves
  the runtime open; a second close goes ahead. A task still claimed after the
  join was not left by a running worker: an error path that never finished it
  (#3929) or a worker panic left it, before this close or before a close that
  failed on the panic. The close drain runs it through the close runner
  (`drain_active_for_close`), which holds only the initial branch. A
  compaction (#3678) and a materialization (#3928) defer there: another
  branch's task was refused and failed every close attempt, and on the
  initial branch either would install tables in memory that no catalog entry
  or table manifest records
  (`close_defers_an_in_flight_compaction_instead_of_running_it_inline`,
  `close_defers_an_in_flight_materialization_instead_of_running_it_inline`).
  The flush arm still runs inline against the initial branch whatever branch
  its task names (#3931).
  Then a bounded reclaim drive runs mark,
  sweep and purge (`ReclaimBudget`, default 500 ms; reclaim-kind tasks are
  drain-before-close via `close_policy_for_kind`). Its mark pins every table a
  current view names, taken once in `finish_close`, so a view an install left
  stale keeps the tables it replaced until the next open (#3922,
  `test_a_deleted_fork_sources_tables_leave_at_the_close_once_its_child_materializes`). Next, any branch whose
  unflushed delta reaches 64 KiB is flushed into tables (#3625). Then any
  branch holding a catalogued table that its confirmed manifest does not list
  — a background flush whose publish deferred on a busy slot, then was
  canceled at close — has its table manifest published under the per-branch
  slot, so the checkpoint skips that table's rows instead of copying them
  (#3741). The workers are joined by then, so no slot is held. Then one
  checkpoint covers every branch, truncates the WAL behind it and prunes the
  snapshot it superseded. A checkpoint that still defers on the delta cap
  (DUR-017) flushes every branch holding a row and retries exactly once with
  the same request; a delta no flush can shrink defers and leaves the WAL for
  the next open (#3614). Multi-branch checkpoints are sound because recovery
  handles an orphaned delta per branch (DUR-010, slice 12).
- **Crash**: nothing runs; the next open settles the debt.
- **Drop without close**: no close drain runs. The drop cancels queued work and waits for
  the task already running (DUR-022); the next open settles the rest.

The observable half is part of the contract: the storage diagnostics (Live and
Audit tiers) are the one canonical source for `Database::storage_footprint` and
`strata admin storage`. The ledger's byte total counts only bytes that left the
disk (purge, snapshot prune, WAL truncation; `family_frees_disk`, #3619), and
every reclaim pass reports what it freed (#3622).

**Audit**: Truth tables — `close_policy_for_kind_truth_table`,
`close_reclaim_should_continue_truth_table`, `close_checkpoint_decision_truth_table`,
`close_flushes_branch_truth_table`, `close_checkpoint_retries_after_truth_table`,
`close_publishes_branch_manifest_truth_table`, `quiescence_should_arm_truth_table`,
`should_service_low_tier_truth_table`, `reopen_owes_quarantine_purge_truth_table`,
`family_frees_disk_truth_table`, `reclaim_waits_on_reader_truth_table`,
`round_asks_idle_wake_truth_table`, `timeline_segment_is_dead_truth_table`,
`timeline_segment_prune_mode_truth_table`, `timeline_prune_sweeps_empty_dirs_truth_table`,
`dir_is_prunable_truth_table`, `prunable_ancestors_truth_table`,
`ancestor_removal_step_truth_table`, `should_retry_object_creation_truth_table`
(`backend/local_fs.rs`, with the delete/race call-site tests beside them). Call sites (`crates/storage/src/api/tests/maintenance.rs`):
`api_close_reclaim_is_bounded_by_the_budget`,
`api_close_reclaim_truncates_the_wal_behind_the_close_checkpoint`,
`api_close_flushes_a_large_delta_into_tables_before_its_checkpoint`,
`api_close_keeps_a_small_delta_in_the_snapshot`,
`close_checkpoint_over_the_delta_cap_flushes_and_retries_once`,
`close_checkpoint_over_the_cap_after_the_retry_leaves_the_wal_for_the_next_session`,
`close_publishes_a_table_manifest_that_never_landed_before_its_checkpoint` and
`close_publishes_no_table_manifest_when_every_table_is_confirmed`
(`crates/storage/src/lifecycle/tests/close_checkpoint.rs`),
`api_close_waits_for_an_in_flight_manifest_publish_before_its_checkpoint`,
`api_close_reports_a_panic_in_the_publish_it_waits_for` (with DUR-022's tests),
`api_read_only_reopen_reclaims_deterministically`,
`api_open_reclaims_nothing_inline_without_a_worker`,
`api_reopen_reconciles_snapshots_to_the_attested_id`,
`api_reopen_purges_quarantine_a_prior_session_left_unpurged`,
`api_idle_wake_retries_a_reader_deferred_sweep_without_any_commit`,
`api_reader_release_after_the_idle_retry_rearms_reclaim`,
`api_reader_release_with_nothing_owed_arms_no_wake`,
`api_close_cancels_an_armed_idle_wake`,
`api_reopen_reclaims_timeline_segments_no_snapshot_references`,
`api_a_reused_timeline_segment_survives_the_superseded_prune`,
`api_clean_close_loop_leaves_no_empty_directories`,
`api_reopen_reconcile_sweeps_leftover_empty_timeline_dirs`. Engine:
`clean_close_checkpoints_every_branch_and_truncates_the_wal`,
`clean_close_then_reopen_replays_nothing`,
`two_user_branches_with_durable_bases_checkpoint_and_reclaim_wal`,
`put_close_loop_leaves_no_empty_timeline_directories`. Oracles: the
whole-database simulation's footprint audits and their sabotage twins
(`sabotage_unreclaimed_debt_is_caught`, `sabotage_superseded_snapshot_is_caught`,
`sabotage_unreferenced_timeline_segment_is_caught`), and
the per-PR footprint ratchet (`crates/engine/tests/storage_footprint_ratchet.rs`: per
primitive, clean at every reopen and under a named total/logical ceiling). A regression
of any reclaim family must fail the ratchet or the simulation, never only a unit test.
The publish slots (#3747) rely on two rules. Every publish-slot claim happens under
the runtime lock, so a slot seen held from outside it is always an off-lock persist in
flight. And every holder except the off-lock manifest persist releases its slot within
the same lock hold. A third rule (#3836, NAME-005) keeps manifests from
overwriting each other: every writer or remover of a branch's table manifest holds
that branch's slot. The off-lock persist writes by branch id, so an unslotted writer
can land under it, or the persist over it.
- A fork claims the destination's slot before it changes anything, and holds it
  through the stale-manifest removal and the child's manifest publish
  (`claim_fork_destination_publish_slot`). A deleted generation's persist still in
  flight for the reused id would otherwise land over the new child's manifest. Recovery
  would then serve the dead generation's tables as the child's, because fork children
  are exempt from the #2830 fence. While the slot is held, the fork refuses as a
  transient state (`BranchNotWritable`).
- A fork also claims its source's slot before it flushes the source, and holds it until it
  returns (`prepare_fork_source`, #3475), so no background publish of the source lands between
  the source's manifest and the child's. A held source slot refuses the fork with
  `BranchBusyOffLock`, which the storage API waits out.
- A delete holds the slot for its manifest removal (#3834). A source delete no longer
  publishes its children's manifests (#3835's fix, removed by #3475, whose fork publishes
  the child's manifest or fails).
- The close drain's flush claims its branch's slot before it changes anything, and
  defers while the slot is busy, as a foreground flush does (#3848). The close has
  joined every worker before its drain runs, so the slot is free then (DUR-022).
- Exceptions:
  - The open's removal of dead manifests (`remove_dead_table_manifests`) is exclusive by
    construction: the open builds a fresh slot set before any worker exists.
  - The testkit-only rewrite hook `compact_branch_tables` publishes without it.
  - `materialize_inherited_layer` publishes without claiming it: its production caller, the
    fork's `materialize_fork_source_to_fit` (#3917), already holds the source's slot
    (`prepare_fork_source`), and its other callers are test hooks.

Audit every `try_acquire_branch_publish_guard` call site
(`lifecycle/durable/maintenance.rs`, `lifecycle/durable/close.rs`,
`lifecycle/durable/bootstrap.rs`, `lifecycle/durable/fork.rs`), and the close drain's `BranchPublishSlots::try_acquire`
(`lifecycle/durable/close.rs`): each must run on the locked runtime, and its guard
must drop before the lock is released, save the one span from `begin_off_lock_publish`
to `finish_publish_phase`. Check that no table-manifest write or remove happens without
its branch's slot, outside the exceptions above. A claim made off the lock would break
the rule that a slot seen held from outside the lock is a persist in flight; a holder
that kept a slot across any other off-lock step would make every other publish for its
branch defer for as long. Tests: `test_a_refork_waits_out_a_dead_generations_manifest_publish`
(`api/tests/branch.rs`) and
`test_a_close_flush_defers_while_an_older_manifest_publish_is_in_flight`
(`lifecycle/tests/close_checkpoint.rs`).

### DUR-020: A recovered timeline is complete only from sources that cover its rows

Recovery may mark a branch's retained-timeline index complete only from sources that cover
every surviving row it speaks for (`recovery-contract.md` R2, decision D2-A). The index
records the source that proved it (`TimelineProvenance`):
- `Birth`: created in process.
- `CheckpointGroup { through }`: a checkpoint's group, which covers only commits at or below
  its watermark.
- `ParentChain`: seeded from the parent at the fork version, where the parent's index proves
  its own history.
- `OwnRows`: the branch's rows, its own and those its inherited layers serve up to each
  layer's fork version (#3790), which hold its whole history.
- `LegacyRows`: a scan of the legacy timeline-row space, which W3.1c stopped writing, so it
  proves no history since.
- `UnverifiedFork` (#3766): a fork child's index that nothing shows to hold the history it
  inherited. It was seeded from a parent chain that does not prove its own, or it is a
  layer-less child's checkpoint group that recovery could not check against the parent
  chain. Its entries still serve reads.

After WAL replay:
- **Every parentless branch** completes from its own rows above `rows_fill_floor` (the group's
  watermark, else zero). A flush can make commits durable below `replay_start` and above the
  group, and a lossy crash can shed a commit from the WAL while its table survives (#3798).
- **Then each fork child settles once its parent has** (#3766): a parentless parent after the
  step above, a forked parent once it settled. A parent that settled without completing offers
  no chain. Provenance is not durable, so every child
  is checked, including one a checkpoint group or a replayed fork already completed; that
  group may have been saved while the child lacked its inherited history.
  - A child nothing completed seeds from the parent chain, then fills from its own rows.
  - A completed child fills from its own rows above its group's watermark, then takes in the
    parent-chain entries it lacks (`adopt_parent_chain`). A chain that contradicts a held
    entry leaves it `UnverifiedFork`.
  - Either way it is `ParentChain` only if the parent's index proves its own history
    (`parent_chain_provenance`), and it settles before any child of its own. A fork can copy
    pre-fork rows into the child's own table, and that table can outlive the parent's copy.
  - A fork at version zero inherits no history, so it proves its own whatever its parent.
  - The parent link names a branch id, not a generation. A parent generation created after
    the child (`created_at`) is not its source and offers no chain. A generation re-created at
    the same creation point is not caught; the full fence needs the source generation recorded
    in the link.
- **A child does not seed from a parent chain that may not cover its inherited layers**
  (`parent_chain_covers_inherited`). Two things can leave it short:
  - a lossy crash can roll the parent back past the fork while the child's manifest keeps the
    layer, so the parent's tip falls below `inherited_max_commit_version`;
  - pruning after the fork can leave the parent's timeline sparse between its group's
    watermark and its floor, while the child's floor is lower.

  Such a child completes without a chain (below). Each child is settled once, so a child
  whose own rows refuse the fill is not re-seeded, and a chain of n forks completes within n
  passes. Settling relabels a forked parent, so the guard reads the watermark its checkpoint
  group proved before any child settled.
- **A child no parent chain covers** (`complete_fork_child_without_chain`) settles that way
  when its parent offers no chain, or a chain that does not prove its own history. A child
  whose parent is gone (deleted) settles that way in the
  same passes, so its own children settle on it. The remainder takes a child whose parent
  never settles. A child nothing completed first takes a legacy scan.
  - **With inherited layers** it completes from all its rows: its own from version zero, and
    each inherited layer's up to its fork version (`commit_timestamps`, #3790). Every commit
    writes a row, so they hold its whole history, and it ends `OwnRows`. It reads every table
    it can see, which costs open time for such children until they materialize (#3816). The
    rows are authoritative: one that contradicts a held entry, such as a stamp copied from a
    parent whose rows refute it, leaves the index unproven. If a table cannot be read, the
    child completes from its own rows alone and ends `UnverifiedFork`, so reads of its own
    commits still resolve (R7).
  - **Layer-less**, one nothing completed fills from all its own rows, which hold its whole
    history. One a checkpoint group completed fills above the group's watermark and ends
    `UnverifiedFork` unless it forked at version zero: its group may have been saved before
    its copied rows reached its index, and proving it would mean reading all its tables at
    every open.
  - A settled child a contradiction left unproven stays so.

A miss before everything a timeline holds names the branch's first commit
(`timeline_proves_branch_birth`, `api/runtime/data.rs`) only when no retained-history floor is
published and the index proves the branch's history (`provenance_proves_history`): a complete
index does unless it is `UnverifiedFork`, and an unproven one leaves lookups to a rebuild from
the branch's rows, own and inherited, which holds it (#3790). Otherwise the miss keeps the
retryable retention refusal (#3766). The label is fixed when the index is built: an
`UnverifiedFork` index stays so after its layers materialize, because it still lacks their
history, until a recovery checks it against the parent chain.

A legacy-row scan is never a completion source for a parentless branch. A row that contradicts
a held entry leaves the index unproven, and reads then resolve from the rows (R1); the
remainder never re-completes a parentless branch. An index replay flagged as inconsistent
hides its provenance, so its fill reads every own row.

If the fill cannot read a table, the index withdraws its claim (`mark_unproven`) and the
open goes ahead: a release open reads no table rows otherwise (degrade on loss, R7).

The fill is bounded: owned tables whose commits all sit at or below the floor are not read.
After a clean close whose checkpoint ran, a reopen reads no table rows. When checkpoints are
deferred, or after a crash, every own table holding a commit above the floor is read. A fork
child with inherited layers that no parent chain covers also reads every table it can see, own
and inherited, at every open until it materializes (#3790, #3816). That covers a child whose
parent was deleted (its descendants then settle on its chain), a parent whose index is
unproven, and a parent the coverage guard refuses, as after pruning past the child's floor.

The premise is that a checkpoint group covers every commit of its branch at or below its
watermark. A group a binary without this fix saved can violate it: that binary's reopen marked
a timeline complete without commits a flushed table held, and a later checkpoint saved it with
a watermark at or above them. Those commits stay off the timeline. An exact read at one is
refused, and a read by time inside their window answers from the commit before them. This is
not repaired (#3814). Nothing durable records which binary wrote a group, so recovery cannot
tell such a group from a correct one without reading every own row at every open. A
checkpoint marker that would let a fixed binary fill such a branch once needs a format change
(#3876).

Rows carry no wall-clock instant, so a commit recovered from rows is undated. An undated
commit after the first dated one bounds the running max of every boundary at or past it, and
nothing bounds its instant, because the clock may have stepped back. So a wall-clock search
that reaches one refuses with `CommitTimelineEdge::UndatedHistory`, whatever dated commits
follow. A target past the tip refuses the same way, not as after-latest, because the undated
commit may lie after it. Only boundaries before the first such commit resolve. Logical-timestamp and version
reads are unaffected.

**Audit**: In `complete_branch_timelines_after_replay` (`lifecycle/durable/bootstrap.rs`),
verify that parentless branches run `complete_branch_timeline_from_rows`
(`lifecycle/recovery.rs`) before `seed_forked_branch_timelines_from_parents`. Verify that a
fork child settles only once its parent is parentless or settled
(`settle_fork_child_timeline`), that it fills from its own rows right after it is seeded, or
first when it was already complete, and that a complete child gains `ParentChain` only through
`adopt_parent_chain` with a parent chain that passed `parent_chain_covers_inherited`, fed the
parent's pre-settle watermark and both creation points. Verify that a child no chain covers
completes through `complete_fork_child_without_chain`, which reads its inherited layers'
rows only when it has some, capped at each layer's fork version
(`BranchReadView::inherited_commit_timestamps`), and that the read-time rebuild
(`timeline_view_from_read_view`) reads the same rows. Verify that the remainder runs only
for children that never settled, and that the legacy scan (`ensure_branch_timeline_complete`)
runs only for a child nothing completed. Verify that nothing before WAL replay completes a
parentless branch from a legacy timeline-row scan, that every `seed_from_scan` caller names
its true source (a seed from a parent chain through `parent_chain_provenance`), and that
`seed_branch_timeline_from_groups` passes the checkpoint watermark. Verify that `own_commit_timestamps_above` (`branch/read.rs`) skips only tables
whose commit range lies at or below the floor.

Truth tables: `rows_fill_floor_truth_table`, `merge_row_facts_truth_table`, the
`complete_from_rows_*` tests, `complete_from_all_rows_names_the_rows_or_leaves_a_contradiction_unproven`,
`provenance_proves_history_truth_table`, `parent_chain_provenance_truth_table`,
`adopt_parent_chain_takes_in_missing_history_or_marks_the_index_unverified` and
`wall_clock_refuses_every_target_whose_search_reaches_an_undated_entry` (`timeline_index.rs`);
`parent_chain_covers_inherited_truth_table` (`lifecycle/durable/bootstrap.rs`);
`branch_read_view_own_commit_timestamps_above_keep_only_commits_above_the_floor`,
`branch_read_view_commit_timestamps_take_each_inherited_layer_up_to_its_fork` and
`inherited_max_commit_version_caps_straddle_layers_at_their_fork` (`branch/tests/read_view.rs`).

End to end (`api/tests/read.rs`):
- `test_a_crash_after_a_queued_flush_keeps_commits_above_the_checkpoint_on_the_timeline`
- `test_a_crash_after_a_queued_flush_keeps_uncheckpointed_history_on_the_timeline`
- `test_a_wall_clock_read_among_commits_recovered_from_rows_refuses`

Fork children (#3766, #3790):
- recovery's settling and remainder, at the catalog (`lifecycle/tests/branch_lifecycle/fork.rs`):
  - `test_recovery_checks_each_fork_child_against_its_parent`;
  - `test_recovery_completes_the_children_of_a_deleted_parent_from_their_rows`;
  - `test_recovery_completes_the_children_of_an_unproven_parent_from_their_rows`;
  - `test_recovery_completes_a_copy_on_write_child_of_an_unverified_parent_from_its_rows`;
  - `test_recovery_seeds_a_child_from_a_pruned_parent_its_group_still_proves`;
  - `test_recovery_checks_a_fork_child_only_against_its_source_generation`;
  - `test_recovery_keeps_an_empty_fork_of_a_deleted_parent_proven`;
- end to end (`api/tests/branch.rs`):
  `test_a_fork_child_rebuilt_from_its_rows_reads_its_inherited_history`,
  `test_a_fork_child_missing_its_inherited_history_never_names_its_first_commit`,
  `test_recovery_restores_inherited_history_a_checkpoint_saved_without_it`, and
  `a_fork_child_of_a_deleted_parent_reopens_with_a_complete_timeline`;
- direction controls: `a_fork_child_names_its_first_commit_only_from_a_timeline_that_covers_its_birth`
  (`api/tests/branch.rs`), plus `fork_resolves_pre_fork_as_of_across_reopens` and
  `a_grandfork_listed_before_its_parent_resolves_pre_fork_as_of_after_a_crash`
  (`api/tests/fork_reopen.rs`).

The whole-DB simulation contracts in `testkit/simulation/whole_db/recovery_pins.rs` are the
volume lane: `flushed_commits_stay_on_a_single_branch_timeline_across_a_crash`,
`a_lossy_crash_keeps_a_flushed_branch_on_its_timeline`,
`a_fork_child_reads_inherited_history_by_time_after_a_crash`,
`a_fork_child_reads_its_own_copy_of_history_its_parent_lost` and
`a_fork_child_of_a_deleted_parent_reads_inherited_history_after_a_reopen`.

### DUR-021: A published flush watermark is one recovery accepts

Publishing a flush watermark moves recovery's replay start up to it and lets the WAL below the
retention watermark go. So after a crash, the open check (`validate_flush_watermark_is_recoverable`)
must accept every watermark the publish proof accepted. The publish proof
(`LifecycleTableManifestFlushCoverageProof`) is pinned to the current table manifest's sequence
and bounded by that manifest's `covered_max`. It refuses while the memtable holds a row at or
below the candidate, and it needs a row for every version above the retention watermark and at
or above its floor. The open check covers every version above the trusted checkpoint watermark
and at or above the recovered table manifest's floor (CMP-002, #3804). In release it checks that
the tables' commit ranges cover that interval, and the debug oracle checks each version. One
exception: when a recorded snapshot is lost (a lossy open), the open drops the floor, since rows
below it may have lived only in that snapshot. A watermark that relied on the floor is then
rejected, and the lossy fallback replays the log from the start.

The publish floor is therefore never above the floor of any manifest recovery could load. It is
the lower of the branch's live floor and the floor its own manifest records, and there is none
when either is absent (`publish_proof_retained_floor`, #3829). The live floor can run ahead of
the durable one: a compaction raises it in memory before its manifest publishes, and a failed
publish (manifest debt) or a busy publish slot leaves it there. A version below the live floor
with no row on the branch would then be exempt at publish and demanded at open, and the open
would fail. Pruned commits are not the only such versions: versions are database-global, so a
deleted branch's commit or a burned version leaves one too. Within a process, a manifest floor
with no live floor can only be the `max_commit_version` fallback, which no prune backs, so it
exempts nothing. After a reopen, recovery restores the manifest's floor as the live floor.
When a lossy crash shed every commit at or above that floor, recovery resumes the version clock
one below it, so the next commit fills the floor version and the proof finds no gap there
(MVCC-008, #3806).

The proof reads its rows from the branch's in-memory layout, not the manifest's tables. That
relies on each manifest being built from the whole layout and on the manifest's `covered_max`
bounding the candidate.

**Audit**: Find every builder of `LifecycleTableManifestFlushCoverageProof`
(`from_branch_manifest_with_floor`, `from_durable_snapshot` in `lifecycle/checkpoint.rs`) and
confirm the floor it records comes from `publish_proof_retained_floor` over the live floor and
the proof's own manifest. The off-lock path captures the live floor under the lock with the
layout (`capture_flush_watermark_coverage_inputs`). Confirm that `table_manifest_covers_flush_watermark`
(`lifecycle/recovery.rs`) exempts only below the recovered manifest's floor. Tests:
`test_flush_watermark_exempts_only_what_the_durable_floor_exempts` (a deleted fork's version
under a live floor the manifest does not record, on both scheduling paths, then a crash and
reopen), `test_flush_watermark_advances_past_a_deleted_branchs_version_below_the_floor` (the
same kind of version below a floor both sides record),
`test_pruning_does_not_stall_the_flush_watermark`, `publish_proof_retained_floor_truth_table`
and `table_manifest_flush_proof_needs_no_row_below_the_retained_floor`.

### DUR-022: When a clean close or a drop returns, no runtime thread touches the directory

A clean close (`StorageRuntime::close`) and a drop of the runtime each return only once every
background worker of the runtime has finished and been joined. From then on no thread of that
runtime reads or writes the database directory, and the writer lock is free. A reopen in the
same process neither waits for the lock nor races a late write. Before this held, a build that
outlived the old 250 ms shutdown published after the close returned (#3753), a persist the
close stopped waiting for landed over the next session's manifest (#3869), and a dropped
runtime's detached worker kept the writer lock until its task ended (#3694).

The close gets there in three steps:
- It sets the controller's cancel flag. A drain round that starts after it does nothing, and a
  running round starts no task once it sees the flag (`drain_durable_background_round`). A
  task already started runs through its publish: stopping one part-way is not safe.
- It joins the workers with no deadline (`shutdown_background(None)`). Each task that finishes
  wakes the wait. A wait that passes 30 s logs one warning and goes on waiting; that timed
  wake is never load-bearing (DUR-006).
- Only then does it take the runtime lock, so no table-manifest publish is in flight and none
  can start: no publish slot is held (DUR-019).

That last step rests on one premise: every off-lock table-manifest persist runs on a background
worker. In production `begin_publish_phase` is called only from `drain_durable_background_round`.
An off-lock persist started on any other thread would not be joined, and could land after the
close returns or over the next session's manifest (#3869).

A drop (`RuntimeSlot::drop`) takes the first two steps, then drops the runtime on the dropping
thread, which releases the writer lock. It takes no checkpoint and runs no close drain: the
next open recovers from the WAL (ACID-005). In production nothing outside the joined workers
keeps a dropped runtime alive. The background drain function holds the runtime weakly, so the
idle-wake timer, which holds that function while it fires, cannot keep the runtime or its lock
past the drop (#3694). A drop has no caller to report a worker panic to.

Waiting with no deadline in both close and drop rests on three more premises:
- **A background task waits on nothing outside its runtime.** It takes only the runtime's own
  locks and does its own I/O: storage runs no engine or caller callback on a worker, and a
  publish slot is try-acquire. A hook that blocked a worker on something the closing or
  dropping thread holds would hang it.
- **A runtime is never owned by one of its own workers or by the idle-wake timer**, so it is
  never dropped there. A drop on a worker would leave that worker unjoined (the scheduler's
  current-worker allowance).
- **Field order releases the writer lock last.** `runtime` is the first field of `RuntimeSlot`,
  so it drops right after the join; in `LifecycleDurableLocalServices`, `wal` (whose drop
  flushes the pending buffer) is declared before `writer_guard`. A field reordered past the
  guard would write after the lock is free.

A worker that panics after the close starts fails the close
(`failed_precondition.storage_api.maintenance`) and leaves the runtime open; a second close
goes ahead. The close reads the workers' panic count before it requests the shutdown, and a
worker records its panic before it finishes, so the join sees every one (#3754).

The cost is latency, and liveness rests on the tasks: a close or a drop waits as long as the
longest task it finds running, and a task that never finishes (a hung fsync) blocks it with only
the warning. That includes a drop while a panic unwinds. A compaction build on a 4 GB database
took up to 16 s (measured 2026-12-29). The idle-wake timer thread is not joined: it holds the
drain function weakly and upgrades it only while it fires, that function holds the runtime
weakly, and after the close or drop the wake is refused.

**Audit**: Check that both arms of `close_with_options` call `shutdown_background(None)`
before they take the runtime lock, and that nothing before that call writes. Check that
`RuntimeSlot::drop` calls `shutdown_background(None)`, and that the background drain function
built in `new_with_background_arc_drain` captures the runtime as a `Weak`. Check the three
premises: no blocking wait in a drain round outside the scheduler and the runtime's own locks,
no strong runtime handle held outside `RuntimeSlot.runtime` and a running round except in test
hooks, and the field order of `RuntimeSlot` and `LifecycleDurableLocalServices`. Check that every
production caller of `begin_publish_phase` runs inside `drain_durable_background_round`. Check that
`drain_durable_background_round` reads the cancel flag before its stale-WAL flush and at the
top of each task, and that `BackgroundScheduler::shutdown` joins every worker when it has no
timeout. Tests: `test_close_returns_only_after_its_background_workers_finish`,
`test_a_persist_in_flight_at_close_never_lands_over_the_next_session`,
`test_a_flush_that_outlasts_the_close_publishes_nothing_after_it_returns`,
`test_a_checkpoint_that_outlasts_the_close_publishes_nothing_after_it_returns`,
`test_a_cancelled_drain_round_starts_no_task`,
`test_a_worker_panic_after_the_close_starts_fails_the_close`,
`test_a_worker_panic_before_the_close_does_not_fail_it`,
`api_close_waits_for_an_in_flight_manifest_publish_before_its_checkpoint` and
`api_close_reports_a_panic_in_the_publish_it_waits_for` (`api/tests/maintenance.rs`),
`test_drop_and_close_return_only_after_a_parked_worker_finishes` and
`test_a_held_drain_handle_does_not_keep_a_dropped_runtime_alive` (`api/tests/background.rs`), `quiescence_wait_should_warn_truth_table` and
`a_shutdown_with_no_deadline_warns_once_and_waits_for_a_slow_task`
(`lifecycle/background.rs`), and `test_a_clean_close_runs_no_flush_queued_before_it`
(`testkit/simulation/whole_db/recovery_pins.rs`).

---

## NAME — Durable Name Invariants

A durable name must be claimed by one writer. Two kinds of name are durable:

- **Table object names** (`tables/<branch>/<level>/<table_id>`). Objects are immutable once
  published (LSM-007), but the NAME can be produced again by a retry, by an orphan of an
  abandoned attempt, or by a deleted generation of the same branch id.
- **Per-branch records**, which are mutable and keyed by branch id. A branch id outlives its
  generations: a delete followed by a create, or a fork into the same id, reuses the key.

This family was added in 2026-12 (#3855) after ten bugs shared that cause: #3805, #3818,
#3823, #3834, #3836, #3837, #3845, #3848, #3851, #3852. Each was fixed at one call site, and
the next review found another site without the check. These entries state the rules once, so
an audit checks each rule everywhere instead of the site that last broke it. Each entry says
whether it holds today and, if not, which open issue breaks it.

NAME-001 to NAME-003 become true by construction once every table object is named per
attempt (#3858): no two attempts then share a name, so nothing is adopted. For the table
manifest, the background publish records its generation and its record checks it (#3837),
and within a session every production manifest writer claims the publish slot or is exclusive
by construction (#3848). Across a same-process reopen this holds after a clean close or a
drop, each of which joins its workers (DUR-022, #3869, #3694). NAME-004 and NAME-006
hold once every manifest write records its generation and recovery fences on it (#3866).
The parent link stays open (#3818, partly #3860). The mechanisms in use until then are
DUR-016 (adoption and the sweep), DUR-019 (publish slots) and COW-001 (dead manifests).

The whole-database simulator checks this family without going through the reclaim mark
(#3856). After every step, reopen and clean close, `testkit/simulation/whole_db/name_audit.rs`
reads the catalog and every table manifest from disk. It fails on a manifest left for a deleted
branch (NAME-006) and on a named object that is missing or the wrong size (NAME-001). After a
clean close it also fails on an object no live manifest names. The adoption tripwire
(`lifecycle::adoption_tripwire`) fails when an adopted object's bytes differ from the ones just
built (NAME-001).

The inline scheduler sweeps in one lock hold, so no action ever meets a staged name there. The
held-sweep profiles (`SimProfile::with_held_sweeps`) run the background sweep's phases one
action at a time: the mark stages its names, then the deletes run, then the fold-back forgets
the names. A sweep is held after every delete, and the `fork_retry` action forks, deletes the
child and forks into the same id again. While a sweep is held, the audit also fails on any
staged name a live manifest references (NAME-002). The re-fork was its first target, through
the fork tables #3845's fix and #3823's guard protected; #3918 deleted those tables, and the
re-fork now publishes only its source's flush.

### NAME-001: A table object name always holds the same bytes

Two attempts that produce one table object name must produce the same bytes. An attempt that
finds its name already taken may adopt the existing object only if that object's bytes equal
the bytes it built. Facts derived from the new build must never be attached to someone else's
bytes.

**Status: VIOLATED for flush (#3852).** (A fork publishes no table of its own since #3918; its
source flush is a flush.)
- **Compaction and materialization: holds.** They adopt through
  `publish_or_load_rewrite_output`, which compares the existing object with the built bytes
  (`require_exact_bytes`) and fails closed on a mismatch.
  - Compaction ids are content-complete (DUR-016, #3469).
  - Materialization ids are positional (`{prefix}-layer-{i}-table-{n}`). The prefix carries a
    fingerprint of the builder config (#3927, LSM-009), so a retry under another codec or block
    size publishes fresh names, and a retry under the same config reuses the earlier names and
    adopts their bytes
    (`test_a_materialization_under_another_codec_does_not_collide_with_an_earlier_sessions_outputs`,
    `test_a_materialization_under_the_same_codec_adopts_an_earlier_sessions_outputs`). The
    prefix still names no generation of the child. A mismatch there fails closed rather than
    adopting. Whether two different contents can otherwise reach one materialization name is
    unchecked.
- **Flush: violated.** It adopts through `publish_or_load_existing` on
  `PreconditionFailed` with no byte check, and take the object's facts from the new build
  (`TableObjectService::facts_for_table`). Its ids omit the builder config (block size,
  compression). So a retry after a reopen with a different block size adopts bytes that do
  not match its facts. The reader's fact check usually catches the mismatch: a flush then
  fails closed, and keeps failing until the sweep reclaims the orphan.

**Audit**: Find every production caller of the table object service's `publish_create` and
`publish_create_prevalidated` (today: `publish_or_load_existing` in `lifecycle/flush.rs` and
`publish_or_load_rewrite_output` in `lifecycle/rewrite_publication.rs`). In each
`PreconditionFailed` arm, verify that one of these holds:
- the existing bytes are compared with the built bytes before any build-derived fact is
  attached to the object; or
- the name folds in every input that decides the bytes.

Tests: `adopted_rewrite_output_with_conflicting_bytes_still_fails_closed` and
`compaction_output_identity_covers_every_byte_affecting_compactor_input`. No test covers
flush or fork (#3852).

### NAME-002: A name the sweep has staged is untouchable until the sweep forgets it

The sweep stages a table object name for deletion, deletes it, and then forgets it
(`forget_swept_table_objects`). Over that whole span, nothing may publish the name, adopt it,
or install a reference to it. Two things go wrong otherwise:
- the sweep deletes an object that a manifest or the table catalog names (#3823, #3845);
- the fold-back forgets an object that was just published again (#3619).

A name this attempt reserved before any mark staged it is safe: DUR-016's in-flight pin keeps
every later mark from staging it. The danger is a name that existed before the attempt, such
as an orphan the sweep has already staged. The attempt can then go wrong in two ways:
- it adopts the object while the stage is deleting it;
- the stage has already deleted it, and the attempt publishes the name afresh just before the
  fold-back forgets it.

**Status: VIOLATED for foreground flushes (#3851).** One site checks `sweep_staged_names`:
`verify_output_objects_not_swept`, at the install of background flush outputs, of a fork's
source flush, and of every rewrite's outputs, foreground included (#2553, #3940). The second
site, `require_fork_table_not_swept` (#3823), went with the fork tables (#3918).

`adopted_output_swept` (#3382) is not a staged-name check. After a read of an adopted object
fails, it probes whether the object is gone, and turns that into the deferred race.

The foreground flush paths have no staged-name check, only that probe. That is
`flush_durable_branch_with_budget` as reached from `flush_frozen_unadmitted`,
`DurableFlushMaintenanceRunner` and the close drain. A foreground flush can adopt a staged
orphan that is still present and install it. The open's replay drain is also a foreground
flush; no sweep runs during an open. DUR-016 holds the lock-ordering these checks rest on.

**Audit**: List every path that publishes or adopts a table object (NAME-003) and every path
that installs a reference to one: a table manifest, the table catalog, or branch state. For
each, find one of these:
- a check against `sweep_staged_names`, made under the runtime lock in the same hold as the
  install; or
- a proof that no stage held the name when the attempt reserved it in the in-flight
  registry, so no later mark can stage it (DUR-016).

Tests: `background_build_sweep_race_defers_instead_of_recording_failure`,
`adopted_flush_output_vanishing_mid_build_is_a_sweep_race_not_a_failure`,
`test_a_retried_fork_waits_out_a_sweep_deleting_its_source_flush_output` and
`test_a_fork_whose_source_materialization_races_a_sweep_waits_it_out`. The simulator's
held-sweep grammar checks it across trajectories (`held_sweeps_reach_a_fork_into_a_staged_id`).

### NAME-003: One function creates or adopts a table object name

Every table object is created or adopted through one function, and that function applies
NAME-001 and NAME-002. A second path is where the checks go missing: the ten bugs above came
from paths that each had a different subset.

**Status: VIOLATED.** There are two functions, with different sets of checks (the fork-table
call site, `build_and_publish_fork_table`, went with the fork tables, #3918):
- `publish_or_load_existing` serves both flush prepare paths (`lifecycle/flush.rs`);
- `publish_or_load_rewrite_output` serves compaction and materialization
  (`lifecycle/rewrite_publication.rs`).

Per-attempt names (#3858) give every attempt its own name, from one allocator.

**Audit**: Grep production code (excluding tests and testkit) for calls to the table object
service's `publish_create` and `publish_create_prevalidated`. There must be exactly one
caller, and it must enforce NAME-001 and NAME-002. A new table-producing feature (a new
rewrite kind, an import path) must go through it.

### NAME-004: A per-branch record names the generation it belongs to

A record keyed by branch id carries the generation of the branch that wrote it. A reader that
finds another generation's record treats it as absent. The key alone cannot tell a dead
generation's record from the live one's.

The records in scope are:
- every mutable object family `ObjectLayout` keys by branch id: today the table manifest
  (`tables/<branch>/manifest`) and the quarantine area (`quarantine/<branch>/`). Table
  objects are keyed by branch too, but they are immutable and covered by NAME-001 to
  NAME-003;
- the parent link a fork child's entry stores in the branch catalog;
- the in-memory state keyed by branch id that mirrors them: the confirmed manifest, the
  frontier sets and the publish slots.

COW-007 fences WAL replay by generation, and COW-008 fences durable bases. This rule extends
that fencing to the per-branch records.

**Status: WEAKENED (#3866, #3818).**
- **The stamp is written by the background publish only.** The table manifest format carries
  `branch_generation`, and each inherited layer carries `source_branch_generation`. The golden
  vectors cover both. The background publish stamps the manifest's generation
  (`begin_off_lock_publish`, #3837). Publishes under the lock write `None` (`build_manifest`),
  and so does every inherited layer (`manifest_inherited_layers`, `lifecycle/table_manifest.rs`).
- **At open, heuristics stand in.** A parentless branch's manifest whose newest version is at
  or below the branch's `created_at` is dead (#2830, `recover_per_branch_table_manifests`).
  The test applies only when `created_at` is set, and the seeded branch is skipped entirely.
  - The same test treats a manifest with no tables as dead, whatever its generation. That is
    harmless today: compaction always keeps each key's newest version (CMP-002), so a branch
    that has held data keeps a table. Branch clear, which could empty one, was removed (#3793).
  - Fork children are exempt. They rely on the fork removing the stale manifest
    (`remove_stale_fork_child_manifest`, #2833) while holding the destination's slot (#3836).
- **At runtime, the background publish checks.** `finish_publish_phase` confirms a manifest
  persisted off the lock only while the generation stamped in it is the branch's live one.
  Otherwise it removes the manifest (`record_persisted_manifest`, #3837). A publish under the
  lock needs no check: it builds, writes and records with no window for a delete.
- **The parent link names no generation** (#3818). A full fix is a format change and stays
  parked. The simulator reaches the case #3766's fence misses, a parent deleted and re-created
  with no commit since the child's fork: `pin_3818_a_recreated_parent_lends_its_history_to_a_fork_child`.

**Audit**: For each record family above, find where it is written and where it is read.
Verify that the reader compares the record's generation with the live generation. Until
#3866 lands, verify instead that one of the fences above covers that reader. A new object
family keyed by branch id joins this list. Tests:
`recreate_after_flush_does_not_resurrect_predecessor_tables`,
`test_a_refork_waits_out_a_dead_generations_manifest_publish` and
`test_a_branch_recreated_during_its_manifest_publish_keeps_no_dead_manifest`
(`api/tests/branch.rs`).

### NAME-005: One writer per per-branch record at a time

Every write or removal of a per-branch record holds that branch's publish slot. An exception
must be exclusive by construction, never by a timed wait (DUR-006). The off-lock manifest
persist writes by branch id, so an unslotted writer can land under it, or the persist can land
over that writer.

**Status: HOLDS for the table manifest within a session (#3848) and across a same-process
reopen after a clean close or a drop (DUR-022, #3869, #3694); unaudited for the other
records.**
DUR-019 states the slot rule for the table manifest (#3836) and lists its exceptions:
- **Production, exclusive by construction:** the open's dead-manifest removal runs before any
  of its runtime's workers exists, and neither a clean close nor a drop leaves a worker of an
  earlier runtime running (DUR-022).
- **Not production:** the testkit-only rewrite hook `compact_branch_tables`. The
  slot-holding test seam holds the slot; it is DUR-019's exception to the lock-hold rule, not
  to this one.
- **Production, under the caller's slot:** `materialize_inherited_layer` claims no slot; its
  production caller, the fork (#3917), holds the source's for the whole fork.

The close drain's flush was the last production exception, exclusive only while the close's
30 s slot wait lasted. It now claims the slot (#3848), and the close joins its workers first,
so no persist holds it then (DUR-022).

The quarantine area is written by the sweep without a publish slot, and the parent link
inside the branch catalog. Their single-writer argument is not written down yet; this entry
does not cover it.

**Audit**: Run DUR-019's slot audit: every `try_acquire_branch_publish_guard` call site, the
close drain's direct `BranchPublishSlots::try_acquire` (`lifecycle/durable/close.rs`), and no
table manifest write or remove without its branch's slot outside the listed exceptions.
Then check that each production exception is exclusive without a timed wait. Tests:
`test_a_refork_waits_out_a_dead_generations_manifest_publish` and
`test_a_close_flush_defers_while_an_older_manifest_publish_is_in_flight`.

### NAME-006: A deleted generation's records are gone or fenced before its id is reused

When a branch is deleted, each per-branch record of its generation is removed, or fenced by
NAME-004, before the id can be created again. Every table object that only that generation
referenced becomes unreachable (COW-001). A record left in place does two kinds of harm:
- it keeps its tables live, because the reclaim mark reads every manifest on disk (#3834);
- it can be served as a later generation's record (#2830, #3836).

**Status: WEAKENED (#3866).** COW-001's "Dead manifests" paragraph covers the mechanism:
- the delete removes the manifest once its tombstone is durable, holding the slot
  (`remove_deleted_branch_table_manifest`);
- a background persist that held the slot at the delete removes the manifest it wrote when it
  records, because the generation stamped in it is no longer live, once the delete's tombstone
  is durable (`record_persisted_manifest`, #3837);
- every open removes the manifests recovery skips as dead (`remove_dead_table_manifests`).

Two cases leave the manifest in place:
- **A removal that fails or is skipped.** Either removal fails; the record cannot read the
  manifest on disk; or the persist ends uncertain and records debt instead of recording. The
  manifest stays until the next
  open. A delete whose tombstone publish failed keeps it too, with the branch live on disk.
  That open finds a Deleted
  branch's manifest dead by its status, and a re-created parentless branch's predecessor's by
  NAME-004's heuristics until recovery fences on the generation (#3866).
- **The seeded branch.** Its manifest is never removed: recovery reads it before the branch
  catalog loads.

A re-create in the same session relies on NAME-004's fences until the next open.

**Audit**: Follow COW-001's dead-manifest audit. Then, for each record family of NAME-004,
find what removes or fences it at delete and at open. Tests:
`test_a_branch_deleted_just_before_a_clean_close_leaves_none_of_its_tables`,
`test_a_reopen_reclaims_the_tables_of_a_branch_whose_delete_left_its_manifest`,
`test_a_branch_deleted_during_its_manifest_publish_leaves_none_of_its_tables`,
`test_a_failed_delete_during_its_manifest_publish_keeps_the_branchs_manifest` and
`test_deleting_the_seeded_branch_during_its_manifest_publish_keeps_the_manifest`
(`api/tests/maintenance.rs`).

## How to Use This Catalog

### After a code change

1. Identify which invariants the change could affect (use the category prefixes: LSM, CMP, COW, MVCC, ACID, ARCH, SCALE, DUR, NAME)
2. Execute the **Audit** instruction for each affected invariant against the current codebase
3. If an invariant is violated, fix the code — do not weaken the invariant

### After an architectural change

1. Review all invariants for relevance — some may need updating
2. Add new invariants for new architectural properties
3. Remove invariants for removed architectural properties
4. The invariant IDs are stable — do not renumber (use gaps if removing)

### During code review

Reference invariants by ID: "This change could violate CMP-001 — verify tombstone handling
in the new compaction path."
