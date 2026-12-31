//! #2521/#2522 regression suite: fork state and timeline coverage across
//! RESTARTS. Every prior fork test was in-process; both defects only
//! manifested through recovery (catalog restore rebuilt a forked branch's
//! retained-timeline index as complete-but-EMPTY, erasing inherited pre-fork
//! coverage; the engine then silently forked an "empty" source into an
//! unparented empty child). These tests drive fork → own write → close →
//! reopen — the CLI's one-process-per-command shape — and pin:
//! fork-of-a-fork inheritance (#2521), pre-fork as-of resolution on forks
//! and grandforks (#2522), and empty-source fork-at-zero semantics with
//! parent linkage intact. Gated on `localfs` (durable reopen is the point).

use super::*;

fn open_durable_runtime(root: std::path::PathBuf) -> StorageRuntime<'static> {
    StorageRuntime::open_local(root)
        .expect("open durable runtime")
        .into_runtime()
}

fn default_branch() -> BranchId {
    StorageRuntime::default_branch_id_for_test()
}

fn fork_branch_id(byte: u8) -> BranchId {
    BranchId::from_bytes([byte; BranchId::BYTE_LEN])
}

fn engine_space() -> StorageSpaceId {
    StorageSpaceId::new(vec![0x20]).expect("engine storage space")
}

fn api_key(bytes: &[u8]) -> StorageKey {
    StorageKey::new(bytes.to_vec()).expect("valid API key")
}

fn put(runtime: &mut StorageRuntime<'static>, branch_id: BranchId, value: &[u8], ts: u64) {
    let batch = CommitBatch::new(
        branch_id,
        vec![CommitMutation::Put {
            storage_space: engine_space(),
            key: api_key(b"city"),
            value: StorageValue::new(value.to_vec()),
            ttl: None,
        }],
        CommitOptions::default().require_conflict_check(false),
    )
    .expect("valid put batch");
    runtime
        .commit_for_test(&batch, Timestamp::from_micros(ts))
        .expect("commit put");
}

fn fork_current(runtime: &mut StorageRuntime<'static>, child: BranchId, source: BranchId) {
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkCurrent { source },
            Some(BranchGeneration::new(1)),
        ))
        .expect("fork current");
}

fn read_at(
    runtime: &StorageRuntime<'static>,
    branch_id: BranchId,
    bound: ReadBound,
) -> Option<Vec<u8>> {
    runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            api_key(b"city"),
            bound,
        ))
        .expect("point read")
        .row()
        .map(|row| row.value().expect("put row").as_bytes().to_vec())
}

/// #3766: the edge a timestamp before every commit on `branch_id` falls off.
fn edge_before_timeline(
    runtime: &StorageRuntime<'static>,
    branch_id: BranchId,
    micros: u64,
) -> CommitTimelineEdge {
    let error = runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            api_key(b"city"),
            ReadBound::AtTimestamp(Timestamp::from_micros(micros)),
        ))
        .expect_err("before the timeline");
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("expected OutsideCommitTimeline, got {error:?}");
    };
    edge
}

/// #2521: the CLI repro shape, one reopen per step. The grandchild must read
/// the middle branch's post-fork write; the middle branch stays intact.
#[test]
fn fork_of_a_fork_inherits_the_middle_branch_across_reopens() {
    let root = temp_dir_for_api_test("fork-of-fork-reopen");
    let feature = fork_branch_id(0xA1);
    let grandchild = fork_branch_id(0xA2);

    {
        let mut runtime = open_durable_runtime(root.clone());
        put(&mut runtime, default_branch(), b"paris", 10);
        runtime.close().expect("close");
    }
    {
        let mut runtime = open_durable_runtime(root.clone());
        fork_current(&mut runtime, feature, default_branch());
        runtime.close().expect("close");
    }
    {
        let mut runtime = open_durable_runtime(root.clone());
        put(&mut runtime, feature, b"tokyo", 20);
        runtime.close().expect("close");
    }
    {
        let mut runtime = open_durable_runtime(root.clone());
        fork_current(&mut runtime, grandchild, feature);
        runtime.close().expect("close");
    }

    let runtime = open_durable_runtime(root);
    assert_eq!(
        read_at(&runtime, grandchild, ReadBound::Latest),
        Some(b"tokyo".to_vec()),
        "the grandchild must inherit the middle branch's post-fork write"
    );
    assert_eq!(
        read_at(&runtime, feature, ReadBound::Latest),
        Some(b"tokyo".to_vec()),
        "the middle branch stays intact"
    );
    assert_eq!(
        read_at(&runtime, default_branch(), ReadBound::Latest),
        Some(b"paris".to_vec()),
        "the root branch stays intact"
    );
}

/// #2522: a fork (and a grandfork) reopened from disk must resolve an as-of
/// read at a PRE-fork timestamp through the inherited timeline coverage.
/// #3766: recovery checks each restored timeline against its parent's, so
/// both still name their first commit.
#[test]
fn fork_resolves_pre_fork_as_of_across_reopens() {
    let root = temp_dir_for_api_test("fork-as-of-reopen");
    let fork = fork_branch_id(0xB1);
    let grand = fork_branch_id(0xB2);

    {
        let mut runtime = open_durable_runtime(root.clone());
        put(&mut runtime, default_branch(), b"paris", 10);
        put(&mut runtime, default_branch(), b"london", 20);
        runtime.close().expect("close");
    }
    {
        let mut runtime = open_durable_runtime(root.clone());
        fork_current(&mut runtime, fork, default_branch());
        runtime.close().expect("close");
    }
    {
        let mut runtime = open_durable_runtime(root.clone());
        put(&mut runtime, fork, b"tokyo", 30);
        runtime.close().expect("close");
    }
    {
        let mut runtime = open_durable_runtime(root.clone());
        fork_current(&mut runtime, grand, fork);
        runtime.close().expect("close");
    }

    let runtime = open_durable_runtime(root);
    let t1 = ReadBound::AtTimestamp(Timestamp::from_micros(10));
    assert_eq!(
        read_at(&runtime, default_branch(), t1),
        Some(b"paris".to_vec()),
        "parent as-of t1"
    );
    assert_eq!(
        read_at(&runtime, fork, t1),
        Some(b"paris".to_vec()),
        "fork as-of a pre-fork timestamp resolves through inherited coverage"
    );
    assert_eq!(
        read_at(&runtime, grand, t1),
        Some(b"paris".to_vec()),
        "grandfork as-of a pre-fork timestamp resolves through two hops"
    );
    assert_eq!(
        read_at(&runtime, grand, ReadBound::Latest),
        Some(b"tokyo".to_vec()),
        "grandfork head reads the middle branch's write"
    );
    // fork == as-of-V equivalence: the fork's own post-fork write is visible
    // at its own timestamp and invisible before it.
    assert_eq!(
        read_at(
            &runtime,
            fork,
            ReadBound::AtTimestamp(Timestamp::from_micros(30))
        ),
        Some(b"tokyo".to_vec()),
    );
    assert_eq!(
        read_at(
            &runtime,
            fork,
            ReadBound::AtTimestamp(Timestamp::from_micros(20))
        ),
        Some(b"london".to_vec()),
    );
    for branch_id in [default_branch(), fork, grand] {
        assert_eq!(
            edge_before_timeline(&runtime, branch_id, 5),
            CommitTimelineEdge::BeforeFirstCommit,
            "{branch_id:?}"
        );
    }
}

/// #3798: recovery lists branches by id, so a grandfork whose id sorts before
/// its parent's is visited first and can seed only on a later pass, once its
/// parent has seeded. With no checkpoint group anywhere (one session, then a
/// crash) every child seeds from its parent chain. A copy-on-write grandfork
/// owns no rows to fall back on, and must still resolve pre-fork as-of reads
/// through both hops.
#[cfg(feature = "localfs")]
#[test]
fn a_grandfork_listed_before_its_parent_resolves_pre_fork_as_of_after_a_crash() {
    use crate::api::{
        MaintenanceRequest, MaintenanceScope, MaintenanceTask, StorageMaintenanceSchedulingPolicy,
    };
    let root = temp_dir_for_api_test("grandfork-listed-first-as-of-crash");
    let backend: &'static StorageBackend =
        crate::testkit::leak_static(StorageBackend::local_fs(root));
    let open = || {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    StorageMaintenanceSchedulingPolicy::DeterministicInline,
                ),
            backend,
        )
        .map(StorageOpenOutcome::into_runtime)
    };
    let run = |runtime: &mut StorageRuntime<'static>, task, branch_id: BranchId| {
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                task,
                MaintenanceScope::Branch(branch_id),
            ))
            .expect("enqueue maintenance");
        runtime.drain_maintenance().expect("drain maintenance");
    };
    let fork = fork_branch_id(0xC2);
    let grand = fork_branch_id(0xC1);
    {
        let mut runtime = open().expect("durable open");
        put(&mut runtime, default_branch(), b"paris", 10);
        put(&mut runtime, default_branch(), b"london", 20);
        run(&mut runtime, MaintenanceTask::Flush, default_branch());
        fork_current(&mut runtime, fork, default_branch());
        put(&mut runtime, fork, b"tokyo", 30);
        run(&mut runtime, MaintenanceTask::Flush, fork);
        // With its inherited layer materialized, `fork` owns all its rows, so
        // `grand` forks copy-on-write over them and owns none itself.
        run(&mut runtime, MaintenanceTask::Materialize, fork);
        fork_current(&mut runtime, grand, fork);
        // Dropped without a close: a crash, and no checkpoint ever ran.
    }

    let runtime = reopen_after_drop(open).expect("reopen");
    for (micros, expected) in [(10, &b"paris"[..]), (20, b"london"), (30, b"tokyo")] {
        assert_eq!(
            read_at(
                &runtime,
                grand,
                ReadBound::AtTimestamp(Timestamp::from_micros(micros))
            ),
            Some(expected.to_vec()),
            "grandfork as of {micros}"
        );
    }
    // #3766: seeded from a parent chain that proves its history.
    assert_eq!(
        edge_before_timeline(&runtime, grand, 5),
        CommitTimelineEdge::BeforeFirstCommit
    );
}

/// #2521 (engine fallback removal): forking a branch with NO commit history
/// is the legitimate empty-fork case — storage forks at version zero and the
/// child keeps its parent linkage instead of degrading to an unparented
/// create.
#[test]
fn fork_of_an_empty_branch_keeps_parent_linkage() {
    let root = temp_dir_for_api_test("fork-empty-source");
    let empty_parent = fork_branch_id(0xC1);
    let child = fork_branch_id(0xC2);

    let mut runtime = open_durable_runtime(root);
    runtime
        .branch(&BranchRequest::new(
            empty_parent,
            BranchAction::Create,
            Some(BranchGeneration::new(1)),
        ))
        .expect("create empty parent");
    fork_current(&mut runtime, child, empty_parent);
    let described = runtime
        .branch(&BranchRequest::new(child, BranchAction::Describe, None))
        .expect("describe child");
    let summary = described.branches().first().expect("child summary");
    let parent = summary.parent().expect("child must keep parent linkage");
    assert_eq!(parent.source_branch_id(), empty_parent);
    assert_eq!(parent.fork_version(), CommitVersion::ZERO);
    assert_eq!(read_at(&runtime, child, ReadBound::Latest), None);
}

fn put_key(
    runtime: &mut StorageRuntime<'static>,
    branch_id: BranchId,
    key: &[u8],
    value: &[u8],
    ts: u64,
) {
    let batch = CommitBatch::new(
        branch_id,
        vec![CommitMutation::Put {
            storage_space: engine_space(),
            key: api_key(key),
            value: StorageValue::new(value.to_vec()),
            ttl: None,
        }],
        CommitOptions::default().require_conflict_check(false),
    )
    .expect("valid put batch");
    runtime
        .commit_for_test(&batch, Timestamp::from_micros(ts))
        .expect("commit put");
}

fn read_key_at(
    runtime: &StorageRuntime<'static>,
    branch_id: BranchId,
    key: &[u8],
    bound: ReadBound,
) -> Option<Vec<u8>> {
    runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            api_key(key),
            bound,
        ))
        .expect("point read")
        .row()
        .map(|row| row.value().expect("put row").as_bytes().to_vec())
}

/// #2527: `fork_current` with unflushed rows takes the HYBRID COW path —
/// sealed rows ride the inherited layer, the unsealed slice becomes one
/// durably-published child L0 table — and the child reads BOTH across a
/// reopen (the slice is covered by the fork-time child manifest; recovery's
/// rebuild correctly skips layered children).
#[test]
fn fork_with_unflushed_rows_is_cow_and_survives_reopen() {
    let root = temp_dir_for_api_test("hybrid-fork-reopen");
    let child = fork_branch_id(0x31);
    {
        let mut runtime = open_durable_runtime(root.clone());
        put_key(
            &mut runtime,
            default_branch(),
            b"sealed",
            b"sealed-val",
            1_000,
        );
        runtime
            .flush_default_branch_for_test()
            .expect("flush sealed rows");
        put_key(
            &mut runtime,
            default_branch(),
            b"unsealed",
            b"unsealed-val",
            2_000,
        );
        fork_current(&mut runtime, child, default_branch());

        // The child sees the sealed row (via the COW layer) AND the unsealed
        // row (via the published slice) at fork time.
        assert_eq!(
            read_key_at(&runtime, child, b"sealed", ReadBound::Latest),
            Some(b"sealed-val".to_vec()),
        );
        assert_eq!(
            read_key_at(&runtime, child, b"unsealed", ReadBound::Latest),
            Some(b"unsealed-val".to_vec()),
        );

        // Post-fork divergence stays isolated in both directions.
        put_key(
            &mut runtime,
            default_branch(),
            b"unsealed",
            b"parent-after",
            3_000,
        );
        put_key(&mut runtime, child, b"sealed", b"child-after", 3_500);
        assert_eq!(
            read_key_at(&runtime, child, b"unsealed", ReadBound::Latest),
            Some(b"unsealed-val".to_vec()),
            "parent writes after the fork must not leak into the child",
        );
        assert_eq!(
            read_key_at(&runtime, default_branch(), b"sealed", ReadBound::Latest),
            Some(b"sealed-val".to_vec()),
            "child writes must not leak into the parent",
        );
        runtime.close().expect("close before reopen");
    }

    // The CLI shape: a fresh process. The child's unsealed slice must be
    // durable (tiny sessions never checkpoint; the parent's WAL replays into
    // the PARENT, so only the fork-time manifest covers the child).
    let runtime = open_durable_runtime(root);
    assert_eq!(
        read_key_at(&runtime, child, b"sealed", ReadBound::Latest),
        Some(b"child-after".to_vec()),
        "the child's own post-fork write survives the reopen",
    );
    assert_eq!(
        read_key_at(&runtime, child, b"unsealed", ReadBound::Latest),
        Some(b"unsealed-val".to_vec()),
        "the fork-time unsealed slice survives the reopen",
    );
}

/// #3494 safety guard: WAL reclaim must NOT drop time-travel history. Opens
/// with an aggressive reclaim policy (checkpoint + truncation on every commit)
/// so the reclaim rotation fires constantly, then asserts a PRE-fork as-of read
/// still resolves across a reopen. An earlier boot-time reclaim variant failed
/// exactly this (pruned pre-fork timeline history); operation-time reclaim must
/// preserve it. Deterministic-inline scheduling makes the reclaim run in-thread.
#[test]
fn aggressive_reclaim_preserves_pre_fork_as_of_across_reopens() {
    fn open_reclaiming(root: std::path::PathBuf) -> StorageRuntime<'static> {
        let backend: &'static StorageBackend =
            crate::testkit::leak_static(StorageBackend::local_fs(root));
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    StorageMaintenanceSchedulingPolicy::DeterministicInline,
                )
                .with_wal_growth_policy(StorageWalGrowthPolicy::Thresholds {
                    max_retained_wal_bytes: 1,
                    max_retained_wal_segments: 1,
                    max_commits_since_checkpoint: 1,
                }),
            backend,
        )
        .expect("open reclaiming runtime")
        .into_runtime()
    }

    let root = temp_dir_for_api_test("reclaim-as-of-reopen");
    let fork = fork_branch_id(0xC1);

    {
        let mut runtime = open_reclaiming(root.clone());
        put(&mut runtime, default_branch(), b"paris", 10);
        put(&mut runtime, default_branch(), b"london", 20);
        runtime.drain_maintenance().expect("drain reclaim");
        runtime.close().expect("close");
    }
    {
        let mut runtime = open_reclaiming(root.clone());
        fork_current(&mut runtime, fork, default_branch());
        put(&mut runtime, fork, b"tokyo", 30);
        runtime.drain_maintenance().expect("drain reclaim");
        runtime.close().expect("close");
    }

    let runtime = open_reclaiming(root);
    let pre_fork = ReadBound::AtTimestamp(Timestamp::from_micros(10));
    assert_eq!(
        read_at(&runtime, default_branch(), pre_fork),
        Some(b"paris".to_vec()),
        "parent pre-fork as-of survives aggressive reclaim",
    );
    assert_eq!(
        read_at(&runtime, fork, pre_fork),
        Some(b"paris".to_vec()),
        "fork pre-fork as-of survives aggressive reclaim (the #3494 regression)",
    );
    assert_eq!(
        read_at(
            &runtime,
            fork,
            ReadBound::AtTimestamp(Timestamp::from_micros(20))
        ),
        Some(b"london".to_vec()),
        "mid-history as-of survives aggressive reclaim",
    );
    assert_eq!(
        read_at(&runtime, fork, ReadBound::Latest),
        Some(b"tokyo".to_vec()),
        "the fork head still reads its own write",
    );
}

/// Space-reclamation contract §3.4 (slice 5, #3592): pruning superseded
/// snapshot objects never changes an as-of read — reads resolve from the
/// recovered rows, never from snapshot objects — and the reclaim survives a
/// reopen (which reconciles rather than re-grows the family).
#[test]
fn as_of_reads_survive_snapshot_pruning_across_reopens() {
    fn open_pruning(
        root: std::path::PathBuf,
    ) -> (&'static StorageBackend, StorageRuntime<'static>) {
        let backend: &'static StorageBackend =
            crate::testkit::leak_static(StorageBackend::local_fs(root));
        let runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    StorageMaintenanceSchedulingPolicy::DeterministicInline,
                )
                // The byte threshold fires on every commit (the commit-count
                // trigger alone fires only when the count EXCEEDS its bound).
                .with_wal_growth_policy(StorageWalGrowthPolicy::Thresholds {
                    max_retained_wal_bytes: 1,
                    max_retained_wal_segments: 1,
                    max_commits_since_checkpoint: 1,
                }),
            backend,
        )
        .expect("open pruning runtime")
        .into_runtime();
        (backend, runtime)
    }
    fn snapshot_object_count(backend: &StorageBackend) -> usize {
        crate::service::SnapshotService::new(backend.as_backend())
            .list_snapshots()
            .expect("list snapshots")
            .len()
    }
    fn attested_snapshot_id(backend: &StorageBackend) -> Option<u64> {
        crate::service::DatabaseManifestService::new(backend.as_backend())
            .load_required()
            .expect("database manifest")
            .snapshot_id()
    }
    fn assert_history(runtime: &StorageRuntime<'static>) {
        assert_eq!(
            read_at(
                runtime,
                default_branch(),
                ReadBound::AtTimestamp(Timestamp::from_micros(10))
            ),
            Some(b"paris".to_vec()),
        );
        assert_eq!(
            read_at(
                runtime,
                default_branch(),
                ReadBound::AtTimestamp(Timestamp::from_micros(20))
            ),
            Some(b"london".to_vec()),
        );
        assert_eq!(
            read_at(runtime, default_branch(), ReadBound::Latest),
            Some(b"tokyo".to_vec()),
        );
    }

    let root = temp_dir_for_api_test("snapshot-prune-as-of-reopen");
    {
        let (backend, mut runtime) = open_pruning(root.clone());
        // Every commit checkpoints; every completed checkpoint chains a prune.
        for (value, ts) in [(b"paris" as &[u8], 10), (b"london", 20), (b"tokyo", 30)] {
            put(&mut runtime, default_branch(), value, ts);
            runtime
                .drain_maintenance()
                .expect("drain checkpoint and prune");
        }
        let attested = attested_snapshot_id(backend).expect("a checkpoint was published");
        assert!(
            attested >= 3,
            "every commit checkpointed: at least three snapshots were published, got {attested}"
        );
        assert_eq!(
            snapshot_object_count(backend),
            1,
            "three checkpoints, one surviving snapshot object"
        );
        assert_history(&runtime);
        runtime.close().expect("close");
    }

    let (backend, mut runtime) = open_pruning(root);
    runtime
        .drain_maintenance()
        .expect("drain the open reconcile");

    assert!(attested_snapshot_id(backend).is_some_and(|id| id >= 3));
    assert_eq!(snapshot_object_count(backend), 1);
    assert_history(&runtime);
}

/// The WAL segment objects on disk, by name.
fn wal_segment_names(root: &std::path::Path) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(root.join("wal"))
        .expect("read the WAL directory")
        .map(|entry| {
            entry
                .expect("WAL directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.ends_with(".object@"))
        .collect()
}

/// The fork's inherited layer count, so a test can prove its fork took the
/// copy-on-write shape rather than a row copy (which would hold no layer and
/// make every checkpoint assertion below vacuous).
fn inherited_layers(runtime: &StorageRuntime<'static>, branch_id: BranchId) -> usize {
    runtime
        .branch_source_layout_for_test(branch_id)
        .expect("branch layout")
        .inherited_layers()
}

/// A sealed source row, a copy-on-write fork of it, and a post-fork write on
/// each side.
fn seed_a_cow_fork(runtime: &mut StorageRuntime<'static>, child: BranchId) {
    put_key(runtime, default_branch(), b"sealed", b"source-val", 1_000);
    runtime
        .flush_default_branch_for_test()
        .expect("flush the source");
    fork_current(runtime, child, default_branch());
    assert_eq!(
        inherited_layers(runtime, child),
        1,
        "the fork must reference its source's tables"
    );
    put_key(runtime, child, b"own", b"child-val", 2_000);
    put_key(runtime, default_branch(), b"sealed", b"source-after", 2_100);
}

/// The reads a fork and its source owe after any recovery: the fork sees its
/// inherited row, its own write, and its source as of the fork point; the
/// source sees its own post-fork write; neither sees the other's writes.
fn assert_fork_and_source_reads(runtime: &StorageRuntime<'static>, child: BranchId) {
    assert_eq!(
        read_key_at(runtime, child, b"sealed", ReadBound::Latest),
        Some(b"source-val".to_vec()),
        "the fork reads its inherited row, not the source's later write"
    );
    assert_eq!(
        read_key_at(runtime, child, b"own", ReadBound::Latest),
        Some(b"child-val".to_vec()),
        "the fork reads its own write"
    );
    assert_eq!(
        read_key_at(
            runtime,
            child,
            b"sealed",
            ReadBound::AtTimestamp(Timestamp::from_micros(1_500))
        ),
        Some(b"source-val".to_vec()),
        "a pre-fork as-of read on the fork resolves through its source"
    );
    assert_eq!(
        read_key_at(runtime, default_branch(), b"sealed", ReadBound::Latest),
        Some(b"source-after".to_vec()),
    );
    assert_eq!(
        read_key_at(runtime, default_branch(), b"own", ReadBound::Latest),
        None,
        "the fork's write must not leak into its source"
    );
}

/// #3916: a live copy-on-write fork must not stop the close-time checkpoint.
/// It did: `checkpoint_rows` refused any branch with an inherited layer, so
/// every checkpoint in the database deferred while a fork lived, and a
/// multi-branch database reclaims WAL only through a checkpoint. Each session
/// left its whole WAL behind and the next open replayed all of it.
#[test]
fn test_a_close_reclaims_the_wal_while_a_branch_is_a_fork() {
    let root = temp_dir_for_api_test("fork-close-reclaims-wal");
    let child = fork_branch_id(0x41);
    let before_close;
    {
        let mut runtime = open_durable_runtime(root.clone());
        seed_a_cow_fork(&mut runtime, child);
        before_close = wal_segment_names(&root);
        assert!(
            !before_close.is_empty(),
            "vacuous: the session wrote no WAL"
        );
        runtime.close().expect("close");
    }
    let after_close = wal_segment_names(&root);
    assert!(
        after_close.is_disjoint(&before_close),
        "the close-time checkpoint covers and deletes every segment the session \
         wrote, fork or no fork, leaving only a fresh active segment: \
         before={before_close:?} after={after_close:?}"
    );
    let runtime = open_durable_runtime(root);
    assert_eq!(inherited_layers(&runtime, child), 1);
    assert_fork_and_source_reads(&runtime, child);
}

/// #3916: a checkpoint taken while a fork lives covers the fork's own
/// unflushed rows, and recovery rebuilds the fork from its manifest (the
/// inherited layer, plus any table the fork flushed itself), the checkpoint
/// (its unflushed write) and the WAL tail (its post-checkpoint write) after a
/// crash. Run twice: a fork that owns no table (the checkpoint records no
/// durable base for it) and one that flushed its own write first (recorded
/// as a durable base, so recovery combines the checkpoint with it).
#[test]
fn test_a_fork_recovers_from_a_checkpoint_and_its_wal_tail_after_a_crash() {
    for fork_flushes in [false, true] {
        let root = temp_dir_for_api_test("fork-checkpoint-crash");
        let child = fork_branch_id(0x42);
        {
            let mut runtime = open_durable_runtime(root.clone());
            seed_a_cow_fork(&mut runtime, child);
            if fork_flushes {
                let flush = runtime
                    .maintenance(&MaintenanceRequest::new(
                        MaintenanceTask::Flush,
                        MaintenanceScope::Branch(child),
                    ))
                    .expect("flush the fork");
                assert_eq!(flush.status(), MaintenanceSummaryStatus::Completed);
                put_key(&mut runtime, child, b"unflushed", b"in-the-delta", 2_500);
            }
            let outcome = runtime
                .maintenance(&MaintenanceRequest::new(
                    MaintenanceTask::Checkpoint,
                    MaintenanceScope::Global,
                ))
                .expect("checkpoint outcome");
            assert_eq!(
                outcome.status(),
                MaintenanceSummaryStatus::Completed,
                "{outcome:?}"
            );
            assert!(outcome.snapshot_id().is_some(), "{outcome:?}");
            put_key(&mut runtime, child, b"tail", b"after-checkpoint", 3_000);
            drop(runtime); // the crash: no close, no final checkpoint
        }
        let runtime = reopen_after_drop(|| {
            StorageRuntime::open_local(root.clone()).map(StorageOpenOutcome::into_runtime)
        })
        .expect("reopen after the crash");
        assert_eq!(
            inherited_layers(&runtime, child),
            1,
            "fork_flushes={fork_flushes}"
        );
        assert_fork_and_source_reads(&runtime, child);
        assert_eq!(
            read_key_at(&runtime, child, b"tail", ReadBound::Latest),
            Some(b"after-checkpoint".to_vec()),
            "the WAL tail after the checkpoint replays into the fork (fork_flushes={fork_flushes})"
        );
        let unflushed = read_key_at(&runtime, child, b"unflushed", ReadBound::Latest);
        assert_eq!(
            unflushed,
            fork_flushes.then(|| b"in-the-delta".to_vec()),
            "the fork's checkpointed delta survives (fork_flushes={fork_flushes})"
        );
    }
}
