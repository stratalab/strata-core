use super::*;
// The ledger's typed facts are asserted only by the durable (localfs) tests;
// the cache-runtime test needs no reclaim type.
#[cfg(feature = "localfs")]
use crate::lifecycle::{MaintenanceDeferralReason, ReclaimFamily, ReclaimOutcome};

fn open_runtime() -> StorageRuntime<'static> {
    StorageRuntime::open_ephemeral()
        .expect("open ephemeral runtime")
        .into_runtime()
}

fn open_manual_runtime() -> StorageRuntime<'static> {
    StorageRuntime::open(
        StorageOpenOptions::cache().with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        ),
    )
    .expect("open manual runtime")
    .into_runtime()
}

#[cfg(feature = "localfs")]
fn open_durable_runtime_with_options(
    name: &str,
    options: StorageOpenOptions,
) -> StorageRuntime<'static> {
    let backend = StorageBackend::local_fs(temp_dir_for_api_test(name));
    StorageRuntime::open_with_backend(options, crate::testkit::leak_static(backend))
        .expect("open durable runtime")
        .into_runtime()
}

#[cfg(feature = "localfs")]
fn open_durable_runtime_with_backend(
    name: &str,
    options: StorageOpenOptions,
) -> (&'static StorageBackend, StorageRuntime<'static>) {
    let backend =
        crate::testkit::leak_static(StorageBackend::local_fs(temp_dir_for_api_test(name)));
    let runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    (backend, runtime)
}

fn branch() -> BranchId {
    StorageRuntime::default_branch_id_for_test()
}

fn branch_with(byte: u8) -> BranchId {
    branch_id(byte)
}

fn engine_space() -> StorageSpaceId {
    StorageSpaceId::new(vec![0x20]).expect("engine storage space")
}

fn api_key(bytes: &[u8]) -> StorageKey {
    StorageKey::new(bytes.to_vec()).expect("valid key")
}

fn put_batch(key: &[u8], value: &[u8]) -> CommitBatch {
    put_batch_for(branch(), key, value)
}

fn put_batch_for(branch_id: BranchId, key: &[u8], value: &[u8]) -> CommitBatch {
    CommitBatch::new(
        branch_id,
        vec![CommitMutation::Put {
            storage_space: engine_space(),
            key: api_key(key),
            value: StorageValue::new(value.to_vec()),
            ttl: None,
        }],
        CommitOptions::default(),
    )
    .expect("valid put batch")
}

fn terminal_owned_level() -> u8 {
    let max_level_count = crate::branch::config::BranchRuntimeConfig::default().max_level_count();
    u8::try_from(max_level_count.saturating_sub(1)).expect("configured level fits in u8")
}

fn owned_table_count_at(layout: &crate::branch::facts::BranchSourceLayout, level: u8) -> usize {
    if level == 0 {
        return layout.owned_l0_tables();
    }
    layout
        .owned_nonzero_level_table_counts()
        .iter()
        .find(|count| count.level().raw() == level)
        .map_or(0, |count| count.table_count())
}

fn fork_branch(runtime: &mut StorageRuntime<'_>, child: BranchId) {
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkCurrent { source: branch() },
            Some(BranchGeneration::new(1)),
        ))
        .expect("fork branch");
}

#[cfg(feature = "localfs")]
pub(super) fn stage_quarantine_object(
    backend: &StorageBackend,
    branch_id: BranchId,
    table_id: &str,
    bytes: &[u8],
) {
    let source = crate::layout::ObjectLayout::table_object(&branch_id.to_string(), 0, table_id)
        .expect("source table object");
    backend
        .as_backend()
        .write_object(&source, bytes)
        .expect("write source table");
    let request = crate::lifecycle::LifecycleQuarantineRequest::from_source_object(
        branch_id,
        [0x53; 16],
        crate::lifecycle::LifecycleCodecId::identity(),
        source,
        Timestamp::from_micros(42),
        crate::lifecycle::LifecycleQuarantineProof::safe(crate::lifecycle::RecoveryHealth::Healthy),
    )
    .expect("quarantine request");
    let outcome = crate::lifecycle::quarantine_object(
        &crate::service::QuarantineService::new(backend.as_backend()),
        &request,
    );
    assert_eq!(
        outcome.status(),
        crate::lifecycle::LifecycleQuarantineStatus::QuarantinedSourceDeleted
    );
    assert!(outcome.inventory_object().is_some());
    assert!(outcome.quarantine_object().is_some());
}

#[test]
fn maintenance_request_snapshot_pruning_is_constructible() {
    let request =
        MaintenanceRequest::new(MaintenanceTask::SnapshotPruning, MaintenanceScope::Global);

    assert_eq!(request.task(), MaintenanceTask::SnapshotPruning);
    assert_eq!(request.scope(), MaintenanceScope::Global);
}

#[test]
fn api_maintenance_status_reports_empty_queue() {
    let runtime = open_runtime();

    let status = runtime.maintenance_status().expect("maintenance status");

    assert_eq!(status.pending_tasks(), 0);
    assert_eq!(status.active_task(), None);
    assert_eq!(status.enqueued(), 0);
}

#[test]
fn api_checkpoint_cache_mode_returns_deferred() {
    let mut runtime = open_runtime();
    let request = MaintenanceRequest::new(MaintenanceTask::Checkpoint, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("checkpoint outcome");

    assert_eq!(outcome.task(), MaintenanceTask::Checkpoint);
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(
        outcome.reason_class(),
        Some(MaintenanceReasonClass::Deferred)
    );
    assert_eq!(outcome.affected_objects(), 0);
}

#[test]
#[cfg(feature = "localfs")]
fn api_checkpoint_returns_watermark_facts() {
    let mut runtime = open_durable_runtime_with_options(
        "maintenance-checkpoint-facts",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let commit = runtime
        .commit(&put_batch(b"checkpoint", b"value"))
        .expect("commit before checkpoint");
    let request = MaintenanceRequest::new(MaintenanceTask::Checkpoint, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("checkpoint outcome");

    assert_eq!(outcome.task(), MaintenanceTask::Checkpoint);
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
    assert_eq!(
        outcome.checkpoint_watermark(),
        Some(commit.commit_version())
    );
    assert!(outcome.snapshot_id().is_some());
    assert!(outcome.rows_processed() > 0);
    assert!(!outcome.wal_truncated());
    assert_eq!(outcome.source_error_code(), None);
}

#[test]
#[cfg(feature = "localfs")]
fn test_a_checkpoint_covers_a_branch_that_is_a_fork() {
    let mut runtime = open_durable_runtime_with_options(
        "checkpoint-fork-inherited",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    runtime
        .commit(&put_batch(b"base-row", b"value"))
        .expect("commit base");
    // Seal an owned table on the seeded branch so the fork is copy-on-write:
    // the child references that table through an inherited layer and owns no
    // tables of its own.
    let flush = runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("flush outcome");
    assert_eq!(flush.status(), MaintenanceSummaryStatus::Completed);
    fork_branch(&mut runtime, branch_with(0xC5));
    assert_eq!(
        runtime
            .branch_source_layout_for_test(branch_with(0xC5))
            .expect("fork layout")
            .inherited_layers(),
        1
    );

    // #3916: a checkpoint stores only each branch's unflushed rows; the
    // fork's inherited rows live in its table manifest, so its layer is no
    // reason to defer. The deferral this used to pin stopped every checkpoint
    // in the database while any fork lived, and with them all WAL reclaim.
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
    assert_eq!(outcome.source_error_code(), None, "{outcome:?}");
}

#[test]
fn api_checkpoint_after_close_rejects() {
    let mut runtime = open_runtime();
    runtime.close().expect("close runtime");
    let request = MaintenanceRequest::new(MaintenanceTask::Checkpoint, MaintenanceScope::Global);

    let error = runtime
        .maintenance(&request)
        .expect_err("closed runtime rejects checkpoint");

    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
    assert_eq!(error.code(), "failed_precondition.storage_api.state");
}

#[test]
fn api_flush_returns_publication_facts() {
    let mut runtime = open_runtime();
    runtime
        .commit(&put_batch(b"key", b"value"))
        .expect("commit");
    let request =
        MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));

    let outcome = runtime.maintenance(&request).expect("flush outcome");

    assert_eq!(outcome.task(), MaintenanceTask::Flush);
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
    assert!(outcome.rows_processed() > 0);
    assert!(!outcome.wal_truncated());
}

#[test]
fn api_flush_does_not_claim_wal_truncation_without_proof() {
    let mut runtime = open_runtime();
    runtime
        .commit(&put_batch(b"no-proof", b"value"))
        .expect("commit");
    let request =
        MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));

    let outcome = runtime.maintenance(&request).expect("flush outcome");

    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
    assert!(!outcome.wal_truncated());
    assert!(outcome.checkpoint_watermark().is_none());
}

#[test]
fn api_flush_global_scope_rejects() {
    let mut runtime = open_runtime();
    let request = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Global);

    let error = runtime
        .maintenance(&request)
        .expect_err("global flush scope rejects");

    assert_eq!(error.class(), StorageApiErrorClass::InvalidArgument);
    assert_eq!(error.code(), "invalid_argument.storage_api.argument");
}

#[test]
fn api_flush_failure_preserves_orphan_facts() {
    let object = "tables/00000000-0000-0000-0000-000000000001/l0/orphan".to_string();
    let lower = crate::lifecycle::MaintenanceOutcome::new(
        crate::lifecycle::MaintenanceTaskKind::Flush,
        crate::lifecycle::MaintenanceOutcomeStatus::Failed,
    )
    .with_affected_object_names(vec![object.clone()])
    .with_effects(1, 0, true)
    .with_source_error(
        crate::lifecycle::LifecycleError::flush_publication_orphaned_with(
            Some(object.clone()),
            "flush published an object that was not installed",
            SourceError,
        ),
    );
    let request =
        MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));

    let outcome = map_maintenance_outcome_for_test(request, &lower);

    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Failed);
    assert_eq!(outcome.affected_objects(), 1);
    assert_eq!(outcome.affected_object_names(), &[object]);
    assert_eq!(
        outcome.source_error_code(),
        Some("ambiguous_commit.storage_api.durable_uncertain")
    );
    assert_eq!(
        outcome.source_error_class(),
        Some(StorageApiErrorClass::AmbiguousCommit)
    );
    assert!(outcome.retryable());
}

#[test]
fn api_compaction_returns_rewrite_facts() {
    let mut runtime = open_runtime();
    let request =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));

    let outcome = runtime.maintenance(&request).expect("compaction outcome");

    assert_eq!(outcome.task(), MaintenanceTask::Compact);
    assert_eq!(outcome.scope(), MaintenanceScope::Branch(branch()));
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(
        outcome.reason_class(),
        Some(MaintenanceReasonClass::Deferred)
    );
}

#[test]
fn api_compaction_reports_checkpoint_debt() {
    let lower = crate::lifecycle::MaintenanceOutcome::new(
        crate::lifecycle::MaintenanceTaskKind::Compaction,
        crate::lifecycle::MaintenanceOutcomeStatus::Completed,
    )
    .with_checkpoint_required(true)
    .with_affected_object_names(vec!["tables/default/l1/rewrite".to_string()])
    .with_effects(1, 4096, false);
    let request =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));

    let outcome = map_maintenance_outcome_for_test(request, &lower);

    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
    assert!(outcome.checkpoint_required());
    assert_eq!(outcome.affected_objects(), 1);
    assert_eq!(outcome.bytes_reclaimed(), 4096);
}

#[test]
fn api_materialization_returns_rewrite_facts() {
    let lower = crate::lifecycle::MaintenanceOutcome::new(
        crate::lifecycle::MaintenanceTaskKind::Materialization,
        crate::lifecycle::MaintenanceOutcomeStatus::Completed,
    )
    .with_affected_object_names(vec!["tables/default/l0/materialized".to_string()])
    .with_effects(1, 2048, false)
    .with_state_changes(1)
    .with_checkpoint_required(true);
    let request = MaintenanceRequest::new(
        MaintenanceTask::Materialize,
        MaintenanceScope::Branch(branch()),
    );

    let outcome = map_maintenance_outcome_for_test(request, &lower);

    assert_eq!(outcome.task(), MaintenanceTask::Materialize);
    assert_eq!(outcome.scope(), MaintenanceScope::Branch(branch()));
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
    assert_eq!(outcome.affected_objects(), 1);
    assert_eq!(outcome.bytes_reclaimed(), 2048);
    assert!(outcome.state_changes() > 0);
    assert!(outcome.checkpoint_required());
}

#[test]
fn api_materialization_uses_stable_handle() {
    let mut runtime = open_runtime();
    runtime
        .commit(&put_batch(b"stable", b"value"))
        .expect("commit parent");
    let child = branch_with(0x73);
    fork_branch(&mut runtime, child);
    let request = MaintenanceRequest::new(
        MaintenanceTask::Materialize,
        MaintenanceScope::Branch(child),
    );

    runtime
        .enqueue_maintenance(&request)
        .expect("enqueue materialization");
    let drain = runtime.drain_maintenance().expect("drain materialization");

    assert_eq!(drain.drained_tasks(), 1);
    assert_eq!(drain.outcomes()[0].task(), MaintenanceTask::Materialize);
    assert_eq!(drain.outcomes()[0].scope(), MaintenanceScope::Branch(child));
    assert_ne!(
        drain.outcomes()[0].status(),
        MaintenanceSummaryStatus::Failed
    );
}

#[test]
fn api_materialization_direct_call_runs_requested_task_not_prior_queue_entry() {
    let mut runtime = open_manual_runtime();
    runtime
        .commit(&put_batch(b"direct-stable", b"value"))
        .expect("commit parent");
    let first_child = branch_with(0x75);
    let second_child = branch_with(0x76);
    fork_branch(&mut runtime, first_child);
    fork_branch(&mut runtime, second_child);
    let queued = MaintenanceRequest::new(
        MaintenanceTask::Materialize,
        MaintenanceScope::Branch(first_child),
    );
    let direct = MaintenanceRequest::new(
        MaintenanceTask::Materialize,
        MaintenanceScope::Branch(second_child),
    );

    runtime
        .enqueue_maintenance(&queued)
        .expect("enqueue first materialization");
    let direct_outcome = runtime
        .maintenance(&direct)
        .expect("run direct materialization");
    let drain = runtime.drain_maintenance().expect("drain remaining task");

    assert_eq!(
        direct_outcome.scope(),
        MaintenanceScope::Branch(second_child)
    );
    assert_eq!(drain.drained_tasks(), 1);
    assert_eq!(
        drain.outcomes()[0].scope(),
        MaintenanceScope::Branch(first_child)
    );
}

#[test]
fn api_rewrite_cache_mode_does_not_call_durable_services() {
    let mut runtime = open_runtime();
    let request =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));

    let outcome = runtime.maintenance(&request).expect("cache compaction");

    // Cache mode has no durable service handles; Deferred is the public
    // boundary signal that the compact request did not enter a durable path.
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(runtime.state(), StorageRuntimeState::Open);
}

/// #3502 Slice D: with an opt-in keep-newer-than retention window, a durable
/// compaction builds the pruning proof and drops versions older than
/// `visible - window` — observable through Slice A: an `as_of` read of the
/// oldest (now pruned) version RAISES, while the latest value still reads.
#[cfg(feature = "localfs")]
#[test]
fn api_opt_in_version_retention_prunes_old_versions() {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_version_retention_window(Some(1));
    let mut runtime = open_durable_runtime_with_options("prune-optin", options);

    // Two batches of three versions, each flushed into its own L0 table — two
    // tables, below the flush-followup pressure threshold, so no compaction
    // races. Then FORCE one compaction (deterministically, at visible =
    // versions[5]) which, under the opt-in keep-newer-than-1 window, prunes
    // versions below `visible - 1`, keeping one below-floor survivor. The
    // oldest version is dropped.
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let mut versions = Vec::new();
    for index in 0..3u8 {
        let summary = runtime
            .commit(&put_batch(b"k", &[b'v', index]))
            .expect("commit version");
        versions.push(summary.commit_version());
    }
    runtime.maintenance(&flush).expect("flush first table");
    for index in 3..6u8 {
        let summary = runtime
            .commit(&put_batch(b"k", &[b'v', index]))
            .expect("commit version");
        versions.push(summary.commit_version());
    }
    runtime.maintenance(&flush).expect("flush second table");
    runtime
        .force_branch_compaction_for_test(branch())
        .expect("force pruning compaction");

    let error = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect_err("oldest version was pruned");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);

    let latest = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::Latest,
        ))
        .expect("latest read");
    assert_eq!(
        latest
            .row()
            .expect("row")
            .value()
            .expect("value")
            .as_bytes(),
        &[b'v', 5]
    );
}

/// R6 (#3801): a foreground pruning compaction never lowers the published
/// floor. The branch carries floor `v5`, above what this window's proof
/// derives (an earlier prune under a narrower window leaves it there before a
/// reopen widens the window), with coverage reaching back to `v4`'s timestamp
/// (a tie at the boundary lets the lower proof pass the coverage check). The
/// forced compaction's proof floor is `visible - 1 = v4`, below the live
/// floor, and it drops the oldest versions. The floor stays `v5`, so `v4`
/// keeps refusing, and the manifest records it across a reopen; with the old
/// install the floor fell to `v4` and `v4` read.
#[cfg(feature = "localfs")]
#[test]
fn test_a_foreground_prune_below_the_live_floor_keeps_reads_below_it_refused() {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_version_retention_window(Some(1))
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let (backend, mut runtime) = open_durable_runtime_with_backend("prune-floor-stays", options);
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let mut commits = Vec::new();
    for index in 0..6u8 {
        commits.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit version"),
        );
        if index == 2 || index == 5 {
            runtime.maintenance(&flush).expect("flush a table");
        }
    }
    runtime
        .set_retained_history_floor_for_test(branch(), commits[5].commit_version())
        .expect("live floor v5");
    runtime
        .set_timestamp_coverage_for_test(
            branch(),
            crate::branch::read::BranchTimestampCoverage::complete_since(
                commits[4].commit_timestamp(),
            ),
        )
        .expect("coverage from v4");

    runtime
        .force_branch_compaction_for_test(branch())
        .expect("force pruning compaction");

    let assert_floor_holds = |runtime: &StorageRuntime<'_>, when: &str| {
        assert_eq!(
            runtime
                .retained_history_floor_for_test(branch())
                .expect("floor"),
            Some(commits[5].commit_version()),
            "{when}"
        );
        let error = runtime
            .read_point(&PointReadRequest::new(
                branch(),
                engine_space(),
                api_key(b"k"),
                ReadBound::AtVersion(commits[4].commit_version()),
            ))
            .expect_err("v4 is below the live floor");
        assert_eq!(
            error.class(),
            StorageApiErrorClass::HistoryUnavailable,
            "{when}"
        );
        assert_eq!(
            error.code(),
            "history_unavailable.storage_api.retained",
            "{when}"
        );
    };
    assert_floor_holds(&runtime, "after the compaction");
    runtime.close().expect("close");
    let runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("reopen")
        .into_runtime();
    assert_floor_holds(&runtime, "after a reopen");
}

/// #3502 Slice D control: the default `KeepAll` policy never prunes — the
/// oldest version still reads exactly after a compaction.
#[cfg(feature = "localfs")]
#[test]
fn api_default_keep_all_retention_keeps_old_versions() {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard);
    let mut runtime = open_durable_runtime_with_options("prune-keepall", options);

    let mut versions = Vec::new();
    for index in 0..6u8 {
        let summary = runtime
            .commit(&put_batch(b"k", &[b'v', index]))
            .expect("commit version");
        versions.push(summary.commit_version());
        runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch()),
            ))
            .expect("flush");
    }
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Compact,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("compact keeps all");

    let outcome = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect("oldest version retained under KeepAll");
    assert_eq!(
        outcome
            .row()
            .expect("row")
            .value()
            .expect("value")
            .as_bytes(),
        &[b'v', 0]
    );
}

/// #3524 (was #3520): opting into `KeepRecentVersions` on a REOPENED `KeepAll`
/// database must PRUNE. A reopened branch used to recover `Unknown` timestamp
/// coverage (only a born-in-process branch got `mark_complete_from_birth`; the
/// manifest persists the version floor but not coverage), so the pruning proof
/// could never be attested and retention silently no-op'd for the whole session
/// (#3520 turned the hard failure into a graceful skip; this makes it actually
/// prune). Recovery now re-establishes coverage from the durable state — a
/// never-pruned branch recovers `Complete` — so a post-reopen compaction prunes
/// below the floor and an `as_of` read of the oldest version RAISES.
#[cfg(feature = "localfs")]
#[test]
fn test_retention_optin_on_reopened_db_prunes_after_coverage_reestablished() {
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    // A KeepAll durable database with some flushed history, cleanly closed.
    let (backend, mut runtime) = open_durable_runtime_with_backend(
        "retention-reopen-prunes",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let mut versions = Vec::new();
    for index in 0..3u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit")
                .commit_version(),
        );
    }
    runtime.maintenance(&flush).expect("flush before close");
    runtime.close().expect("clean close");
    drop(runtime);

    // Reopen the same store WITH an opt-in retention window, then write, flush
    // and force a compaction. Recovery re-established `Complete` coverage (the
    // branch was never pruned), so the compaction prunes below the floor.
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_version_retention_window(Some(1)),
        backend,
    )
    .expect("reopen with retention window")
    .into_runtime();
    // Confirm the oldest version is RETAINED right after reopen (nothing pruned
    // yet). This also seeds the retained-timeline index from data rows (#3519),
    // so the post-compaction read below raises only if pruning actually dropped
    // the version — not because the timeline index could not resolve it.
    let before = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect("oldest version retained right after reopen");
    assert_eq!(
        before
            .row()
            .expect("row")
            .value()
            .expect("value")
            .as_bytes(),
        &[b'v', 0]
    );
    for index in 3..6u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit after reopen")
                .commit_version(),
        );
    }
    runtime.maintenance(&flush).expect("flush after reopen");
    runtime
        .force_branch_compaction_for_test(branch())
        .expect("compaction");
    // Coverage was re-established on reopen, so the compaction pruned and
    // published a retained-history floor (the canonical "pruning fired" signal).
    assert!(
        runtime
            .retained_history_floor_for_test(branch())
            .expect("floor query")
            .is_some(),
        "reopened retention must re-establish coverage and publish a pruning floor",
    );

    // The oldest version was pruned below the published floor — an `as_of` read
    // of it RAISES. (Before the coverage fix, pruning was skipped and it read.)
    let error = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect_err("oldest version was pruned after reopen");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);

    // The latest value still reads.
    let latest = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::Latest,
        ))
        .expect("latest read");
    assert_eq!(
        latest
            .row()
            .expect("row")
            .value()
            .expect("value")
            .as_bytes(),
        &[b'v', 5]
    );
}

/// #3502 Slice D2: the shared-table safety gate. A COW fork re-references one
/// of the branch's L0 tables, lifting its reference count to 2 while a later
/// table stays branch-private (count 1) — a MIXED snapshot. The whole-branch
/// gate requires EVERY referenced table to be unshared, so it refuses pruning
/// wholesale, and the oldest version survives the compaction: a fork's
/// inherited reads are never rewritten out from under it. The mixed snapshot
/// (not two shared tables) is deliberate — it distinguishes the `all`-tables
/// gate from an `any`-table one, which would wrongly prune on the private
/// table alone. This is the multi-branch case the single-branch count proxy
/// rejected wholesale; the derived check refuses only the genuinely shared
/// branch.
#[cfg(feature = "localfs")]
#[test]
fn api_shared_tables_block_version_pruning() {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_version_retention_window(Some(1));
    let mut runtime = open_durable_runtime_with_options("prune-shared", options);

    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let mut versions = Vec::new();
    for index in 0..3u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit version")
                .commit_version(),
        );
    }
    runtime.maintenance(&flush).expect("flush first table");

    // Fork BEFORE the second flush: the child inherits only the first table, so
    // that table's reference count is 2 (shared) while the second stays 1
    // (branch-private) — a mixed snapshot.
    fork_branch(&mut runtime, branch_with(0xC5));

    for index in 3..6u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit version")
                .commit_version(),
        );
    }
    runtime.maintenance(&flush).expect("flush second table");

    runtime
        .force_branch_compaction_for_test(branch())
        .expect("force compaction (pruning refused while shared)");

    // The oldest version is retained: had the gate mis-judged the shared
    // tables as prunable, this read would raise `HistoryUnavailable`.
    let outcome = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect("oldest version retained while tables are shared");
    assert_eq!(
        outcome
            .row()
            .expect("row")
            .value()
            .expect("value")
            .as_bytes(),
        &[b'v', 0]
    );
}

/// #3502 / #3509: forking below a published retained-history floor RAISES,
/// mirroring the read-path contract — a fork at an unavailable version must not
/// silently inherit pruned tables and read absent history for keys whose
/// sub-floor versions were dropped. A fork exactly AT the floor, and above it,
/// still succeeds (the floor version is retained, CMP-002). The fork path
/// otherwise validates only the never-pruned timeline bounds, so the timeline
/// check passes for a below-floor version and this data-floor gate is what
/// refuses it.
#[test]
fn api_fork_below_retained_history_floor_is_rejected() {
    let mut runtime = open_runtime();
    let mut versions = Vec::new();
    for index in 0..3u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit version")
                .commit_version(),
        );
    }
    // Publish a retained-history floor at the middle version (what pruning does).
    runtime
        .set_retained_history_floor_for_test(branch(), versions[1])
        .expect("set retained history floor");

    // Below the floor: the fork is refused (its child would read absent history).
    let error = runtime
        .branch(&BranchRequest::new(
            branch_with(0xC1),
            BranchAction::ForkAtVersion {
                source: branch(),
                version: versions[0],
            },
            Some(BranchGeneration::new(1)),
        ))
        .expect_err("fork below the retained floor is rejected");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);

    // Exactly AT the floor still forks — the floor version is retained.
    runtime
        .branch(&BranchRequest::new(
            branch_with(0xC2),
            BranchAction::ForkAtVersion {
                source: branch(),
                version: versions[1],
            },
            Some(BranchGeneration::new(1)),
        ))
        .expect("fork at the floor succeeds");

    // Above the floor still forks.
    runtime
        .branch(&BranchRequest::new(
            branch_with(0xC3),
            BranchAction::ForkAtVersion {
                source: branch(),
                version: versions[2],
            },
            Some(BranchGeneration::new(1)),
        ))
        .expect("fork above the floor succeeds");
}

/// #3515: a fork child INHERITS the source's retained-history floor. Forking at
/// or above the floor is legal (D2), but the resulting child must still refuse
/// an at-version read below the inherited floor — otherwise a legal fork
/// launders history the source legally pruned. The child at/above the floor
/// still reads, and a grandchild fork below the inherited floor is refused.
#[cfg(feature = "localfs")]
#[test]
fn test_fork_child_inherits_retained_history_floor() {
    let mut runtime = open_durable_runtime_with_options(
        "fork-inherits-floor",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let mut versions = Vec::new();
    for index in 0..4u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit version")
                .commit_version(),
        );
    }
    // Seal the versions into owned tables so the COW historical fork can
    // reference them, then publish a floor at versions[2] (what pruning does).
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("flush");
    runtime
        .set_retained_history_floor_for_test(branch(), versions[2])
        .expect("set retained history floor");

    // A LEGAL fork at the latest version (>= floor) succeeds.
    let child = branch_with(0xD1);
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkAtVersion {
                source: branch(),
                version: versions[3],
            },
            Some(BranchGeneration::new(1)),
        ))
        .expect("legal fork at/above the floor");

    // The child inherited the floor: an at-version read below it RAISES rather
    // than serving history the source legally pruned.
    let error = runtime
        .read_point(&PointReadRequest::new(
            child,
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect_err("child must refuse below-inherited-floor history");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);

    // Direction control: at/above the inherited floor the child still reads.
    let ok = runtime
        .read_point(&PointReadRequest::new(
            child,
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[3]),
        ))
        .expect("child reads at/above the inherited floor");
    assert_eq!(
        ok.row().expect("row").value().expect("value").as_bytes(),
        &[b'v', 3]
    );

    // And a grandchild fork below the inherited floor is refused (the child
    // carries a real floor now, so D2's guard fires for its descendants too).
    let grandchild_error = runtime
        .branch(&BranchRequest::new(
            branch_with(0xD2),
            BranchAction::ForkAtVersion {
                source: child,
                version: versions[0],
            },
            Some(BranchGeneration::new(1)),
        ))
        .expect_err("grandchild fork below the inherited floor is refused");
    assert_eq!(
        grandchild_error.class(),
        StorageApiErrorClass::HistoryUnavailable
    );
}

/// #3515: fork-CURRENT (not just fork-at-version) inherits the floor too. The
/// fix lives in both COW constructors; this covers `fork_into_empty_child`.
#[cfg(feature = "localfs")]
#[test]
fn test_fork_current_child_inherits_retained_history_floor() {
    let mut runtime = open_durable_runtime_with_options(
        "fork-current-inherits-floor",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let mut versions = Vec::new();
    for index in 0..4u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit version")
                .commit_version(),
        );
    }
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("flush");
    runtime
        .set_retained_history_floor_for_test(branch(), versions[2])
        .expect("set retained history floor");

    // Fork the source at its current head (fork_into_empty_child).
    fork_branch(&mut runtime, branch_with(0xD5));

    let error = runtime
        .read_point(&PointReadRequest::new(
            branch_with(0xD5),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect_err("fork-current child must refuse below-inherited-floor history");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
}

#[cfg(feature = "localfs")]
fn pruning_options() -> StorageOpenOptions {
    StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_version_retention_window(Some(1))
}

/// Commits `count` versions of `k` on `branch_id`, flushing every third, and
/// returns them.
#[cfg(feature = "localfs")]
fn commit_flushed_versions(
    runtime: &mut StorageRuntime<'static>,
    branch_id: BranchId,
    count: u8,
) -> Vec<CommitVersion> {
    let flush =
        MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch_id));
    let mut versions = Vec::new();
    for index in 0..count {
        let batch = CommitBatch::new(
            branch_id,
            vec![CommitMutation::Put {
                storage_space: engine_space(),
                key: api_key(b"k"),
                value: StorageValue::new(vec![b'v', index]),
                ttl: None,
            }],
            CommitOptions::default(),
        )
        .expect("valid put batch");
        versions.push(runtime.commit(&batch).expect("commit").commit_version());
        if index % 3 == 2 {
            runtime.maintenance(&flush).expect("flush");
        }
    }
    versions
}

#[cfg(feature = "localfs")]
fn fork(runtime: &StorageRuntime<'static>, destination: BranchId, action: BranchAction) {
    runtime
        .branch(&BranchRequest::new(
            destination,
            action,
            Some(BranchGeneration::new(1)),
        ))
        .expect("legal fork at or above the floor");
}

#[cfg(feature = "localfs")]
fn assert_floor_holds(
    runtime: &StorageRuntime<'static>,
    branch_id: BranchId,
    floor: CommitVersion,
    below: CommitVersion,
    label: &str,
) {
    assert_eq!(
        runtime
            .retained_history_floor_for_test(branch_id)
            .expect("branch floor"),
        Some(floor),
        "{label}: the floor survives recovery"
    );
    let error = runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(below),
        ))
        .expect_err("below the floor");
    assert_eq!(
        error.class(),
        StorageApiErrorClass::HistoryUnavailable,
        "{label}"
    );
}

/// #3515/#3794: a fork child inherits its source's retained-history floor, and
/// the floor PERSISTS across reopen — after a clean close and after a crash — so
/// a read below it on the child still raises (MVCC-009) and a read at it answers.
/// It holds for a copy-on-write child and for a historical fork at the floor,
/// both of which publish a manifest at the fork, and for a fork past the depth
/// limit, of a chain grown from the source (#3913), whose source materializes
/// its deepest layer first (#3917). The floor comes from a real prune: it
/// rides the manifest's retained-history extension with the timestamp coverage
/// that attests it, so a floor set without coverage (the test seam) is never
/// durable and would prove nothing — this test once passed only because the
/// child's timeline was lost too (#3792).
#[cfg(feature = "localfs")]
#[test]
fn test_fork_child_inherited_floor_persists_across_reopen() {
    for crash in [false, true] {
        let root = temp_dir_for_api_test("fork-floor-persist");
        let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
        let mut runtime = StorageRuntime::open_with_backend(pruning_options(), backend)
            .expect("open durable runtime")
            .into_runtime();
        let versions = commit_flushed_versions(&mut runtime, branch(), 6);
        runtime
            .force_branch_compaction_for_test(branch())
            .expect("force pruning compaction");
        let floor = runtime
            .retained_history_floor_for_test(branch())
            .expect("source floor")
            .expect("the compaction pruned");
        let child = branch_with(0xD3);
        let historical = branch_with(0xD5);
        let past_limit = branch_with(0xD6);
        fork(
            &runtime,
            child,
            BranchAction::ForkCurrent { source: branch() },
        );
        let deepest = grow_chain_to_depth_limit(&mut runtime, branch(), 0xA1);
        fork(
            &runtime,
            past_limit,
            BranchAction::ForkCurrent { source: deepest },
        );
        assert_eq!(
            chain_depth(&runtime, past_limit),
            crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers(),
            "past the limit: a chain over the materialized source"
        );
        assert!(
            table_manifest_file(&root, past_limit).exists(),
            "the fork publishes its manifest at the fork"
        );
        fork(
            &runtime,
            historical,
            BranchAction::ForkAtVersion {
                source: branch(),
                version: floor,
            },
        );
        if !crash {
            runtime.close().expect("clean close");
        }
        drop(runtime);
        let runtime =
            reopen_after_drop(|| StorageRuntime::open_with_backend(pruning_options(), backend))
                .expect("reopen")
                .into_runtime();
        for (label, forked) in [
            ("child", child),
            ("historical", historical),
            ("past the limit", past_limit),
        ] {
            assert_floor_holds(
                &runtime,
                forked,
                floor,
                versions[0],
                &format!("crash={crash} {label}"),
            );
            // #3792: the floor version itself is on the child's timeline again
            // (it was flushed, and replay records flushed commits' stamps).
            let at_floor = runtime
                .read_point(&PointReadRequest::new(
                    forked,
                    engine_space(),
                    api_key(b"k"),
                    ReadBound::AtVersion(floor),
                ))
                .expect("a read at the floor answers");
            let written = versions
                .iter()
                .position(|version| *version == floor)
                .expect("the floor is a committed version");
            assert_eq!(
                at_floor
                    .row()
                    .and_then(|row| row.value().map(|value| value.as_bytes().to_vec())),
                Some(vec![b'v', u8::try_from(written).expect("small index")]),
                "crash={crash} {label}: the value written at the floor"
            );
        }
    }
}

/// #3822: opens a pruning database on `backend`, optionally with a
/// generated-artifact budget too small for any table write.
#[cfg(feature = "localfs")]
fn open_pruning(
    backend: &'static StorageBackend,
    over_budget: bool,
) -> StorageApiResult<StorageRuntime<'static>> {
    let mut options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
        .with_version_retention_window(Some(1));
    if over_budget {
        let parts = crate::lifecycle::StorageRuntimeBudgetParts {
            generated_artifact_bytes: 64,
            ..Default::default()
        };
        options = options.with_storage_budget_for_test(
            crate::lifecycle::StorageRuntimeBudget::from_parts(parts).expect("budget"),
        );
    }
    StorageRuntime::open_with_backend(options, backend)
        .map(crate::api::StorageOpenOutcome::into_runtime)
}

/// [`open_pruning`] with maintenance run inline. For a test that forces a
/// compaction and reads the floor it left: no background worker can hold the
/// branch's publish slot (the compaction defers) or claim the queued
/// compaction (the forced run finds no task) between the test's steps.
#[cfg(feature = "localfs")]
fn open_pruning_inline(
    backend: &'static StorageBackend,
) -> StorageApiResult<StorageRuntime<'static>> {
    StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
            .with_version_retention_window(Some(1))
            .with_maintenance_scheduling_policy(
                crate::api::StorageMaintenanceSchedulingPolicy::DeterministicInline,
            ),
        backend,
    )
    .map(crate::api::StorageOpenOutcome::into_runtime)
}

#[cfg(feature = "localfs")]
fn flush_branch(runtime: &mut StorageRuntime<'static>, branch_id: BranchId) {
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch_id),
        ))
        .expect("flush");
}

/// #3822/#3913: every fork in a chain over a pruned source takes the source's
/// retained-history floor, and keeps it across crashes. Its rows are the
/// versions the source kept, so without the floor a child answered a read
/// below it with nothing (MVCC-009). Here the source prunes and a copy-on-write
/// child inherits its floor and flushes a table of its own; a fork of that
/// child references the two-layer chain and takes the floor too, its fork-time
/// manifest carrying it even over the generated-artifact budget (it writes no
/// table); and a fork of that fork does the same. The process crashes; the floor holds after the reopen, and
/// again after the middle child commits, flushes and the process crashes once
/// more.
#[cfg(feature = "localfs")]
#[test]
fn test_every_fork_in_a_chain_takes_its_sources_floor() {
    let root = temp_dir_for_api_test("chain-fork-floor");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let layered = branch_with(0xD8);
    let middle = branch_with(0xD9);
    let grandchild = branch_with(0x10);
    let (versions, floor) = {
        let mut runtime = open_pruning(backend, false).expect("open");
        let versions = commit_flushed_versions(&mut runtime, branch(), 6);
        runtime
            .force_branch_compaction_for_test(branch())
            .expect("force pruning compaction");
        let floor = runtime
            .retained_history_floor_for_test(branch())
            .expect("source floor")
            .expect("the compaction pruned");
        fork(
            &runtime,
            layered,
            BranchAction::ForkCurrent { source: branch() },
        );
        // An owned table on `layered`, so a fork of it inherits two layers.
        runtime
            .commit(&put_batch_for(layered, b"own-layered", b"l"))
            .expect("commit on the layered child");
        flush_branch(&mut runtime, layered);
        (versions, floor)
        // Dropped without a close: a crash.
    };
    {
        let runtime =
            reopen_after_drop(|| open_pruning(backend, true)).expect("reopen over budget");
        fork(
            &runtime,
            middle,
            BranchAction::ForkCurrent { source: layered },
        );
        assert!(
            table_manifest_file(&root, middle).exists(),
            "a fork of a fork publishes its manifest at the fork"
        );
        assert_eq!(chain_depth(&runtime, middle), 2);
        assert_floor_holds(&runtime, middle, floor, versions[0], "at the fork");
        fork(
            &runtime,
            grandchild,
            BranchAction::ForkCurrent { source: middle },
        );
        assert!(
            table_manifest_file(&root, grandchild).exists(),
            "a fork of a fork of a fork publishes its manifest at the fork"
        );
        assert_eq!(chain_depth(&runtime, grandchild), 2);
        assert_floor_holds(
            &runtime,
            grandchild,
            floor,
            versions[0],
            "grandchild at the fork",
        );
        // Dropped without a close: a crash.
    }
    {
        let mut runtime = reopen_after_drop(|| open_pruning(backend, false)).expect("reopen");
        assert_floor_holds(&runtime, middle, floor, versions[0], "middle");
        assert_floor_holds(&runtime, grandchild, floor, versions[0], "grandchild");
        runtime
            .commit(&put_batch_for(middle, b"own", b"o"))
            .expect("commit on the middle child");
        flush_branch(&mut runtime, middle);
        // Dropped without a close: a crash.
    }
    let runtime = reopen_after_drop(|| open_pruning(backend, false)).expect("reopen");
    assert_floor_holds(&runtime, middle, floor, versions[0], "flushed");
    assert_floor_holds(&runtime, grandchild, floor, versions[0], "grandchild again");
    assert_eq!(chain_depth(&runtime, grandchild), 2);
}

#[cfg(feature = "localfs")]
pub(super) fn chain_depth(runtime: &StorageRuntime<'static>, branch_id: BranchId) -> usize {
    runtime
        .branch_source_layout_for_test(branch_id)
        .expect("branch layout")
        .inherited_layers()
}

/// #3913: grows a chain of copy-on-write forks from `root` to the depth limit,
/// each fork owning one flushed table, and returns the deepest; a fork of it
/// would pass the limit. The forks take the ids from `first_byte` on.
#[cfg(feature = "localfs")]
pub(super) fn grow_chain_to_depth_limit(
    runtime: &mut StorageRuntime<'static>,
    root: BranchId,
    first_byte: u8,
) -> BranchId {
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let mut source = root;
    for step in 0..limit {
        let byte = first_byte + u8::try_from(step).expect("a small depth limit");
        let child = branch_with(byte);
        fork(runtime, child, BranchAction::ForkCurrent { source });
        runtime
            .commit(&put_batch_for(child, b"own", &[byte]))
            .expect("commit on a chain child");
        flush_branch(runtime, child);
        source = child;
    }
    assert_eq!(chain_depth(runtime, source), limit);
    source
}

/// How long [`materialize_all_layers`] waits out deferrals. Generous: a
/// background publish on a loaded CI runner can hold a slot for a while, and
/// the wait ends as soon as the chain is gone.
#[cfg(feature = "localfs")]
const MATERIALIZE_ALL_LAYERS_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

/// Materializes every inherited layer of `branch_id` with explicit
/// `Materialize` tasks, the only way a chain materializes (COW-009). Each
/// retires one layer, or defers while a background manifest publish holds the
/// branch's slot. That publish frees the slot only once it takes the runtime
/// lock, which a retry would re-take at once, so a deferral waits for the
/// background workers to go idle before the retry. Any other outcome fails the
/// test.
#[cfg(feature = "localfs")]
pub(super) fn materialize_all_layers(runtime: &mut StorageRuntime<'static>, branch_id: BranchId) {
    let deadline = std::time::Instant::now() + MATERIALIZE_ALL_LAYERS_BUDGET;
    while chain_depth(runtime, branch_id) > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "{} layers left after {MATERIALIZE_ALL_LAYERS_BUDGET:?}",
            chain_depth(runtime, branch_id)
        );
        let outcome = runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Materialize,
                MaintenanceScope::Branch(branch_id),
            ))
            .expect("materialize");
        match outcome.status() {
            MaintenanceSummaryStatus::Completed => {}
            MaintenanceSummaryStatus::Deferred => {
                runtime.wait_background_idle_for_test();
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            status => panic!("a materialization ended {status:?}: {outcome:?}"),
        }
    }
}

/// #3917: the byte the depth-limit tests' chains start at.
#[cfg(feature = "localfs")]
const FIRST_LINK: u8 = 0xA1;

/// #3917: the byte of the deepest link [`grow_chain_to_depth_limit`] forks
/// from [`FIRST_LINK`].
#[cfg(feature = "localfs")]
fn deepest_link_byte() -> u8 {
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    FIRST_LINK + u8::try_from(limit - 1).expect("a small depth limit")
}

/// #3917: the chain [`grow_chain_to_depth_limit`] builds from a root holding
/// `root`, read from `branch_id`: the root's row, from the deepest layer, and
/// the deepest link's `own` row, from the nearest.
#[cfg(feature = "localfs")]
fn assert_reads_the_chain(runtime: &StorageRuntime<'_>, branch_id: BranchId, label: &str) {
    assert_eq!(
        latest_value(runtime, branch_id, b"root").as_deref(),
        Some(&b"r"[..]),
        "{label}: the root's row"
    );
    assert_eq!(
        latest_value(runtime, branch_id, b"own").as_deref(),
        Some(&[deepest_link_byte()][..]),
        "{label}: the deepest link's row"
    );
}

/// #3917: a fork whose source's chain would pass the depth limit materializes
/// the source's deepest layer, then references the shorter chain. The child
/// copies no row: it is a chain at the limit, and the source, one layer
/// shorter, keeps every row it read. Both read the chain before and after a
/// crash.
#[cfg(feature = "localfs")]
#[test]
fn test_a_fork_past_the_depth_limit_materializes_its_sources_deepest_layer() {
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(temp_dir_for_api_test(
        "fork-past-the-depth-limit",
    )));
    let open = || {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    StorageMaintenanceSchedulingPolicy::DeterministicInline,
                ),
            backend,
        )
        .map(crate::api::StorageOpenOutcome::into_runtime)
    };
    let child = branch_with(0xC1);
    let source = {
        let mut runtime = open().expect("open");
        runtime
            .commit(&put_batch(b"root", b"r"))
            .expect("commit on the root");
        let source = grow_chain_to_depth_limit(&mut runtime, branch(), FIRST_LINK);
        fork(&runtime, child, BranchAction::ForkCurrent { source });
        assert_eq!(chain_depth(&runtime, child), limit, "the child is a chain");
        assert_eq!(chain_depth(&runtime, source), limit - 1, "the source");
        assert_reads_the_chain(&runtime, source, "the source");
        assert_reads_the_chain(&runtime, child, "the child");
        source
        // Dropped without a close: a crash.
    };
    let runtime = reopen_after_drop(open).expect("reopen");
    assert_eq!(
        chain_depth(&runtime, child),
        limit,
        "the child after a crash"
    );
    assert_eq!(
        chain_depth(&runtime, source),
        limit - 1,
        "the source after a crash"
    );
    assert_reads_the_chain(&runtime, source, "the source after a crash");
    assert_reads_the_chain(&runtime, child, "the child after a crash");
}

/// #3917: a fork past the depth limit whose source materialization the
/// generated-artifact budget refuses (here, a tiny one) fails the fork with
/// the budget's error. It names no child, and the source keeps its chain and
/// every row, across a crash too. Before, the fork kept a volatile copy.
#[cfg(feature = "localfs")]
#[test]
fn test_a_fork_past_the_depth_limit_over_the_artifact_budget_fails_cleanly() {
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(temp_dir_for_api_test(
        "fork-past-the-depth-limit-over-budget",
    )));
    let child = branch_with(0xC2);
    let source = {
        let mut runtime = open_pruning(backend, false).expect("open");
        runtime
            .commit(&put_batch(b"root", b"r"))
            .expect("commit on the root");
        grow_chain_to_depth_limit(&mut runtime, branch(), FIRST_LINK)
        // Dropped without a close: a crash, so the reopen decodes no
        // checkpoint the budget would refuse.
    };
    {
        // Every row is in a table, so the fork flushes nothing: only its
        // materialization writes, and the budget refuses it.
        let runtime =
            reopen_after_drop(|| open_pruning(backend, true)).expect("reopen over the budget");
        let error = runtime
            .branch(&BranchRequest::new(
                child,
                BranchAction::ForkCurrent { source },
                Some(BranchGeneration::new(1)),
            ))
            .expect_err("the source's materialization is over the artifact budget");
        assert_eq!(
            error.class(),
            StorageApiErrorClass::ResourceExhausted,
            "{error:?}"
        );
        assert!(
            runtime.branch_source_layout_for_test(child).is_err(),
            "the failed fork named no child"
        );
        assert_eq!(
            chain_depth(&runtime, source),
            limit,
            "the source keeps its chain"
        );
        assert_reads_the_chain(&runtime, source, "the source");
        // Direction control: a fork of the link above, whose chain fits,
        // materializes nothing and lands under the same budget, so the
        // refusal is the materialization's, not the flush's or a publish's.
        runtime
            .branch(&BranchRequest::new(
                branch_with(0xC4),
                BranchAction::ForkCurrent {
                    source: branch_with(deepest_link_byte() - 1),
                },
                Some(BranchGeneration::new(1)),
            ))
            .expect("a fork whose chain fits lands over the budget");
        // Dropped without a close: a crash.
    }
    let runtime = reopen_after_drop(|| open_pruning(backend, true)).expect("reopen");
    assert!(runtime.branch_source_layout_for_test(child).is_err());
    assert_eq!(chain_depth(&runtime, source), limit);
    assert_reads_the_chain(&runtime, source, "the source after a crash");
}

/// #3917: a background materialization of the source, built off the lock,
/// installs over the layer it read. A fork past the depth limit in the
/// meantime waits it out rather than materializing that layer itself, which
/// would write the outputs the build wrote. Once the build installs, the
/// source's chain fits and the fork references it.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_fork_past_the_depth_limit_waits_out_its_sources_materialization() {
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(temp_dir_for_api_test(
        "fork-waits-out-source-materialization",
    )));
    let mut runtime = open_pruning_inline(backend).expect("open");
    runtime
        .commit(&put_batch(b"root", b"r"))
        .expect("commit on the root");
    let source = grow_chain_to_depth_limit(&mut runtime, branch(), FIRST_LINK);
    let child = branch_with(0xC3);
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(
        runtime
            .built_worker_for_test(
                crate::api::runtime::ParkedBuild::Materialization(source),
                held_tx,
                proceed_rx,
            )
            .expect("a durable runtime"),
    );
    held_rx
        .recv()
        .expect("the source's materialization is built and not yet installed");
    let request = BranchRequest::new(
        child,
        BranchAction::ForkCurrent { source },
        Some(BranchGeneration::new(1)),
    );
    let runtime = &runtime;
    std::thread::scope(|scope| {
        let fork = scope.spawn(|| runtime.branch(&request));
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            !fork.is_finished(),
            "the fork waits while the source's materialization is building"
        );
        proceed_tx.send(()).expect("the worker waits to install");
        fork.join()
            .expect("fork thread")
            .expect("the fork lands once the materialization does");
    });
    worker.join().expect("worker thread");
    let failures = runtime
        .maintenance_status()
        .expect("maintenance status")
        .recent_failures();
    assert!(
        failures.is_empty(),
        "no materialization failed: {failures:?}"
    );
    assert_eq!(chain_depth(runtime, source), limit - 1, "the build's layer");
    assert_eq!(chain_depth(runtime, child), limit, "the child is a chain");
    assert_reads_the_chain(runtime, child, "the child");
}

/// #3917: in cache mode too, a fork past the depth limit materializes its
/// source's deepest layer instead of copying the chain into the child.
#[cfg(feature = "localfs")]
#[test]
fn test_a_cache_fork_past_the_depth_limit_materializes_its_sources_deepest_layer() {
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let mut runtime = open_runtime();
    runtime
        .commit(&put_batch(b"root", b"r"))
        .expect("commit on the root");
    let source = grow_chain_to_depth_limit(&mut runtime, branch(), FIRST_LINK);
    let child = branch_with(0xC1);
    fork(&runtime, child, BranchAction::ForkCurrent { source });
    assert_eq!(chain_depth(&runtime, child), limit, "the child is a chain");
    assert_eq!(chain_depth(&runtime, source), limit - 1, "the source");
    assert_reads_the_chain(&runtime, source, "the source");
    assert_reads_the_chain(&runtime, child, "the child");
}

/// A copy-on-write fork of `source` into `child` whose every layer an
/// explicit `Materialize` then retires: a layer-less child, durable from its
/// manifest, that the open rebuilds from its source (#3822, DUR-008). Since
/// #3917 no fork copies, so this is how such a child arises.
#[cfg(feature = "localfs")]
fn fork_a_layer_less_child(
    runtime: &mut StorageRuntime<'static>,
    root: &std::path::Path,
    source: BranchId,
    child: BranchId,
) {
    fork(runtime, child, BranchAction::ForkCurrent { source });
    materialize_all_layers(runtime, child);
    assert!(
        table_manifest_file(root, child).exists(),
        "a layer-less child is durable from its manifest"
    );
}

/// #3822, direction control: a layer-less fork child keeps the versions it
/// holds after its source prunes them. The open's rebuild finds every source
/// row the child needs already held (`stable` survives the prune; `k`'s
/// forked version does not), adds nothing, and so the child keeps its own
/// floor (none: its source had not pruned at the fork) rather than taking the
/// source's, across a crash.
#[cfg(feature = "localfs")]
#[test]
fn test_a_durable_fork_child_keeps_versions_its_source_prunes_later() {
    let root = temp_dir_for_api_test("durable-fork-keeps-history");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let durable = branch_with(0xDA);
    let source = branch();
    let forked = {
        let mut runtime = open_pruning_inline(backend).expect("open");
        let forked = runtime
            .commit(&put_batch_for(source, b"k", b"forked"))
            .expect("commit")
            .commit_version();
        runtime
            .commit(&put_batch_for(source, b"stable", b"s"))
            .expect("commit");
        fork_a_layer_less_child(&mut runtime, &root, source, durable);
        commit_flushed_versions(&mut runtime, source, 6);
        runtime
            .force_branch_compaction_for_test(source)
            .expect("force pruning compaction");
        assert!(
            runtime
                .retained_history_floor_for_test(source)
                .expect("source floor")
                .is_some_and(|floor| floor > forked),
            "the source pruned the version the child forked with"
        );
        forked
        // Dropped without a close: a crash.
    };
    let runtime = reopen_after_drop(|| open_pruning_inline(backend)).expect("reopen");
    assert!(
        runtime
            .retained_history_floor_for_test(source)
            .expect("source floor")
            .is_some(),
        "the source keeps its floor"
    );
    assert_eq!(
        runtime
            .retained_history_floor_for_test(durable)
            .expect("child floor"),
        None,
        "the child keeps its own floor"
    );
    let at_fork = runtime
        .read_point(&PointReadRequest::new(
            durable,
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(forked),
        ))
        .expect("the child still holds the version");
    assert_eq!(
        at_fork
            .row()
            .and_then(|row| row.value().map(|value| value.as_bytes().to_vec())),
        Some(b"forked".to_vec()),
        "the child answers the version its source pruned"
    );
}

/// #3822, direction control: a layer-less fork child that pruned keeps its
/// own floor even when the rebuild adds rows to it. The child overwrites
/// `stable` and prunes, dropping the version it held from the fork; its
/// source never touches `stable` and prunes later, to a higher floor, keeping
/// that version. The open's rebuild re-adds it to the child (#3824). The
/// child's own floor already covers what it lacks, so it must not take the
/// source's and refuse the versions between the two floors, which it holds.
#[cfg(feature = "localfs")]
#[test]
fn test_a_durable_fork_child_that_pruned_keeps_its_own_floor() {
    let root = temp_dir_for_api_test("durable-fork-keeps-own-floor");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let durable = branch_with(0xDC);
    let source = branch();
    let child_floor = {
        let mut runtime = open_pruning_inline(backend).expect("open");
        runtime
            .commit(&put_batch_for(source, b"k", b"forked"))
            .expect("commit");
        runtime
            .commit(&put_batch_for(source, b"stable", b"s"))
            .expect("commit");
        fork_a_layer_less_child(&mut runtime, &root, source, durable);
        runtime
            .commit(&put_batch_for(durable, b"stable", b"overwritten"))
            .expect("commit on the child");
        commit_flushed_versions(&mut runtime, durable, 6);
        runtime
            .force_branch_compaction_for_test(durable)
            .expect("force the child's pruning compaction");
        let child_floor = runtime
            .retained_history_floor_for_test(durable)
            .expect("child floor")
            .expect("the child pruned");
        commit_flushed_versions(&mut runtime, source, 6);
        runtime
            .force_branch_compaction_for_test(source)
            .expect("force the source's pruning compaction");
        assert!(
            runtime
                .retained_history_floor_for_test(source)
                .expect("source floor")
                .is_some_and(|floor| floor > child_floor),
            "the source pruned to a higher floor than the child"
        );
        child_floor
        // Dropped without a close: a crash.
    };
    let runtime = reopen_after_drop(|| open_pruning_inline(backend)).expect("reopen");
    assert_eq!(
        runtime
            .retained_history_floor_for_test(durable)
            .expect("child floor"),
        Some(child_floor),
        "the child keeps its own floor"
    );
    runtime
        .read_point(&PointReadRequest::new(
            durable,
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(child_floor),
        ))
        .expect("the child answers a version at its own floor");
}

/// #3516: explicit compaction (`maintenance(Compact)` → the fixed-point drain)
/// must apply the database's configured table codec, not silently rewrite
/// uncompressed. Highly compressible data compacted under the default Zstd
/// config produces far smaller table bytes than the same data compacted under
/// an Uncompressed config — proving the drain honors the codec (regression for
/// #3499/#3492, which shipped compression on flush + the flush-followup and
/// background compaction paths but not the fixed-point drain).
#[cfg(feature = "localfs")]
#[test]
fn test_explicit_compaction_applies_configured_codec() {
    fn table_bytes(root: &std::path::Path) -> u64 {
        let mut total = 0u64;
        let mut stack = vec![root.join("tables")];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                match entry.file_type() {
                    Ok(file_type) if file_type.is_dir() => stack.push(entry.path()),
                    Ok(_) => {
                        if let Ok(meta) = entry.metadata() {
                            total = total.saturating_add(meta.len());
                        }
                    }
                    Err(_) => {}
                }
            }
        }
        total
    }
    fn compacted_table_bytes(name: &str, compression: crate::format::TableCompression) -> u64 {
        let root = temp_dir_for_api_test(name);
        let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_table_compression_for_test(compression),
            backend,
        )
        .expect("open")
        .into_runtime();
        let flush =
            MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
        // Highly compressible payloads across two flushed L0 tables, so the
        // fixed-point drain has something to merge and rewrite.
        let value = vec![b'z'; 2048];
        for pass in 0..2u8 {
            for index in 0..64u32 {
                runtime
                    .commit(&put_batch(format!("k{pass}-{index:04}").as_bytes(), &value))
                    .expect("commit");
            }
            runtime.maintenance(&flush).expect("flush");
        }
        runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Compact,
                MaintenanceScope::Branch(branch()),
            ))
            .expect("compact");
        table_bytes(&root)
    }

    let zstd = compacted_table_bytes(
        "explicit-compact-zstd",
        crate::format::TableCompression::Zstd,
    );
    let uncompressed = compacted_table_bytes(
        "explicit-compact-uncompressed",
        crate::format::TableCompression::Uncompressed,
    );
    assert!(
        zstd.saturating_mul(2) < uncompressed,
        "explicit compaction did not apply the configured Zstd codec: \
         zstd={zstd} uncompressed={uncompressed}"
    );
}

/// #3519: under the default `KeepAll` policy nothing is pruned, so every
/// committed version stays readable across a clean reopen. W3.1c elided the
/// `COMMIT_TIMELINE` rows, leaving a commit's version→timestamp fact durable
/// only on its data rows and in a checkpoint's timeline group; a flush without
/// a subsequent checkpoint (close defers it while the non-seeded `_system_`
/// branch exists) lost the group, and the reopen's timeline-space scan then
/// fabricated an empty index that raised `HistoryUnavailable` on a retained
/// `as_of` read. The read-time fallback now rebuilds the timeline from the
/// branch's own data rows, so the flushed history reads back — by version AND
/// by timestamp.
#[cfg(feature = "localfs")]
#[test]
fn test_keepall_reopen_retains_historical_reads() {
    let (backend, mut runtime) = open_durable_runtime_with_backend(
        "keepall-reopen-repro",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let mut versions = Vec::new();
    for index in 0..4u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit")
                .commit_version(),
        );
    }
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("flush");
    // Before reopen: the oldest version reads exactly. Capture its commit
    // timestamp so the reopened store can also be probed by wall-clock as_of.
    let before = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect("v0 reads before reopen");
    let oldest_timestamp = before.row().expect("row").commit_timestamp();
    assert_eq!(
        before
            .row()
            .expect("row")
            .value()
            .expect("value")
            .as_bytes(),
        &[b'v', 0]
    );

    runtime.close().expect("clean close (checkpoint)");
    drop(runtime);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("reopen")
    .into_runtime();

    // After a CLEAN reopen the same retained version must still read.
    let after = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect("v0 must still read after a clean reopen");
    assert_eq!(
        after.row().expect("row").value().expect("value").as_bytes(),
        &[b'v', 0]
    );

    // The timestamp path shares the same reconstruction fallback: an as_of read
    // at the oldest commit's timestamp must resolve rather than raise.
    let by_timestamp = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtTimestamp(oldest_timestamp),
        ))
        .expect("as_of-by-timestamp must resolve retained history after reopen");
    assert!(
        by_timestamp.row().is_some(),
        "timestamp as_of at the oldest retained commit returned no row"
    );
}

/// #3519 direction control: rebuilding the timeline from data rows must NOT
/// resurrect genuinely pruned history. Under an opt-in retention window the
/// oldest version is dropped below the published floor; after a clean reopen a
/// sub-floor `as_of` read must still RAISE `HistoryUnavailable`, because the
/// floor gate runs before the (now data-derived) timeline lookup.
#[cfg(feature = "localfs")]
#[test]
fn test_pruned_history_stays_unavailable_after_reopen() {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_version_retention_window(Some(1));
    let (backend, mut runtime) = open_durable_runtime_with_backend("prune-reopen-control", options);

    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let mut versions = Vec::new();
    for index in 0..3u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit version")
                .commit_version(),
        );
    }
    runtime.maintenance(&flush).expect("flush first table");
    for index in 3..6u8 {
        versions.push(
            runtime
                .commit(&put_batch(b"k", &[b'v', index]))
                .expect("commit version")
                .commit_version(),
        );
    }
    runtime.maintenance(&flush).expect("flush second table");
    runtime
        .force_branch_compaction_for_test(branch())
        .expect("force pruning compaction");

    runtime.close().expect("clean close");
    drop(runtime);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_version_retention_window(Some(1)),
        backend,
    )
    .expect("reopen")
    .into_runtime();

    let error = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::AtVersion(versions[0]),
        ))
        .expect_err("oldest version was pruned and must stay unavailable after reopen");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);

    // The latest value still reads — the reconstruction did not lose live data.
    let latest = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            ReadBound::Latest,
        ))
        .expect("latest read after reopen");
    assert_eq!(
        latest
            .row()
            .expect("row")
            .value()
            .expect("value")
            .as_bytes(),
        &[b'v', 5]
    );
}

#[test]
fn api_explicit_compact_after_flush_drains_branch_sources() {
    let mut runtime = open_runtime();
    runtime
        .commit(&put_batch(b"drain-key", b"drain-value"))
        .expect("commit");
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));

    let flush_outcome = runtime.maintenance(&flush).expect("flush outcome");
    let flushed = runtime
        .branch_source_layout_for_test(branch())
        .expect("flushed layout");
    let compact_outcome = runtime.maintenance(&compact).expect("compact outcome");
    let compacted = runtime
        .branch_source_layout_for_test(branch())
        .expect("compacted layout");
    let repeated = runtime.maintenance(&compact).expect("repeat compact");
    let repeated_layout = runtime
        .branch_source_layout_for_test(branch())
        .expect("repeat layout");
    let read = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"drain-key"),
            ReadBound::Latest,
        ))
        .expect("read after compact");

    assert_eq!(flush_outcome.status(), MaintenanceSummaryStatus::Completed);
    assert_eq!(flushed.owned_l0_tables(), 1);
    assert_eq!(
        compact_outcome.status(),
        MaintenanceSummaryStatus::Completed
    );
    assert!(compact_outcome.state_changes() > 1);
    assert_eq!(compacted.owned_l0_tables(), 0);
    assert_eq!(owned_table_count_at(&compacted, terminal_owned_level()), 1);
    assert_eq!(compacted.owned_total_tables(), 1);
    assert_eq!(repeated.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(
        repeated.reason_class(),
        Some(MaintenanceReasonClass::Deferred)
    );
    assert_eq!(repeated.state_changes(), 0);
    assert_eq!(repeated_layout, compacted);
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("maintenance status")
            .pending_tasks(),
        0
    );
    assert_eq!(
        read.row().expect("row").value().expect("value").as_bytes(),
        b"drain-value"
    );
}

#[test]
fn api_queued_compact_keeps_table_level_semantics() {
    let mut runtime = open_runtime();
    runtime
        .commit(&put_batch(b"queued-key", b"queued-value"))
        .expect("commit");
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));

    runtime.maintenance(&flush).expect("flush outcome");
    runtime
        .enqueue_maintenance(&compact)
        .expect("enqueue compact");
    let drain = runtime.drain_maintenance().expect("drain compact");
    let layout = runtime
        .branch_source_layout_for_test(branch())
        .expect("layout");

    assert_eq!(drain.drained_tasks(), 1);
    assert_eq!(drain.outcomes()[0].task(), MaintenanceTask::Compact);
    assert_eq!(
        drain.outcomes()[0].status(),
        MaintenanceSummaryStatus::Completed
    );
    assert_eq!(layout.owned_l0_tables(), 0);
    assert_eq!(owned_table_count_at(&layout, 1), 1);
    assert_eq!(owned_table_count_at(&layout, terminal_owned_level()), 0);
}

#[test]
#[cfg(feature = "localfs")]
fn api_explicit_compact_reports_equivalent_cache_and_durable_layouts() {
    let mut cache = open_runtime();
    let mut durable = open_durable_runtime_with_options(
        "maintenance-compact-layout-equivalence",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));

    for runtime in [&mut cache, &mut durable] {
        runtime
            .commit(&put_batch(b"equivalent-key", b"equivalent-value"))
            .expect("commit");
        runtime.maintenance(&flush).expect("flush");
        let outcome = runtime.maintenance(&compact).expect("compact");
        assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
    }

    let cache_layout = cache
        .branch_source_layout_for_test(branch())
        .expect("cache layout");
    let durable_layout = durable
        .branch_source_layout_for_test(branch())
        .expect("durable layout");

    assert_eq!(cache_layout, durable_layout);
    assert_eq!(cache_layout.owned_l0_tables(), 0);
    assert_eq!(
        owned_table_count_at(&cache_layout, terminal_owned_level()),
        1
    );
}

#[test]
fn api_wal_growth_policy_status_reports_no_durable_action_for_cache() {
    let mut runtime = open_runtime();
    let request = MaintenanceRequest::new(MaintenanceTask::WalGrowth, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("wal growth outcome");
    let growth = outcome.wal_growth().expect("wal growth facts");

    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
    assert_eq!(growth.status(), MaintenanceWalGrowthStatus::NoDurableAction);
    assert!(!growth.checkpoint_enqueued());
}

#[test]
fn api_wal_growth_policy_status_reports_not_needed() {
    #[cfg(feature = "localfs")]
    let mut runtime = open_durable_runtime_with_options(
        "maintenance-wal-growth-below-threshold",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_wal_growth_policy(StorageWalGrowthPolicy::thresholds(
                u64::MAX,
                usize::MAX,
                u64::MAX,
            )),
    );
    #[cfg(not(feature = "localfs"))]
    let mut runtime = open_runtime();
    let request = MaintenanceRequest::new(MaintenanceTask::WalGrowth, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("WAL growth outcome");
    let growth = outcome.wal_growth().expect("WAL growth summary");

    #[cfg(feature = "localfs")]
    assert_eq!(growth.status(), MaintenanceWalGrowthStatus::BelowThreshold);
    #[cfg(not(feature = "localfs"))]
    assert_eq!(growth.status(), MaintenanceWalGrowthStatus::NoDurableAction);
    assert!(!growth.checkpoint_enqueued());
}

#[test]
#[cfg(feature = "localfs")]
fn api_wal_growth_policy_status_reports_disabled() {
    let mut runtime = open_durable_runtime_with_options(
        "maintenance-wal-growth-disabled",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_wal_growth_policy(StorageWalGrowthPolicy::Disabled),
    );
    let request = MaintenanceRequest::new(MaintenanceTask::WalGrowth, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("WAL growth outcome");
    let growth = outcome.wal_growth().expect("WAL growth summary");

    assert_eq!(growth.status(), MaintenanceWalGrowthStatus::Disabled);
    assert!(!growth.checkpoint_enqueued());
}

#[test]
#[cfg(feature = "localfs")]
fn api_wal_growth_policy_status_reports_checkpoint_due() {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue)
        .with_wal_growth_policy(StorageWalGrowthPolicy::thresholds(u64::MAX, usize::MAX, 1));
    let mut runtime = open_durable_runtime_with_options("maintenance-wal-growth-due", options);
    runtime
        .commit(&put_batch(b"growth-a", b"value"))
        .expect("first commit");
    runtime
        .commit(&put_batch(b"growth-b", b"value"))
        .expect("second commit");
    let request = MaintenanceRequest::new(MaintenanceTask::WalGrowth, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("WAL growth outcome");
    let growth = outcome.wal_growth().expect("WAL growth summary");

    assert_eq!(outcome.task(), MaintenanceTask::WalGrowth);
    assert!(matches!(
        growth.status(),
        MaintenanceWalGrowthStatus::MaintenanceEnqueued
            | MaintenanceWalGrowthStatus::MaintenanceCoalesced
    ));
    assert_eq!(
        growth.trigger(),
        Some(MaintenanceWalGrowthTrigger::CommitsSinceCheckpoint)
    );
    assert!(growth.checkpoint_enqueued());
    assert_eq!(growth.commits_since_checkpoint(), 2);
    let status = runtime.maintenance_status().expect("status");
    assert!(status.pending_tasks() >= 4);
    let pending_kinds = runtime.pending_lifecycle_maintenance_kinds_for_test();
    for expected in [
        crate::lifecycle::MaintenanceTaskKind::Flush,
        crate::lifecycle::MaintenanceTaskKind::Checkpoint,
        crate::lifecycle::MaintenanceTaskKind::FlushWatermark,
        crate::lifecycle::MaintenanceTaskKind::WalTruncation,
    ] {
        assert!(
            pending_kinds.contains(&expected),
            "WAL growth should enqueue {expected:?}; pending={pending_kinds:?}"
        );
    }
}

#[test]
fn api_wal_growth_trigger_runs_supported_path() {
    let mut runtime = open_runtime();
    let request = MaintenanceRequest::new(MaintenanceTask::WalGrowth, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("WAL growth outcome");

    assert_eq!(outcome.task(), MaintenanceTask::WalGrowth);
    assert!(outcome.wal_growth().is_some());
}

#[test]
fn api_wal_growth_enqueue_rejects_direct_queueing() {
    let runtime = open_runtime();
    let request = MaintenanceRequest::new(MaintenanceTask::WalGrowth, MaintenanceScope::Global);

    let error = runtime
        .enqueue_maintenance(&request)
        .expect_err("WAL growth is policy-evaluated directly");

    assert_eq!(error.class(), StorageApiErrorClass::InvalidArgument);
}

#[test]
fn api_maintenance_enqueue_and_drain_are_deterministic() {
    let mut runtime = open_runtime();
    runtime
        .commit(&put_batch(b"queue", b"value"))
        .expect("commit");
    let request =
        MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));

    let queued = runtime
        .enqueue_maintenance(&request)
        .expect("enqueue flush");
    assert_eq!(queued.pending_tasks(), 1);
    assert_eq!(queued.enqueued(), 1);

    let drain = runtime.drain_maintenance().expect("drain maintenance");

    assert_eq!(drain.drained_tasks(), 1);
    assert_eq!(drain.outcomes().len(), 1);
    assert_eq!(drain.outcomes()[0].task(), MaintenanceTask::Flush);
    assert_eq!(drain.queue().pending_tasks(), 0);
}

#[test]
fn api_maintenance_queue_status_reports_pending_only() {
    let runtime = open_manual_runtime();
    runtime
        .commit(&put_batch(b"status", b"value"))
        .expect("commit");
    let request =
        MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));

    let queued = runtime
        .enqueue_maintenance(&request)
        .expect("enqueue flush");
    let status = runtime.maintenance_status().expect("status");

    assert_eq!(queued.pending_tasks(), 1);
    assert_eq!(status.pending_tasks(), 1);
    // Active task ids are transient inside run_task and are not observable from
    // this synchronous API without a dedicated hook.
    assert_eq!(status.active_task(), None);
}

#[test]
fn api_cache_durable_only_enqueue_rejects_without_stranding_tasks() {
    let runtime = open_runtime();
    let cases = [
        MaintenanceRequest::new(MaintenanceTask::Checkpoint, MaintenanceScope::Global),
        MaintenanceRequest::new(MaintenanceTask::Retain, MaintenanceScope::Global),
        MaintenanceRequest::new(MaintenanceTask::SnapshotPruning, MaintenanceScope::Global),
        MaintenanceRequest::new(MaintenanceTask::Reclaim, MaintenanceScope::Branch(branch())),
        MaintenanceRequest::new(MaintenanceTask::Quarantine, MaintenanceScope::Global),
        MaintenanceRequest::new(MaintenanceTask::Purge, MaintenanceScope::Branch(branch())),
        MaintenanceRequest::new(MaintenanceTask::Repair, MaintenanceScope::Global),
    ];

    for request in cases {
        let error = runtime
            .enqueue_maintenance(&request)
            .expect_err("cache durable-only enqueue rejects");

        assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
        assert_eq!(
            runtime
                .maintenance_status()
                .expect("maintenance status")
                .pending_tasks(),
            0
        );
    }
}

#[test]
fn api_maintenance_drain_is_deterministic() {
    let mut runtime = open_manual_runtime();
    runtime
        .commit(&put_batch(b"first", b"value"))
        .expect("first commit");
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));

    runtime
        .enqueue_maintenance(&compact)
        .expect("enqueue compact");
    runtime.enqueue_maintenance(&flush).expect("enqueue flush");
    let drain = runtime.drain_maintenance().expect("drain");

    assert_eq!(drain.outcomes()[0].task(), MaintenanceTask::Flush);
    assert_eq!(drain.queue().pending_tasks(), 0);
}

#[test]
fn api_maintenance_drain_preserves_branch_scope() {
    let mut runtime = open_runtime();
    runtime
        .commit(&put_batch(b"parent-scope", b"value"))
        .expect("parent commit");
    let child = branch_with(0x74);
    fork_branch(&mut runtime, child);
    runtime
        .commit(&put_batch_for(child, b"child-scope", b"value"))
        .expect("child commit");
    let request = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(child));

    runtime
        .enqueue_maintenance(&request)
        .expect("enqueue child flush");
    let drain = runtime.drain_maintenance().expect("drain child flush");

    assert_eq!(drain.drained_tasks(), 1);
    assert_eq!(drain.outcomes()[0].scope(), MaintenanceScope::Branch(child));
    assert_ne!(
        drain.outcomes()[0].status(),
        MaintenanceSummaryStatus::Failed
    );
}

#[test]
#[cfg(feature = "localfs")]
fn api_repair_branch_scope_round_trips_through_drain() {
    let (backend, mut runtime) = open_durable_runtime_with_backend(
        "maintenance-repair-branch-scope",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
    );
    let child = branch_with(0x77);
    runtime
        .commit(&put_batch(b"repair-parent", b"value"))
        .expect("seed parent history");
    fork_branch(&mut runtime, child);
    // #3475: the fork flushed its parent, so the WAL prefix is reclaimable and
    // a WAL-growth task is queued; drain it so the repair drains alone.
    runtime
        .drain_maintenance()
        .expect("drain the fork's follow-up maintenance");
    let orphan =
        crate::layout::ObjectLayout::quarantine_object(&child.to_string(), "api-branch-orphan")
            .expect("orphan quarantine object");
    backend
        .as_backend()
        .write_object(&orphan, b"orphan")
        .expect("write orphan quarantine object");
    let request = MaintenanceRequest::new(MaintenanceTask::Repair, MaintenanceScope::Branch(child));

    runtime
        .enqueue_maintenance(&request)
        .expect("enqueue branch repair");
    let drain = runtime.drain_maintenance().expect("drain branch repair");

    assert_eq!(drain.drained_tasks(), 1);
    assert_eq!(drain.outcomes()[0].task(), MaintenanceTask::Repair);
    assert_eq!(drain.outcomes()[0].scope(), MaintenanceScope::Branch(child));
    assert!(drain.outcomes()[0].recovery_health().is_some());
}

#[test]
fn api_maintenance_after_close_rejects() {
    let mut runtime = open_runtime();
    runtime.close().expect("close");
    let request =
        MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));

    let error = runtime
        .maintenance(&request)
        .expect_err("closed runtime rejects maintenance");

    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
    assert_eq!(error.code(), "failed_precondition.storage_api.state");
}

#[test]
fn api_compact_after_close_rejects() {
    let mut runtime = open_runtime();
    runtime.close().expect("close");
    let request =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));

    let error = runtime
        .maintenance(&request)
        .expect_err("closed runtime rejects compact");

    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
    assert_eq!(error.code(), "failed_precondition.storage_api.state");
}

#[test]
fn api_retention_without_current_proof_rejects() {
    let proof = crate::lifecycle::LifecycleRetentionProof::new(
        crate::lifecycle::LifecycleRetentionProofStatus::Incomplete,
        crate::lifecycle::RecoveryHealth::Healthy,
        None,
        None,
        None,
        Some("missing current proof"),
    );
    let lower = crate::lifecycle::LifecycleRetentionOutcome::from_decisions(proof, Vec::new(), 0)
        .expect("incomplete proof outcome")
        .maintenance_outcome();
    let request = MaintenanceRequest::new(MaintenanceTask::Retain, MaintenanceScope::Global);

    let outcome = map_maintenance_outcome_for_test(request, &lower);

    assert_eq!(outcome.task(), MaintenanceTask::Retain);
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(outcome.reason(), Some("retention proof is incomplete"));
    assert_eq!(
        outcome.recovery_health(),
        Some(RecoveryHealthSummary::Degraded)
    );
}

#[test]
fn api_retention_table_objects_deferred_when_unsupported() {
    let mut runtime = open_runtime();
    let request =
        MaintenanceRequest::new(MaintenanceTask::Reclaim, MaintenanceScope::Branch(branch()));

    let outcome = runtime.maintenance(&request).expect("reclaim outcome");

    assert_eq!(outcome.task(), MaintenanceTask::Reclaim);
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
}

#[test]
fn api_retention_noop_does_not_report_successful_table_deletion() {
    let lower = crate::lifecycle::MaintenanceOutcome::new(
        crate::lifecycle::MaintenanceTaskKind::Retention,
        crate::lifecycle::MaintenanceOutcomeStatus::Deferred,
    )
    .with_reason("retention scope not supported by generic path");
    let request =
        MaintenanceRequest::new(MaintenanceTask::Reclaim, MaintenanceScope::Branch(branch()));

    let outcome = map_maintenance_outcome_for_test(request, &lower);

    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(outcome.affected_objects(), 0);
    assert_eq!(outcome.bytes_reclaimed(), 0);
    assert_eq!(outcome.state_changes(), 0);
}

#[test]
fn api_checkpoint_truncation_debt_does_not_fail_checkpoint_summary() {
    let lower = crate::lifecycle::MaintenanceOutcome::new(
        crate::lifecycle::MaintenanceTaskKind::Checkpoint,
        crate::lifecycle::MaintenanceOutcomeStatus::Completed,
    )
    .with_reason("WAL truncation follow-up has health debt")
    .with_source_error(
        crate::lifecycle::LifecycleError::CheckpointSnapshotOrphaned {
            object: Some("snapshots/0000000000000001".to_string()),
            reason: "snapshot published before manifest update",
        },
    );
    let request = MaintenanceRequest::new(MaintenanceTask::Checkpoint, MaintenanceScope::Global);

    let outcome = map_maintenance_outcome_for_test(request, &lower);

    assert_eq!(outcome.task(), MaintenanceTask::Checkpoint);
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
    assert_eq!(outcome.reason_class(), None);
    assert_eq!(
        outcome.source_error_code(),
        Some("failed_precondition.storage_api.maintenance")
    );
}

#[test]
fn api_snapshot_pruning_preserves_required_snapshot() {
    #[cfg(feature = "localfs")]
    let mut runtime = open_durable_runtime_with_options(
        "maintenance-snapshot-pruning-preserves-required",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    #[cfg(not(feature = "localfs"))]
    let mut runtime = open_runtime();
    #[cfg(feature = "localfs")]
    {
        runtime
            .commit(&put_batch(b"snapshot-prune", b"value"))
            .expect("commit before checkpoint");
        runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("checkpoint before pruning");
    }
    let request =
        MaintenanceRequest::new(MaintenanceTask::SnapshotPruning, MaintenanceScope::Global);

    let outcome = runtime
        .maintenance(&request)
        .expect("snapshot pruning outcome");

    assert_eq!(outcome.task(), MaintenanceTask::SnapshotPruning);
    #[cfg(feature = "localfs")]
    {
        assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
        assert_eq!(outcome.affected_objects(), 1);
        assert_eq!(outcome.bytes_reclaimed(), 0);
        assert_eq!(outcome.state_changes(), 0);
        // A prune that protected the only snapshot reclaimed nothing, and the
        // ledger says exactly that for the snapshot family.
        let prune = runtime
            .reclaim_ledger_for_test()
            .expect("durable runtime has a reclaim ledger")
            .last(ReclaimFamily::SnapshotPrune)
            .expect("snapshot prune recorded");
        assert_eq!(prune.outcome(), ReclaimOutcome::Nothing, "{prune:?}");
        assert_eq!(prune.objects_affected(), 1);
        assert_eq!(prune.deferral(), None);
    }
    #[cfg(not(feature = "localfs"))]
    {
        assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
        assert_eq!(
            outcome.reason(),
            Some("cache runtime does not support durable snapshot pruning maintenance")
        );
        assert_eq!(runtime.reclaim_ledger_for_test(), None);
    }
}

#[cfg(feature = "localfs")]
fn snapshot_object_ids(backend: &StorageBackend) -> Vec<u64> {
    crate::service::SnapshotService::new(backend.as_backend())
        .list_snapshots()
        .expect("list snapshots")
        .iter()
        .map(crate::service::SnapshotObject::snapshot_id)
        .collect()
}

#[cfg(feature = "localfs")]
fn attested_snapshot_id(backend: &StorageBackend) -> Option<u64> {
    crate::service::DatabaseManifestService::new(backend.as_backend())
        .load_required()
        .expect("database manifest")
        .snapshot_id()
}

#[cfg(feature = "localfs")]
fn checkpoint_completed(runtime: &mut StorageRuntime<'static>) {
    let outcome = runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Global,
        ))
        .expect("checkpoint");
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
}

/// Space-reclamation contract §3.4 (slice 5, #3592): every completed
/// checkpoint chains a superseded-snapshot prune, so a session that
/// checkpoints N times owns one snapshot object once the queue drains.
#[cfg(feature = "localfs")]
#[test]
fn api_completed_checkpoints_chain_a_prune_that_leaves_one_snapshot() {
    let (backend, mut runtime) = open_durable_runtime_with_backend(
        "snapshot-prune-chain",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
    );
    for key in [b"chain-a" as &[u8], b"chain-b", b"chain-c"] {
        runtime.commit(&put_batch(key, b"value")).expect("commit");
        checkpoint_completed(&mut runtime);
    }
    let attested = attested_snapshot_id(backend).expect("attested snapshot");
    assert_eq!(
        snapshot_object_ids(backend).len(),
        3,
        "enqueue-only scheduling leaves the chained prunes queued"
    );

    let drain = runtime.drain_maintenance().expect("drain");

    assert!(drain.outcomes().iter().any(|outcome| {
        outcome.task() == MaintenanceTask::SnapshotPruning
            && outcome.status() == MaintenanceSummaryStatus::Completed
    }));
    assert_eq!(snapshot_object_ids(backend), vec![attested]);
    runtime.close().expect("close");
}

/// Space-reclamation contract §3.4 (slice 5, #3592): the open reclaim window
/// reconciles the snapshot family to the manifest-attested id — superseded
/// objects a prior session never pruned AND a crash orphan above it.
#[cfg(feature = "localfs")]
#[test]
fn api_reopen_reconciles_snapshots_to_the_attested_id() {
    let root = temp_dir_for_api_test("snapshot-prune-reopen");
    let backend: &'static StorageBackend =
        crate::testkit::leak_static(StorageBackend::local_fs(root));
    let options = || {
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            )
    };
    {
        let mut runtime = StorageRuntime::open_with_backend(options(), backend)
            .expect("open")
            .into_runtime();
        for key in [b"reopen-a" as &[u8], b"reopen-b"] {
            runtime.commit(&put_batch(key, b"value")).expect("commit");
            checkpoint_completed(&mut runtime);
        }
        runtime.close().expect("close");
    }
    let attested = attested_snapshot_id(backend).expect("attested snapshot");
    // A crash orphan: a snapshot object the manifest never attested.
    let orphan_id = attested + 7;
    let live_object = crate::layout::ObjectLayout::snapshot(attested).expect("live object");
    let orphan_object = crate::layout::ObjectLayout::snapshot(orphan_id).expect("orphan object");
    let live_bytes = backend
        .as_backend()
        .read_object(&live_object)
        .expect("live snapshot bytes");
    backend
        .as_backend()
        .write_object(&orphan_object, &live_bytes)
        .expect("plant orphan");
    let before_open = snapshot_object_ids(backend);
    assert!(before_open.contains(&orphan_id));
    assert!(before_open.len() >= 2);
    // #3622: the bytes the reconcile will free — every snapshot but the
    // attested one.
    let doomed_bytes: u64 = before_open
        .iter()
        .filter(|id| **id != attested)
        .map(|id| {
            let object = crate::layout::ObjectLayout::snapshot(*id).expect("object");
            backend
                .as_backend()
                .read_object(&object)
                .expect("snapshot bytes")
                .len() as u64
        })
        .sum();
    assert!(doomed_bytes > 0);

    let mut runtime = StorageRuntime::open_with_backend(options(), backend)
        .expect("reopen")
        .into_runtime();

    assert_eq!(
        snapshot_object_ids(backend),
        before_open,
        "open reclaims nothing inline"
    );
    let drain = runtime.drain_maintenance().expect("drain");
    let prune = drain
        .outcomes()
        .iter()
        .find(|outcome| {
            outcome.task() == MaintenanceTask::SnapshotPruning
                && outcome.status() == MaintenanceSummaryStatus::Completed
        })
        .expect("the reconcile prune completed");
    // #3622: the prune reports the bytes it freed, and so does the ledger.
    assert_eq!(prune.bytes_reclaimed(), doomed_bytes);
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(
        ledger
            .last(ReclaimFamily::SnapshotPrune)
            .map(crate::lifecycle::ReclaimPass::bytes_reclaimed),
        Some(doomed_bytes),
        "{ledger:?}"
    );
    assert_eq!(snapshot_object_ids(backend), vec![attested]);
    assert_eq!(attested_snapshot_id(backend), Some(attested));
    let value = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"reopen-b"),
            ReadBound::Latest,
        ))
        .expect("read")
        .row()
        .map(|row| row.value().expect("put row").as_bytes().to_vec());
    assert_eq!(value, Some(b"value".to_vec()));
    runtime.close().expect("close");
}

#[test]
fn api_cache_runtime_has_no_reclaim_ledger() {
    // A cache runtime owns no durable objects to reclaim, so it exposes no
    // ledger (space-reclamation contract §3.5). Unlike the assertion inside
    // `api_snapshot_pruning_preserves_required_snapshot`, this holds regardless
    // of the `localfs` feature, so it runs in the primary workspace CI lane.
    let runtime = open_manual_runtime();
    assert_eq!(runtime.reclaim_ledger_for_test(), None);
}

#[test]
fn api_quarantine_via_queue_defers_without_explicit_request() {
    let mut runtime = open_runtime();
    let request = MaintenanceRequest::new(MaintenanceTask::Quarantine, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("quarantine outcome");

    assert_eq!(outcome.task(), MaintenanceTask::Quarantine);
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(
        outcome.reason(),
        Some("cache runtime does not support durable quarantine maintenance")
    );
    assert_eq!(
        outcome.reason_class(),
        Some(MaintenanceReasonClass::Deferred)
    );
    assert_eq!(outcome.affected_objects(), 0);
}

#[test]
fn api_purge_requires_fresh_proof() {
    #[cfg(feature = "localfs")]
    {
        let (backend, mut runtime) = open_durable_runtime_with_backend(
            "maintenance-purge-fresh-proof",
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        );
        stage_quarantine_object(backend, branch(), "api-purge-source", b"purge-me");
        let request =
            MaintenanceRequest::new(MaintenanceTask::Purge, MaintenanceScope::Branch(branch()));

        let outcome = runtime.maintenance(&request).expect("purge outcome");

        assert_eq!(outcome.task(), MaintenanceTask::Purge);
        assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
        assert!(outcome.bytes_reclaimed() >= b"purge-me".len() as u64);
        assert!(outcome.affected_objects() >= 2);
    }

    #[cfg(not(feature = "localfs"))]
    {
        let mut runtime = open_runtime();
        let request =
            MaintenanceRequest::new(MaintenanceTask::Purge, MaintenanceScope::Branch(branch()));

        let outcome = runtime.maintenance(&request).expect("purge outcome");

        assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
        assert_eq!(
            outcome.reason_class(),
            Some(MaintenanceReasonClass::Deferred)
        );
    }
}

#[test]
fn api_repair_reports_reconciliation_facts() {
    #[cfg(feature = "localfs")]
    let (backend, mut runtime) = open_durable_runtime_with_backend(
        "maintenance-repair-reconciliation-facts",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    #[cfg(feature = "localfs")]
    {
        let orphan = crate::layout::ObjectLayout::quarantine_object(
            &branch().to_string(),
            "api-repair-orphan",
        )
        .expect("orphan quarantine object");
        backend
            .as_backend()
            .write_object(&orphan, b"orphan")
            .expect("write orphan quarantine object");
    }
    #[cfg(not(feature = "localfs"))]
    let mut runtime = open_runtime();
    let request = MaintenanceRequest::new(MaintenanceTask::Repair, MaintenanceScope::Global);

    let outcome = runtime.maintenance(&request).expect("repair outcome");

    assert_eq!(outcome.task(), MaintenanceTask::Repair);
    #[cfg(feature = "localfs")]
    {
        assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);
        assert!(outcome.recovery_health().is_some());
        assert!(outcome.affected_objects() > 0);
    }
    #[cfg(not(feature = "localfs"))]
    {
        assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
        assert_eq!(
            outcome.reason(),
            Some("cache runtime does not support quarantine repair maintenance")
        );
    }
}

#[test]
fn api_reclaim_degraded_health_blocks_when_required() {
    let health = crate::lifecycle::RecoveryHealth::degraded(
        crate::lifecycle::RecoveryDegradationClass::PolicyDowngrade,
        vec![crate::lifecycle::RecoveryFault::new(
            crate::lifecycle::RecoveryFaultKind::QuarantineInventoryMismatch,
            "current recovery health blocks reclaim",
        )
        .expect("fault")],
    )
    .expect("degraded health");
    let proof = crate::lifecycle::LifecycleRetentionProof::new(
        crate::lifecycle::LifecycleRetentionProofStatus::BlockedByRecoveryHealth,
        health,
        None,
        Some(CommitVersion::new(1)),
        Some(CommitVersion::new(1)),
        None,
    );
    let lower = crate::lifecycle::LifecycleRetentionOutcome::from_decisions(proof, Vec::new(), 0)
        .expect("blocked proof outcome")
        .maintenance_outcome();
    let request =
        MaintenanceRequest::new(MaintenanceTask::Reclaim, MaintenanceScope::Branch(branch()));

    let outcome = map_maintenance_outcome_for_test(request, &lower);

    assert_eq!(outcome.task(), MaintenanceTask::Reclaim);
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(outcome.reason(), Some("recovery health blocks retention"));
    assert_eq!(
        outcome.recovery_health(),
        Some(RecoveryHealthSummary::Degraded)
    );
}

#[test]
fn api_rewrite_unknown_branch_rejects() {
    let mut runtime = open_runtime();
    let unknown = BranchId::from_bytes([0x55; BranchId::BYTE_LEN]);
    let request =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(unknown));

    let error = runtime
        .maintenance(&request)
        .expect_err("unknown branch rejects rewrite maintenance");

    assert_eq!(error.class(), StorageApiErrorClass::NotFound);
}

// ---- Table-object GC (mark → sweep → purge) ----

/// Table DATA object files on disk under `tables/<branch>/l*/` — the physical footprint the GC
/// reclaims. Manifests (`tables/<branch>/manifest.object@`) are excluded: they are not data
/// objects and are never quarantine candidates.
#[cfg(feature = "localfs")]
fn table_data_object_files(root: &std::path::Path) -> std::collections::BTreeSet<String> {
    let mut files = std::collections::BTreeSet::new();
    let tables = root.join("tables");
    let Ok(branches) = std::fs::read_dir(&tables) else {
        return files;
    };
    for branch_dir in branches.flatten() {
        let Ok(levels) = std::fs::read_dir(branch_dir.path()) else {
            continue;
        };
        for level_dir in levels.flatten() {
            if !level_dir.path().is_dir() {
                continue;
            }
            let Ok(objects) = std::fs::read_dir(level_dir.path()) else {
                continue;
            };
            for object in objects.flatten() {
                if object.path().is_file() {
                    files.insert(object.path().display().to_string());
                }
            }
        }
    }
    files
}

/// #3676: an idle-wake debounce no test run reaches. On a background runtime a
/// drain round that ends with reclaim owed arms the idle (quiescence) wake, and
/// a sweep that staged objects leaves reclaim owed until a clean sweep proves
/// otherwise; so one debounce after the chain settles, the idle wake runs a
/// clean re-sweep that records `Nothing` in the ledger's single
/// `TableObjectSweep` slot. A test that asserts on the slot the chain left pins
/// the debounce out of reach, so the slot it reads is the chain's sweep rather
/// than a later idle retry's, however long a loaded runner takes to read it.
#[cfg(feature = "localfs")]
const IDLE_WAKE_OUT_OF_REACH_MILLIS: u64 = 3_600_000;

/// Drain the maintenance queue to a fixed point: each drain runs the queued tasks (including the
/// GC chain's self-enqueued follow-ups); repeat until a drain finds nothing.
#[cfg(feature = "localfs")]
pub(super) fn drain_maintenance_to_idle(runtime: &mut StorageRuntime<'static>) {
    for _ in 0..8 {
        // Slice 8: a foreground verb wakes the worker for the follow-ups it
        // queued, so the worker may hold part of the chain; settle it before
        // and after each foreground drain so "idle" means both are empty.
        runtime.wait_background_idle_for_test();
        let drain = runtime.drain_maintenance().expect("drain maintenance");
        runtime.wait_background_idle_for_test();
        if drain.drained_tasks() == 0
            && runtime
                .maintenance_status()
                .expect("status")
                .pending_tasks()
                == 0
        {
            return;
        }
    }
    panic!("maintenance queue did not reach idle within the drain budget");
}

/// End-to-end table-object GC: a compaction supersedes L0 objects; the auto-enqueued
/// retention (mark) → quarantine (sweep) → purge chain physically deletes them; reads stay
/// correct. This is the regression test for the unbounded space amplification (4,819 objects /
/// 92 GB vs ~577 live at 10M) where superseded objects were never reclaimed.
#[cfg(feature = "localfs")]
#[test]
fn api_compaction_gc_reclaims_superseded_table_objects() {
    let root = temp_dir_for_api_test("maintenance-gc-end-to-end");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_quiescence_debounce_millis_for_test(IDLE_WAKE_OUT_OF_REACH_MILLIS),
        backend,
    )
    .expect("open durable runtime")
    .into_runtime();

    runtime.commit(&put_batch(b"gc-a", b"one")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime.commit(&put_batch(b"gc-a", b"two")).expect("commit");
    runtime.commit(&put_batch(b"gc-b", b"x")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let before = table_data_object_files(&root);
    assert!(
        before.len() >= 2,
        "two flushes must produce at least two data objects, got {}",
        before.len()
    );

    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact");
    drain_maintenance_to_idle(&mut runtime);

    let after = table_data_object_files(&root);
    for superseded in &before {
        assert!(
            !after.contains(superseded),
            "superseded object {superseded} must be reclaimed",
        );
    }
    assert!(
        !after.is_empty(),
        "the compaction output object must survive the sweep",
    );
    let value = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"gc-a"),
            ReadBound::Latest,
        ))
        .expect("read after gc")
        .row()
        .expect("row present")
        .value()
        .expect("put row")
        .as_bytes()
        .to_vec();
    assert_eq!(value, b"two");

    // The reclaim ledger recorded every family the chain ran, from the one
    // executor completion hook: the mark found candidates, the sweep staged
    // bytes, the purge deleted objects.
    let ledger = runtime
        .reclaim_ledger_for_test()
        .expect("durable runtime has a reclaim ledger");
    assert_eq!(ledger.idle_wakes(), 0, "{ledger:?}");
    let mark = ledger
        .last(ReclaimFamily::TableObjectMark)
        .expect("mark recorded");
    assert!(
        mark.objects_affected() >= 1,
        "mark saw candidates: {mark:?}"
    );
    let sweep = ledger
        .last(ReclaimFamily::TableObjectSweep)
        .expect("sweep recorded");
    assert_eq!(sweep.outcome(), ReclaimOutcome::Reclaimed, "{sweep:?}");
    assert!(sweep.bytes_reclaimed() > 0, "{sweep:?}");
    assert!(sweep.objects_affected() >= before.len(), "{sweep:?}");
    let purge = ledger
        .last(ReclaimFamily::QuarantinePurge)
        .expect("purge recorded");
    assert_eq!(purge.outcome(), ReclaimOutcome::Reclaimed, "{purge:?}");
    assert!(purge.state_changes() >= before.len(), "{purge:?}");
    assert!(ledger.totals().bytes_reclaimed() >= sweep.bytes_reclaimed());
    assert!(ledger.totals().reclaimed_passes() >= 2);

    // The ledger is per runtime: a second database in the same process has
    // run nothing and reports the empty ledger.
    let other_root = temp_dir_for_api_test("maintenance-gc-end-to-end-other");
    let other_backend = crate::testkit::leak_static(StorageBackend::local_fs(other_root));
    let other = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        other_backend,
    )
    .expect("open second durable runtime")
    .into_runtime();
    assert_eq!(
        other.reclaim_ledger_for_test(),
        Some(crate::lifecycle::ReclaimLedger::default())
    );
}

/// COW invariant: a fork child's inherited references keep shared parent objects alive through
/// the parent's compaction AND a full GC cycle — an object is deletable only when unreachable
/// from EVERY branch. The child's fork-time manifest (slice 1) is what makes its references
/// durably visible to the mark.
#[cfg(feature = "localfs")]
#[test]
fn api_cow_fork_child_pins_shared_objects_against_gc() {
    let root = temp_dir_for_api_test("maintenance-gc-cow-pin");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("open durable runtime")
    .into_runtime();

    // Parent data in two flushed tables, then a COW fork referencing them.
    runtime
        .commit(&put_batch(b"cow-pin-a", b"pre-fork"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first parent table");
    runtime
        .commit(&put_batch(b"cow-pin-b", b"pre-fork"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second parent table");
    let fork_time_objects = table_data_object_files(&root);
    let child = branch_with(0x77);
    fork_branch(&mut runtime, child);

    // Post-fork parent churn + compaction: the fork-time tables leave the PARENT's manifest,
    // but the child's manifest still references them.
    runtime
        .commit(&put_batch(b"cow-pin-a", b"post-fork"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush post-fork parent table");
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact parent");
    drain_maintenance_to_idle(&mut runtime);

    let after = table_data_object_files(&root);
    for shared in &fork_time_objects {
        assert!(
            after.contains(shared),
            "object {shared} is reachable from the fork child and must survive the parent's \
             compaction + GC",
        );
    }
    // The child reads pre-fork values through the retained shared objects.
    let child_value = runtime
        .read_point(&PointReadRequest::new(
            child,
            engine_space(),
            api_key(b"cow-pin-a"),
            ReadBound::Latest,
        ))
        .expect("child read after gc")
        .row()
        .expect("child row present")
        .value()
        .expect("put row")
        .as_bytes()
        .to_vec();
    assert_eq!(child_value, b"pre-fork");
}

/// The same mark → sweep → purge chain driven by the BACKGROUND drain rounds
/// (BS5.5): the sweep's per-object staging and the purge's deletes run OFF the
/// runtime lock through `SweepStage` / `PurgeStage` steps on worker threads.
/// The inline `drain_maintenance` variant above cannot reach that path.
#[cfg(feature = "localfs")]
#[test]
fn api_background_gc_reclaims_superseded_table_objects_off_lock() {
    let root = temp_dir_for_api_test("maintenance-gc-background-off-lock");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_quiescence_debounce_millis_for_test(IDLE_WAKE_OUT_OF_REACH_MILLIS),
        backend,
    )
    .expect("open durable runtime")
    .into_runtime();

    runtime.commit(&put_batch(b"gc-a", b"one")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime.commit(&put_batch(b"gc-a", b"two")).expect("commit");
    runtime.commit(&put_batch(b"gc-b", b"x")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let before = table_data_object_files(&root);
    assert!(
        before.len() >= 2,
        "two flushes must produce at least two data objects, got {}",
        before.len()
    );

    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact");
    // Let the BACKGROUND workers run the chain: compaction publish enqueues the
    // mark, the mark chains the sweep (off-lock staging), the sweep chains the
    // purge (off-lock deletes). Each link needs a wake, and a quiescent runtime
    // only wakes on commits — so nudge with unrelated commits, exactly the way
    // a live workload drives the chain.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut nudge = 0u64;
    loop {
        runtime
            .commit(&put_batch(format!("gc-nudge-{nudge}").as_bytes(), b"n"))
            .expect("nudge commit");
        nudge += 1;
        runtime.wait_background_idle_for_test();
        let after = table_data_object_files(&root);
        if before.iter().all(|superseded| !after.contains(superseded)) {
            assert!(
                !after.is_empty(),
                "the compaction output object must survive the sweep",
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "background GC did not reclaim superseded objects: before={before:?} after={after:?}",
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let value = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"gc-a"),
            ReadBound::Latest,
        ))
        .expect("read after background gc")
        .row()
        .and_then(|row| row.value().map(|value| value.as_bytes().to_vec()));
    assert_eq!(
        value,
        Some(b"two".to_vec()),
        "reads must stay correct after off-lock reclaim",
    );
    // The off-lock sweep (`finish_quarantine_sweep`) reports the bytes it
    // staged, like the inline runner. #3676: with the idle wake out of reach
    // no later clean re-sweep can overwrite the sweep's slot.
    let ledger = runtime
        .reclaim_ledger_for_test()
        .expect("durable runtime has a reclaim ledger");
    assert_eq!(ledger.idle_wakes(), 0, "{ledger:?}");
    assert!(
        ledger.last(ReclaimFamily::TableObjectSweep).is_some(),
        "{ledger:?}"
    );
    let purge = ledger
        .last(ReclaimFamily::QuarantinePurge)
        .expect("purge recorded");
    assert_eq!(purge.outcome(), ReclaimOutcome::Reclaimed, "{purge:?}");
    let sweep = ledger
        .last(ReclaimFamily::TableObjectSweep)
        .expect("sweep recorded");
    assert!(
        sweep.bytes_reclaimed() > 0,
        "the off-lock sweep must report staged bytes: {ledger:?}"
    );
    // #3619: the staged bytes are released once, by the purge — the total
    // counts them once.
    assert_eq!(
        ledger.totals().bytes_reclaimed(),
        purge.bytes_reclaimed(),
        "{ledger:?}"
    );
    // #3619: the off-lock sweep's staged objects left the durable table
    // catalogue, so the Live tier counts exactly the table objects on disk.
    let live = runtime
        .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
        .expect("live diagnostics")
        .footprint()
        .live_table_objects();
    assert_eq!(live, Some(table_data_object_files(&root).len()));
    runtime.close().expect("close durable runtime");
}

/// #3047 diagnostic: when a branch scan's lazy block read fails (its durable table object is
/// gone underneath the still-referenced reader), the error MUST preserve the underlying
/// table-runtime cause (`failed_precondition.branch.table_runtime`, source carried) rather than
/// discarding it into the opaque `failed_precondition.branch.state`. Regression for the erased
/// cause that made the #3046 fault-injection flake undiagnosable.
#[cfg(feature = "localfs")]
#[test]
fn scan_read_failure_preserves_table_runtime_cause() {
    let root = temp_dir_for_api_test("scan-read-failure-cause");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("open durable runtime")
    .into_runtime();

    runtime
        .commit(&put_batch(b"cause-a", b"one"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush the row into an L0 data object");
    let objects = table_data_object_files(&root);
    assert!(!objects.is_empty(), "the flush produced a data object");
    // The durable L0 reader is lazy (BS4.4j): it block-reads its object on demand. Remove the
    // object file under the still-installed reader and drop the block cache so the next scan is
    // forced to read the now-missing object from the backend — the exact effect of the
    // reader-vs-sweep race in #3047, reproduced deterministically.
    for object in &objects {
        std::fs::remove_file(object).expect("delete the data object file");
    }
    runtime.clear_block_cache_for_test();

    let error = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"cause-"),
            ReadBound::Latest,
            None,
        ))
        .expect_err("the scan must fail once its object is gone");
    // The API surface is stable: both the old and fixed paths classify a failed table read as an
    // internal storage error (a vanished object is never a caller precondition).
    assert_eq!(error.class(), StorageApiErrorClass::Internal);
    assert_eq!(error.code(), "internal.storage_api.branch");
    // The fix: the branch scan error PRESERVES its underlying table-read cause instead of erasing
    // it into the opaque `branch scan cursor seek failed`. Without the fix the branch-layer cause
    // terminates the source chain; with it, the chain continues down to the missing-object backend
    // failure — the difference that turns an undiagnosable flake into a self-explaining error.
    let branch_cause =
        std::error::Error::source(&error).expect("the storage error wraps a branch-layer cause");
    assert!(
        std::error::Error::source(branch_cause).is_some(),
        "the branch scan read failure must preserve its underlying table-runtime cause, not \
         dead-end at an opaque branch-state error",
    );
    runtime.close().expect("close durable runtime");
}

/// Reader interlock: the sweep defers while a retired read view is still held (durable readers
/// are name-addressed with no held fd — deleting a superseded source object would break their
/// block fetches), and proceeds once the reader drops it.
#[cfg(feature = "localfs")]
#[test]
fn api_gc_sweep_defers_while_retired_read_view_is_held() {
    let root = temp_dir_for_api_test("maintenance-gc-reader-interlock");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_quiescence_debounce_millis_for_test(IDLE_WAKE_OUT_OF_REACH_MILLIS),
        backend,
    )
    .expect("open durable runtime")
    .into_runtime();

    runtime
        .commit(&put_batch(b"pin-read-a", b"one"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime
        .commit(&put_batch(b"pin-read-a", b"two"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let before = table_data_object_files(&root);

    // An off-lock reader holds the pre-compaction view across the whole GC cycle.
    let held_view = runtime
        .load_snapshot_for_test(branch())
        .expect("published snapshot");
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact");
    drain_maintenance_to_idle(&mut runtime);
    let with_reader = table_data_object_files(&root);
    for superseded in &before {
        assert!(
            with_reader.contains(superseded),
            "object {superseded} may still be read through the retired view and must survive \
             the sweep",
        );
    }
    // The ledger records the deferral with its typed reason, never prose.
    let deferred = runtime
        .reclaim_ledger_for_test()
        .expect("durable runtime has a reclaim ledger")
        .last(ReclaimFamily::TableObjectSweep)
        .expect("deferred sweep recorded");
    assert_eq!(deferred.outcome(), ReclaimOutcome::Deferred, "{deferred:?}");
    assert_eq!(
        deferred.deferral(),
        Some(MaintenanceDeferralReason::ReaderPinned),
        "{deferred:?}"
    );

    // Reader done: the next cycle reclaims.
    drop(held_view);
    let reclaim =
        MaintenanceRequest::new(MaintenanceTask::Reclaim, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&reclaim).expect("reclaim");
    drain_maintenance_to_idle(&mut runtime);
    let after = table_data_object_files(&root);
    for superseded in &before {
        assert!(
            !after.contains(superseded),
            "superseded object {superseded} must be reclaimed once the retired view is dropped",
        );
    }
    let ledger = runtime
        .reclaim_ledger_for_test()
        .expect("durable runtime has a reclaim ledger");
    assert_eq!(ledger.idle_wakes(), 0, "{ledger:?}");
    let sweep = ledger
        .last(ReclaimFamily::TableObjectSweep)
        .expect("sweep recorded");
    assert_eq!(sweep.outcome(), ReclaimOutcome::Reclaimed, "{sweep:?}");
    assert_eq!(sweep.deferral(), None);
    assert_eq!(ledger.totals().deferred_passes(), 1, "{ledger:?}");
}

/// Reopen reconcile: stale objects left by a prior session (here: a planted orphan simulating a
/// crash between object write and manifest publish, or a pre-GC session's leak) are reclaimed by
/// the post-recovery mark without any explicit API call.
#[cfg(feature = "localfs")]
#[test]
fn api_reopen_reconciles_stale_table_objects() {
    let root = temp_dir_for_api_test("maintenance-gc-reopen-reconcile");
    let orphan_path;
    {
        let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            backend,
        )
        .expect("open durable runtime")
        .into_runtime();
        runtime
            .commit(&put_batch(b"reconcile-a", b"live"))
            .expect("commit");
        runtime
            .flush_default_branch_for_test()
            .expect("flush live table");
        runtime.close().expect("close");

        // Plant an orphan data object: a byte-copy of the live table under a fresh identity —
        // inventory-listed, valid shape, referenced by no manifest.
        let live = table_data_object_files(&root);
        let source = live.iter().next().expect("one live object").clone();
        let source_path = std::path::PathBuf::from(&source);
        orphan_path = source_path
            .with_file_name("00000000000000000000000000009999.object@")
            .display()
            .to_string();
        std::fs::copy(&source_path, &orphan_path).expect("plant orphan object");
    }

    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("reopen durable runtime")
    .into_runtime();
    // Space-reclamation contract §3.1 (slice 4): the open-time wake runs the
    // post-recovery mark → sweep → purge on the worker, so the reconcile needs
    // no call at all — a foreground drain here would race the worker for the
    // same chain. Wait for the worker instead.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        runtime.wait_background_idle_for_test();
        if !table_data_object_files(&root).contains(&orphan_path) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the planted orphan must be reclaimed by the post-recovery reconcile",
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let value = runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"reconcile-a"),
            ReadBound::Latest,
        ))
        .expect("read after reconcile")
        .row()
        .expect("live row present")
        .value()
        .expect("put row")
        .as_bytes()
        .to_vec();
    assert_eq!(value, b"live");
}

/// B2: a durable runtime opened with a custom data-block byte target builds
/// flush tables at that granularity — many small blocks instead of one big
/// one — and the rows read back identically.
#[test]
#[cfg(feature = "localfs")]
fn api_flush_honors_configured_data_block_bytes() {
    let mut runtime = open_durable_runtime_with_options(
        "maintenance-data-block-bytes",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_data_block_bytes(4 * 1024),
    );
    // ~64KB of rows: one block at the 64KB default, ~16 blocks at 4KB.
    let payload = vec![0x42u8; 2 * 1024];
    for index in 0..32u8 {
        let key = format!("block-bytes-{index:02}");
        runtime
            .commit(&put_batch(key.as_bytes(), &payload))
            .expect("commit row");
    }
    let request =
        MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let outcome = runtime.maintenance(&request).expect("flush outcome");
    assert_eq!(outcome.status(), MaintenanceSummaryStatus::Completed);

    for index in 0..32u8 {
        let key = format!("block-bytes-{index:02}");
        let outcome = runtime
            .read_point(&PointReadRequest::new(
                branch(),
                engine_space(),
                api_key(key.as_bytes()),
                ReadBound::Latest,
            ))
            .expect("read flushed row");
        let row = outcome.row().expect("row present");
        assert_eq!(row.value().expect("value").as_bytes(), payload.as_slice());
    }
}

#[test]
#[cfg(feature = "localfs")]
fn wal_growth_backpressure_paces_by_driving_further_policy_evaluations() {
    use std::time::Duration;

    let mut runtime = open_durable_runtime_with_options(
        "wal-growth-backpressure-paces",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_wal_growth_policy(StorageWalGrowthPolicy::thresholds(1, usize::MAX, u64::MAX)),
    );
    assert!(runtime.set_background_block_wait_for_test(
        Duration::from_millis(5),
        Duration::from_millis(200),
        1,
    ));

    // One commit crosses both the 1-byte trigger and the 16x backpressure
    // bound, so its own evaluation enqueues the four-task growth bundle and
    // the post-commit pacing loop must run at least one iteration — each
    // iteration re-evaluates the policy, which enqueues or coalesces another
    // bundle. The counters are cumulative, so the assertion is race-free
    // against background workers draining the queue.
    runtime
        .commit(&put_batch(b"growth-pacing", &[0x42; 256]))
        .expect("commit over backpressure");
    let status = runtime.maintenance_status().expect("maintenance status");
    assert!(
        status.enqueued() + status.coalesced() >= 8,
        "the pacing loop never re-evaluated the growth policy: {status:?}"
    );
}

#[test]
fn wal_growth_pacing_waits_only_on_evaluations_that_enqueued_maintenance() {
    use crate::api::runtime::wal_growth_pacing_applies;
    use crate::lifecycle::LifecycleWalGrowthStatus;

    assert!(wal_growth_pacing_applies(
        LifecycleWalGrowthStatus::MaintenanceEnqueued
    ));
    assert!(wal_growth_pacing_applies(
        LifecycleWalGrowthStatus::MaintenanceCoalesced
    ));
    // A deferred evaluation enqueued nothing; pacing the writer would wait on
    // relief the deferred task class cannot deliver.
    assert!(!wal_growth_pacing_applies(
        LifecycleWalGrowthStatus::Deferred
    ));
    assert!(!wal_growth_pacing_applies(
        LifecycleWalGrowthStatus::Disabled
    ));
    assert!(!wal_growth_pacing_applies(
        LifecycleWalGrowthStatus::BelowThreshold
    ));
    assert!(!wal_growth_pacing_applies(
        LifecycleWalGrowthStatus::NoDurableAction
    ));
}

/// Sum of the on-disk table DATA object bytes (`tables/<branch>/l*/`) — the
/// compressed block footprint, manifests excluded.
#[cfg(feature = "localfs")]
fn table_data_object_bytes(root: &std::path::Path) -> u64 {
    table_data_object_files(root)
        .iter()
        .filter_map(|path| std::fs::metadata(path).ok())
        .map(|meta| meta.len())
        .sum()
}

/// #3499 end-to-end compression observation: a Zstd-configured durable open
/// writes materially smaller table blocks than an Uncompressed one for a highly
/// compressible payload. Reads succeed under either codec (the block frame is
/// self-describing), so only an on-disk size assertion proves the codec
/// actually reached the table builder — this is the test that fails if any link
/// in options → lifecycle config → builder → flush stops threading it. It runs
/// at default features so the per-diff mutation gate (lane A) exercises it.
#[cfg(feature = "localfs")]
#[test]
fn zstd_flush_shrinks_on_disk_tables_versus_uncompressed() {
    let payload = vec![b'a'; 4096];

    let flush_and_measure = |name: &str, compression: crate::format::TableCompression| -> u64 {
        let root = temp_dir_for_api_test(name);
        let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_table_compression_for_test(compression),
            backend,
        )
        .expect("open durable runtime")
        .into_runtime();
        for index in 0..256u32 {
            let key = format!("z-{index:08}");
            runtime
                .commit(&put_batch(key.as_bytes(), &payload))
                .expect("commit compressible row");
        }
        runtime
            .flush_default_branch_for_test()
            .expect("flush L0 table");
        table_data_object_bytes(&root)
    };

    let zstd_bytes = flush_and_measure("compress-zstd", crate::format::TableCompression::Zstd);
    let plain_bytes = flush_and_measure(
        "compress-plain",
        crate::format::TableCompression::Uncompressed,
    );

    assert!(
        plain_bytes > 0 && zstd_bytes > 0,
        "both flushes must produce L0 tables (zstd={zstd_bytes} B, plain={plain_bytes} B)"
    );
    // ~1 MiB of a single repeated byte compresses to a tiny fraction. Half the
    // uncompressed footprint is a deliberately loose ceiling — the real ratio is
    // far better — so allocator/framing overhead can never flake it.
    assert!(
        zstd_bytes * 2 < plain_bytes,
        "Zstd table footprint ({zstd_bytes} B) must be under half the uncompressed \
         footprint ({plain_bytes} B) for a highly compressible payload — the \
         compression codec is not reaching the table builder"
    );
}

/// #3927: which runtime path runs a materialization.
#[cfg(feature = "localfs")]
#[derive(Clone, Copy, Debug)]
enum MaterializationPath {
    /// The explicit maintenance call, run inline under the runtime lock.
    Foreground,
    /// An enqueued task the background workers build off-lock.
    Background,
}

/// #3927: forks a child from a source holding 256 highly compressible rows,
/// materializes the child's one inherited layer along `path` under
/// `compression`, and returns the object bytes of every table the
/// materialization wrote. The child reads the same rows before and after a
/// reopen, so the materialized tables decode under either codec.
#[cfg(feature = "localfs")]
fn materialize_a_compressible_fork(
    compression: crate::format::TableCompression,
    path: MaterializationPath,
) -> Vec<Vec<u8>> {
    let root = temp_dir_for_api_test(&format!("materialize-{path:?}-{compression:?}"));
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let options = match path {
        MaterializationPath::Foreground => deterministic_durable_options(),
        MaterializationPath::Background => {
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        }
    }
    .with_table_compression_for_test(compression);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    let source = branch_with(0x6a);
    let child = branch_with(0x6b);
    runtime
        .branch(&branch_request(source, BranchAction::Create))
        .expect("create the source");
    let payload = vec![b'a'; 4096];
    for index in 0..256u32 {
        runtime
            .commit(&put_batch_for(
                source,
                format!("m-{index:08}").as_bytes(),
                &payload,
            ))
            .expect("commit a compressible row");
    }
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(source),
        ))
        .expect("flush the source");
    runtime
        .branch(&branch_request(child, BranchAction::ForkCurrent { source }))
        .expect("fork the child");
    let materialize = MaintenanceRequest::new(
        MaintenanceTask::Materialize,
        MaintenanceScope::Branch(child),
    );
    match path {
        MaterializationPath::Foreground => {
            runtime
                .maintenance(&materialize)
                .expect("materialize the child");
        }
        MaterializationPath::Background => {
            runtime
                .enqueue_maintenance(&materialize)
                .expect("enqueue the child's materialization");
            runtime.wait_background_idle_for_test();
        }
    }
    let tables: Vec<Vec<u8>> = branch_data_objects(&root, child)
        .into_iter()
        .filter(|object| object.contains("maintenance-materialization"))
        .map(|object| std::fs::read(object).expect("read a materialized table"))
        .collect();
    assert!(
        !tables.is_empty(),
        "the {path:?} materialization wrote the child's tables"
    );
    assert_eq!(
        latest_value(&runtime, child, b"m-00000255"),
        Some(payload.clone())
    );
    runtime.close().expect("close");
    let reopened = reopen_and_drain(backend);
    assert_eq!(latest_value(&reopened, child, b"m-00000255"), Some(payload));
    tables
}

/// #3927: a materialization writes its tables with the configured codec, as a
/// flush and a compaction do. The payload is one repeated byte, so Zstd tables
/// come in far under half the uncompressed size.
#[cfg(feature = "localfs")]
fn assert_materialization_compresses_its_tables(path: MaterializationPath) {
    let bytes = |tables: Vec<Vec<u8>>| tables.iter().map(Vec::len).sum::<usize>();
    let zstd = bytes(materialize_a_compressible_fork(
        crate::format::TableCompression::Zstd,
        path,
    ));
    let plain = bytes(materialize_a_compressible_fork(
        crate::format::TableCompression::Uncompressed,
        path,
    ));
    assert!(
        zstd * 2 < plain,
        "the {path:?} materialization's Zstd tables ({zstd} B) must be under half its \
         uncompressed tables ({plain} B): the codec is not reaching the materialization"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn test_a_foreground_materialization_compresses_its_tables_with_the_configured_codec() {
    assert_materialization_compresses_its_tables(MaterializationPath::Foreground);
}

#[cfg(feature = "localfs")]
#[test]
fn test_a_background_materialization_compresses_its_tables_with_the_configured_codec() {
    assert_materialization_compresses_its_tables(MaterializationPath::Background);
}

/// #3927: every table a materialization writes persists a bloom filter, as
/// every other lifecycle-built table does (W2.2).
#[cfg(feature = "localfs")]
#[test]
fn test_every_materialized_table_carries_a_bloom_filter() {
    for path in [
        MaterializationPath::Foreground,
        MaterializationPath::Background,
    ] {
        for table in materialize_a_compressible_fork(crate::format::TableCompression::Zstd, path) {
            let decoded =
                crate::format::decode_immutable_table(&table).expect("decode a materialized table");
            assert!(
                decoded.filter().is_some(),
                "a {path:?} materialized table carries a bloom filter"
            );
        }
    }
}

/// #3927: materializes a fork under `earlier`, then the same fork in a fresh
/// database under `later` with the earlier outputs planted at the same paths,
/// as orphans a session that published them and never installed them leaves.
/// Returns the planted output names, and the later database's output names
/// the earlier session did not use.
#[cfg(feature = "localfs")]
fn materialize_over_an_earlier_sessions_outputs(
    earlier: crate::format::TableCompression,
    later: crate::format::TableCompression,
) -> (
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
) {
    let fork_a_child = |compression: crate::format::TableCompression| {
        let root = temp_dir_for_api_test(&format!("materialize-over-orphans-{compression:?}"));
        let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
        let mut runtime = StorageRuntime::open_with_backend(
            deterministic_durable_options().with_table_compression_for_test(compression),
            backend,
        )
        .expect("open durable runtime")
        .into_runtime();
        let source = branch_with(0x6c);
        let child = branch_with(0x6d);
        runtime
            .branch(&branch_request(source, BranchAction::Create))
            .expect("create the source");
        commit_and_flush(&mut runtime, source, b"inherited");
        runtime
            .branch(&branch_request(child, BranchAction::ForkCurrent { source }))
            .expect("fork the child");
        (root, runtime, child)
    };
    let materialize = |runtime: &mut StorageRuntime<'_>, child: BranchId| {
        runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Materialize,
                MaintenanceScope::Branch(child),
            ))
            .expect("materialize the child");
        assert_eq!(
            latest_value(runtime, child, b"inherited"),
            Some(b"v".to_vec())
        );
    };
    let outputs = |root: &std::path::Path, child: BranchId| -> std::collections::BTreeSet<String> {
        branch_data_objects(root, child)
            .into_iter()
            .filter(|object| object.contains("maintenance-materialization"))
            .map(|object| {
                std::path::Path::new(&object)
                    .strip_prefix(root)
                    .expect("under the database root")
                    .display()
                    .to_string()
            })
            .collect()
    };

    let (earlier_root, mut earlier_runtime, child) = fork_a_child(earlier);
    materialize(&mut earlier_runtime, child);
    let planted = outputs(&earlier_root, child);
    assert!(!planted.is_empty(), "the earlier session materialized");
    earlier_runtime.close().expect("close the earlier session");

    // The later database forks the same child, then finds the earlier outputs
    // at the paths its own materialization will use.
    let (root, mut runtime, later_child) = fork_a_child(later);
    assert_eq!(later_child, child);
    for output in &planted {
        let orphan = root.join(output);
        std::fs::create_dir_all(orphan.parent().expect("a level directory"))
            .expect("create the level directory");
        std::fs::copy(earlier_root.join(output), &orphan).expect("plant the orphan");
    }
    materialize(&mut runtime, child);
    let later_outputs = outputs(&root, child)
        .difference(&planted)
        .cloned()
        .collect();
    (planted, later_outputs)
}

/// #3927: a materialization's output names carry its builder config, because
/// the config decides the output bytes. Outputs an earlier session built under
/// another codec sit at names the retry never reuses, so the retry publishes
/// its own tables instead of failing closed on bytes it cannot adopt
/// (NAME-001; #3469's rule for compaction outputs).
#[cfg(feature = "localfs")]
#[test]
fn test_a_materialization_under_another_codec_does_not_collide_with_an_earlier_sessions_outputs() {
    let (_planted, new_names) = materialize_over_an_earlier_sessions_outputs(
        crate::format::TableCompression::Uncompressed,
        crate::format::TableCompression::Zstd,
    );
    assert!(
        !new_names.is_empty(),
        "the retry under another codec publishes tables of its own"
    );
}

/// #3927, the other side: under the same config a retry reuses the earlier
/// session's names and adopts their bytes, so a retried materialization
/// writes nothing new.
#[cfg(feature = "localfs")]
#[test]
fn test_a_materialization_under_the_same_codec_adopts_an_earlier_sessions_outputs() {
    let (planted, new_names) = materialize_over_an_earlier_sessions_outputs(
        crate::format::TableCompression::Zstd,
        crate::format::TableCompression::Zstd,
    );
    assert!(!planted.is_empty());
    assert!(
        new_names.is_empty(),
        "a retry under the same config reuses the earlier names: {new_names:?}"
    );
}

/// The BACKGROUND checkpoint path (off-lock build, under-lock publish) takes
/// the same delta-cap deferral: the publish step chains a flush and a retried
/// checkpoint, and the worker completes the retry with a bounded delta — the
/// snapshot the runtime could not publish in one go still lands.
#[cfg(feature = "localfs")]
#[test]
fn api_background_checkpoint_over_cap_flushes_first_then_completes() {
    let root = temp_dir_for_api_test("maintenance-checkpoint-delta-cap-background");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("open durable runtime")
    .into_runtime();
    runtime.set_checkpoint_delta_cap_for_test(2048);
    for index in 0u8..3 {
        runtime
            .commit(&background_put_batch(
                format!("delta-cap-{index}").as_bytes(),
                vec![index; 1024],
            ))
            .expect("commit");
    }
    let before = runtime
        .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
        .expect("diagnostics before");
    assert_eq!(before.checkpoint().snapshot_id(), None);

    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Global,
        ))
        .expect("enqueue background checkpoint");
    runtime.wait_background_idle_for_test();

    let after = runtime
        .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
        .expect("diagnostics after");
    assert!(
        after.checkpoint().snapshot_id().is_some(),
        "the chained flush + retried checkpoint must publish: {:?}",
        after.checkpoint()
    );
    // The publish alone does not prove the delta-cap path ran: a 3 KiB delta
    // fits the real 64 MiB ceiling, so an unwired cap would publish it in one
    // pass. Two facts only the deferral produces: the checkpoint deferred at
    // least once, and the chained flush drained the memtable into a durable
    // owned table (a plain checkpoint snapshots the delta without flushing).
    let status = runtime.maintenance_status().expect("maintenance status");
    assert!(
        status.deferred() >= 1,
        "the over-cap checkpoint must defer before the retry: {status:?}"
    );
    let layout = runtime
        .branch_source_layout_for_test(branch())
        .expect("source layout after");
    assert!(
        layout.owned_total_tables() >= 1,
        "the chained flush must have created a durable table: {layout:?}"
    );
}

/// Space-reclamation contract §3.2 (slice 11): the background off-lock
/// checkpoint build records the durable-base branch set too — the flushed
/// default branch is the one member of the published snapshot's section.
#[cfg(feature = "localfs")]
#[test]
fn api_background_checkpoint_records_durable_base_branches() {
    let root = temp_dir_for_api_test("maintenance-checkpoint-durable-base-set");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("open durable runtime")
    .into_runtime();
    runtime
        .commit(&put_batch(b"durable-base", b"value"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush gives the default branch a durable base");
    runtime
        .commit(&put_batch(b"delta-tail", b"value"))
        .expect("commit tail");
    let checkpoint = MaintenanceRequest::new(
        MaintenanceTask::Checkpoint,
        MaintenanceScope::Branch(branch()),
    );
    runtime.maintenance(&checkpoint).expect("checkpoint");
    drain_maintenance_to_idle(&mut runtime);
    runtime.close().expect("close");

    let snapshots = root.join("snapshots");
    let mut names: Vec<String> = std::fs::read_dir(&snapshots)
        .expect("snapshots dir")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    let newest = names.last().expect("a published snapshot");
    let bytes = std::fs::read(snapshots.join(newest)).expect("snapshot bytes");
    let container = crate::format::decode_snapshot_container(&bytes).expect("snapshot container");
    let recorded: Vec<Vec<strata_core::BranchId>> = container
        .sections()
        .iter()
        .filter(|section| {
            section.section_kind() == crate::format::SNAPSHOT_FLUSHED_BRANCHES_SECTION_KIND
        })
        .map(|section| {
            crate::format::decode_snapshot_flushed_branches_payload(section.payload())
                .expect("durable-base set")
        })
        .collect();
    assert_eq!(recorded, vec![vec![branch()]]);
}

/// Space-reclamation contract §3.1 (slice 4): leave a prior session's reclaim
/// debt on disk. Two flushed L0 objects are superseded by a compaction whose
/// mark → sweep → purge chain never runs (the close's own reclaim drain is
/// disabled, so the queued mark is cancelled), and one unflushed tail row is committed so
/// a later flush would be observable as a new table object. Returns the root,
/// the backend, the superseded objects, and the full on-disk set at close.
#[cfg(feature = "localfs")]
fn plant_reclaim_debt_and_close(
    name: &str,
) -> (
    std::path::PathBuf,
    &'static StorageBackend,
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
) {
    let root = temp_dir_for_api_test(name);
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    // No worker: every maintenance step below is driven by hand, so the
    // chain stops exactly where this helper stops it.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    runtime.commit(&put_batch(b"gc-a", b"one")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime.commit(&put_batch(b"gc-a", b"two")).expect("commit");
    runtime.commit(&put_batch(b"gc-b", b"x")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let superseded = table_data_object_files(&root);
    assert!(superseded.len() >= 2, "two flushes: {superseded:?}");

    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    // The compaction request runs the compaction itself; its publish queues the
    // reclaim mark, which nothing below runs (the close drain is disabled, so
    // the close cancels it and the debt is left for the reopen).
    let compacted = runtime.maintenance(&compact).expect("compact");
    assert_eq!(compacted.task(), MaintenanceTask::Compact);
    let at_close = table_data_object_files(&root);
    assert!(
        superseded.iter().all(|object| at_close.contains(object)),
        "the superseded objects are still on disk: {at_close:?}"
    );
    assert!(
        at_close.len() > superseded.len(),
        "the compaction output object exists"
    );
    runtime
        .commit(&put_batch(b"tail", b"unflushed"))
        .expect("commit the unflushed tail row");
    runtime
        .close_with_options(
            StorageCloseOptions::graceful().with_reclaim_budget(ReclaimBudget::Disabled),
        )
        .expect("close");
    assert_eq!(
        table_data_object_files(&root),
        at_close,
        "with the close drain disabled the debt survives for the reopen"
    );
    (root, backend, superseded, at_close)
}

#[cfg(feature = "localfs")]
fn read_value(runtime: &StorageRuntime<'static>, key: &[u8]) -> Option<Vec<u8>> {
    runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(key),
            ReadBound::Latest,
        ))
        .expect("read")
        .row()
        .and_then(|row| row.value().map(|value| value.as_bytes().to_vec()))
}

/// The open-time wake alone — no commit, no explicit maintenance — drives the
/// reopened session's mark → sweep → purge on the real worker, and nothing
/// else runs: the on-disk set shrinks by exactly the superseded objects.
#[cfg(feature = "localfs")]
#[test]
fn api_open_existing_wakes_the_worker_and_reclaims_prior_debt() {
    let (root, backend, superseded, at_close) =
        plant_reclaim_debt_and_close("maintenance-open-wake-reclaims");
    let expected: std::collections::BTreeSet<String> =
        at_close.difference(&superseded).cloned().collect();
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("reopen durable runtime")
    .into_runtime();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        runtime.wait_background_idle_for_test();
        let now = table_data_object_files(&root);
        if superseded.iter().all(|object| !now.contains(object)) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the open-time wake did not reclaim the prior session's debt: {now:?}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(
        table_data_object_files(&root),
        expected,
        "only the superseded objects went; a read-only session flushes nothing"
    );
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Active),
        "reclaim does not end the reclaim-only scope"
    );
    assert_eq!(read_value(&runtime, b"gc-a"), Some(b"two".to_vec()));
    assert_eq!(read_value(&runtime, b"tail"), Some(b"unflushed".to_vec()));
    // Slice 8: the open wake is a ledger fact.
    let ledger = runtime
        .reclaim_ledger_for_test()
        .expect("durable runtime has a reclaim ledger");
    assert!(ledger.last_open_wake().is_some(), "{ledger:?}");
    assert_eq!(ledger.open_wakes(), 1, "{ledger:?}");
    runtime.close().expect("close");
}

/// The same reclaim under the deterministic inline executor: a read-only
/// session reclaims on its first progress wait, with no commit ever issued.
#[cfg(feature = "localfs")]
#[test]
fn api_read_only_reopen_reclaims_deterministically() {
    let (root, backend, superseded, at_close) =
        plant_reclaim_debt_and_close("maintenance-open-wake-inline");
    let expected: std::collections::BTreeSet<String> =
        at_close.difference(&superseded).cloned().collect();
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("reopen durable runtime")
        .into_runtime();
    assert_eq!(read_value(&runtime, b"gc-a"), Some(b"two".to_vec()));
    runtime.wait_background_idle_for_test();
    assert_eq!(table_data_object_files(&root), expected);
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Active)
    );
    runtime.close().expect("close");
}

/// #3626: quarantine a prior session left behind — swept, never purged (a
/// crash after the sweep, a close whose reclaim budget ran out between sweep
/// and purge, or a rejected purge enqueue) — is purged by the reopened
/// session with no writes. The mark
/// finds nothing unreferenced (the objects are already quarantined) and the
/// sweep quarantines nothing, so the purge must be chained on the quarantine
/// inventory, not on this pass's count.
#[cfg(feature = "localfs")]
#[test]
fn api_reopen_purges_quarantine_a_prior_session_left_unpurged() {
    let root = temp_dir_for_api_test("maintenance-stranded-quarantine");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let manual = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(manual, backend)
        .expect("open durable runtime")
        .into_runtime();
    runtime.commit(&put_batch(b"gc-a", b"one")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime.commit(&put_batch(b"gc-a", b"two")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let superseded = table_data_object_files(&root);
    assert!(superseded.len() >= 2, "two flushes: {superseded:?}");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Compact,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("compact");
    // Mark, then sweep: the superseded inputs move to quarantine and the sweep
    // queues its purge, which nothing runs.
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Reclaim,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("mark");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Quarantine,
            MaintenanceScope::Global,
        ))
        .expect("sweep");
    let quarantined = |runtime: &StorageRuntime<'_>| {
        runtime
            .diagnostics(
                DiagnosticsRequest::new(DiagnosticsScope::Global)
                    .with_detail(DiagnosticsDetail::Audit),
            )
            .expect("audit")
            .quarantine()
            .quarantined_objects()
    };
    assert!(
        quarantined(&runtime).is_some_and(|count| count >= 2),
        "the sweep quarantined the superseded inputs: {:?}",
        quarantined(&runtime)
    );
    // The session ends before the queued purge runs (a crash here; a clean
    // close whose reclaim budget expires between sweep and purge leaves the
    // same state). The quarantine and its record are durable.
    drop(runtime);

    let inline = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let mut runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(inline, backend))
        .expect("reopen durable runtime")
        .into_runtime();
    runtime.wait_background_idle_for_test();
    assert_eq!(
        quarantined(&runtime),
        Some(0),
        "the reopened session purges the stranded quarantine"
    );
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0
    );
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    let purge = ledger
        .last(ReclaimFamily::QuarantinePurge)
        .expect("the reopen ran a purge");
    assert_eq!(purge.outcome(), ReclaimOutcome::Reclaimed, "{ledger:?}");
    assert!(
        superseded
            .iter()
            .all(|object| !table_data_object_files(&root).contains(object)),
        "the superseded inputs are gone"
    );
    runtime.close().expect("close");
}

/// #3721: `(inode, link count)` of every object file under `family/`, keyed by
/// path — the quarantine inventory (`manifest`) excluded.
#[cfg(all(unix, feature = "localfs"))]
fn object_inodes(
    root: &std::path::Path,
    family: &str,
) -> std::collections::BTreeMap<String, (u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    fn walk(dir: &std::path::Path, out: &mut std::collections::BTreeMap<String, (u64, u64)>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".object@") && name != "manifest.object@")
            {
                let metadata = std::fs::metadata(&path).expect("stat");
                out.insert(
                    path.display().to_string(),
                    (metadata.ino(), metadata.nlink()),
                );
            }
        }
    }
    let mut out = std::collections::BTreeMap::new();
    walk(&root.join(family), &mut out);
    out
}

/// #3721: on the local filesystem the sweep MOVES each superseded table into
/// quarantine — the quarantine object is the table's own inode, so the stage
/// writes no quarantine bytes (a copy is a fresh inode) — and it never moves
/// the live compaction output. A crash after the sweep then reopens with every
/// row readable and purges the moved inodes.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn api_sweep_moves_superseded_tables_into_quarantine_and_never_the_live_output() {
    let root = temp_dir_for_api_test("maintenance-quarantine-link");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let manual = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(manual, backend)
        .expect("open durable runtime")
        .into_runtime();
    runtime.commit(&put_batch(b"gc-a", b"one")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime.commit(&put_batch(b"gc-b", b"two")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let inputs = object_inodes(&root, "tables");
    assert!(inputs.len() >= 2, "two flushes: {inputs:?}");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Compact,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("compact");
    let outputs: std::collections::BTreeMap<String, (u64, u64)> = object_inodes(&root, "tables")
        .into_iter()
        .filter(|(path, _)| !inputs.contains_key(path))
        .collect();
    assert!(!outputs.is_empty(), "the compaction wrote its output");
    assert!(object_inodes(&root, "quarantine").is_empty());

    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Reclaim,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("mark");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Quarantine,
            MaintenanceScope::Global,
        ))
        .expect("sweep");

    let staged = object_inodes(&root, "quarantine");
    let input_inodes: std::collections::BTreeSet<u64> =
        inputs.values().map(|(inode, _)| *inode).collect();
    let staged_inodes: std::collections::BTreeSet<u64> =
        staged.values().map(|(inode, _)| *inode).collect();
    assert_eq!(
        staged_inodes, input_inodes,
        "every superseded table was moved (its own inode), none copied: {staged:?} vs {inputs:?}"
    );
    assert!(
        staged.values().all(|(_, links)| *links == 1),
        "the table names are gone; quarantine holds the only link: {staged:?}"
    );
    assert!(inputs
        .keys()
        .all(|path| !std::path::Path::new(path).exists()));
    // The live output is never staged: still at its path, same inode, one link.
    assert_eq!(
        object_inodes(&root, "tables"),
        outputs,
        "the live compaction output is untouched"
    );
    assert!(outputs
        .values()
        .all(|(inode, _)| !staged_inodes.contains(inode)));
    assert_eq!(read_value(&runtime, b"gc-a").as_deref(), Some(&b"one"[..]));
    assert_eq!(read_value(&runtime, b"gc-b").as_deref(), Some(&b"two"[..]));

    // Crash before the queued purge runs.
    drop(runtime);
    let inline = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let mut runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(inline, backend))
        .expect("reopen durable runtime")
        .into_runtime();
    runtime.wait_background_idle_for_test();
    assert!(
        object_inodes(&root, "quarantine").is_empty(),
        "the reopened session purges the moved tables"
    );
    assert_eq!(object_inodes(&root, "tables"), outputs);
    assert_eq!(read_value(&runtime, b"gc-a").as_deref(), Some(&b"one"[..]));
    assert_eq!(read_value(&runtime, b"gc-b").as_deref(), Some(&b"two"[..]));
    runtime.close().expect("close");
}

/// Direction control for #3626: a reopen with an empty quarantine queues no
/// purge — the ledger records none.
#[cfg(feature = "localfs")]
#[test]
fn api_reopen_with_an_empty_quarantine_queues_no_purge() {
    let root = temp_dir_for_api_test("maintenance-empty-quarantine-reopen");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    let inline = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let mut runtime = StorageRuntime::open_with_backend(inline, backend)
        .expect("open durable runtime")
        .into_runtime();
    runtime.commit(&put_batch(b"k", b"v")).expect("commit");
    runtime.close().expect("close");
    let mut runtime = StorageRuntime::open_with_backend(inline, backend)
        .expect("reopen durable runtime")
        .into_runtime();
    runtime.wait_background_idle_for_test();
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert!(ledger.last_open_wake().is_some(), "{ledger:?}");
    assert_eq!(
        ledger.last(ReclaimFamily::QuarantinePurge),
        None,
        "no purge for an empty quarantine: {ledger:?}"
    );
    runtime.close().expect("close");
}

/// Direction control for #3626 on the background worker, whose sweep takes
/// the off-lock path (`finish_quarantine_sweep`): a reopen whose sweep
/// quarantines nothing queues no purge.
#[cfg(feature = "localfs")]
#[test]
fn api_background_sweep_that_quarantines_nothing_queues_no_purge() {
    let root = temp_dir_for_api_test("maintenance-empty-quarantine-background");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    let background = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::Background);
    let mut runtime = StorageRuntime::open_with_backend(background, backend)
        .expect("open durable runtime")
        .into_runtime();
    runtime.commit(&put_batch(b"k", b"v")).expect("commit");
    runtime.close().expect("close");
    let mut runtime = StorageRuntime::open_with_backend(background, backend)
        .expect("reopen durable runtime")
        .into_runtime();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let ledger = loop {
        runtime.wait_background_idle_for_test();
        let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
        if ledger.last(ReclaimFamily::TableObjectSweep).is_some()
            || std::time::Instant::now() >= deadline
        {
            break ledger;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    };
    assert!(
        ledger.last(ReclaimFamily::TableObjectSweep).is_some(),
        "the reopen's sweep ran on the worker: {ledger:?}"
    );
    assert_eq!(
        ledger.last(ReclaimFamily::QuarantinePurge),
        None,
        "no purge for a sweep that quarantined nothing: {ledger:?}"
    );
    runtime.close().expect("close");
}

/// #3619 on the foreground sweep verb (the inline sweep runner): the objects it
/// moves to quarantine leave the durable table catalogue, so the Live tier
/// counts exactly the table objects still on disk.
#[cfg(feature = "localfs")]
#[test]
fn api_foreground_sweep_drops_staged_objects_from_the_live_tier() {
    let root = temp_dir_for_api_test("maintenance-foreground-sweep-live-tier");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let manual = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(manual, backend)
        .expect("open durable runtime")
        .into_runtime();
    runtime.commit(&put_batch(b"gc-a", b"one")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime.commit(&put_batch(b"gc-a", b"two")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Compact,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("compact");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Reclaim,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("mark");
    let live = |runtime: &StorageRuntime<'_>| {
        runtime
            .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
            .expect("live diagnostics")
            .footprint()
            .live_table_objects()
    };
    assert_eq!(
        live(&runtime),
        Some(3),
        "both inputs and the output before the sweep"
    );
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Quarantine,
            MaintenanceScope::Global,
        ))
        .expect("sweep");
    assert_eq!(
        table_data_object_files(&root).len(),
        1,
        "the sweep moved both inputs"
    );
    assert_eq!(
        live(&runtime),
        Some(1),
        "the Live tier counts only what is on disk"
    );
    runtime.close().expect("close");
}

/// DUR-018: `open` itself reclaims nothing. Without a worker the wake is a
/// no-op, so the debt is intact right after open — and still reclaimable by an
/// explicit foreground drain, proving bootstrap queued the real mark.
#[cfg(feature = "localfs")]
#[test]
fn api_open_reclaims_nothing_inline_without_a_worker() {
    let (root, backend, superseded, at_close) =
        plant_reclaim_debt_and_close("maintenance-open-wake-no-worker");
    let expected: std::collections::BTreeSet<String> =
        at_close.difference(&superseded).cloned().collect();
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("reopen durable runtime")
        .into_runtime();
    assert_eq!(
        table_data_object_files(&root),
        at_close,
        "open must not reclaim on the caller's thread"
    );
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Active)
    );
    drain_maintenance_to_idle(&mut runtime);
    assert_eq!(table_data_object_files(&root), expected);
    runtime.close().expect("close");
}

/// A created database has no backlog: it starts outside the reclaim-only
/// scope and its wake-less open leaves the queue empty. A reopened one stays
/// in the scope through reclaim and leaves it only on its first commit.
#[cfg(feature = "localfs")]
#[test]
fn api_created_open_starts_inactive_and_a_reopen_stays_active_until_the_first_commit() {
    let root = temp_dir_for_api_test("maintenance-open-wake-scope");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("create durable runtime")
        .into_runtime();
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Inactive)
    );
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0,
        "a created open queues nothing"
    );
    runtime.commit(&put_batch(b"seed", b"v")).expect("commit");
    runtime.close().expect("close");

    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("reopen durable runtime")
        .into_runtime();
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Active)
    );
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Active),
        "reclaim maintenance does not end the scope"
    );
    runtime
        .commit(&put_batch(b"first-write", b"v"))
        .expect("commit");
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Inactive),
        "the first applied commit ends the scope"
    );
    runtime.close().expect("close");
}

/// While the scope is active a background drain admits the reclaim tier and
/// refuses the upper tier: a queued flush stays queued (no new table object)
/// until the first commit, after which it runs.
#[cfg(feature = "localfs")]
#[test]
fn api_upper_tier_waits_for_the_first_commit_in_a_reclaim_only_session() {
    let (root, backend, superseded, at_close) =
        plant_reclaim_debt_and_close("maintenance-open-wake-upper-tier");
    let expected: std::collections::BTreeSet<String> =
        at_close.difference(&superseded).cloned().collect();
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("reopen durable runtime")
        .into_runtime();
    // The replayed tail row sits in the active memtable; rotating it freezes a
    // table for a flush to write, so a flush becomes observable on disk.
    runtime
        .rotate_default_branch_for_test()
        .expect("rotate the replayed tail");
    // A BACKGROUND flush task (the public `maintenance` verb runs its request
    // in the foreground — explicit caller intent, which the scope never
    // gates), then a low-tier wake like the one `open` arms.
    runtime
        .enqueue_lifecycle_maintenance_for_test(crate::lifecycle::MaintenanceTaskRequest::flush(
            branch(),
        ))
        .expect("enqueue background flush");
    runtime.submit_stale_background_wake_for_test();
    runtime.wait_background_idle_for_test();
    assert_eq!(
        table_data_object_files(&root),
        expected,
        "reclaim ran, the flush did not"
    );
    assert!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks()
            >= 1,
        "the refused flush stays queued"
    );

    runtime
        .commit(&put_batch(b"first-write", b"v"))
        .expect("commit");
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Inactive)
    );
    let after_commit = table_data_object_files(&root);
    assert!(
        after_commit.len() > expected.len(),
        "the flush ran once the session wrote: {after_commit:?}"
    );
    assert_eq!(read_value(&runtime, b"tail"), Some(b"unflushed".to_vec()));
    runtime.close().expect("close");
}

/// The scope ends at the first write's ADMISSION, not its apply: a reopened
/// branch under blocking L0 pressure has its first commit wait for compaction
/// progress, and a scope that only ended at apply would withhold that very
/// progress from the worker (the deadlock `recovery_budget` caught). Until a
/// write is attempted, the same session leaves the backlog alone.
#[cfg(feature = "localfs")]
#[test]
fn api_first_write_under_blocking_pressure_ends_the_reclaim_only_scope_at_admission() {
    let root = temp_dir_for_api_test("maintenance-open-wake-blocked-first-write");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    {
        // No worker while seeding, so every flush leaves its own L0 table.
        let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            );
        let mut runtime = StorageRuntime::open_with_backend(options, backend)
            .expect("open durable runtime")
            .into_runtime();
        for index in 0..crate::lifecycle::LEVEL_ZERO_BLOCKING_COMPACTION_THRESHOLD {
            runtime
                .commit(&put_batch(format!("l0-{index}").as_bytes(), b"v"))
                .expect("commit");
            runtime
                .flush_default_branch_for_test()
                .expect("flush leaves one more L0 table");
        }
        runtime.close().expect("close");
    }
    let at_close = table_data_object_files(&root);
    assert!(
        at_close.len() >= crate::lifecycle::LEVEL_ZERO_BLOCKING_COMPACTION_THRESHOLD,
        "the backlog must be at the blocking threshold: {}",
        at_close.len()
    );

    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("reopen durable runtime")
    .into_runtime();
    // Read-only so far: the open-time wake reclaims, it does not compact.
    runtime.wait_background_idle_for_test();
    assert_eq!(
        table_data_object_files(&root),
        at_close,
        "a session that has not written leaves the L0 backlog to a writer"
    );
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Active)
    );

    // The first write: its admission ends the scope, the worker compacts, the
    // admission wait sees progress, the commit lands.
    runtime
        .commit(&put_batch(b"first-write", b"v"))
        .expect("the first write must be admitted once maintenance can progress");
    assert_eq!(
        runtime.reclaim_only_scope_for_test(),
        Some(crate::lifecycle::ReclaimOnlyScope::Inactive)
    );
    runtime.wait_background_idle_for_test();
    assert!(
        table_data_object_files(&root).len() < at_close.len(),
        "compaction ran once the session wrote"
    );
    runtime.close().expect("close");
}

/// Space-reclamation contract §3.1 (slice 3): a session with reclaim debt.
/// Two flushed L0 objects are superseded by a compaction whose reclaim mark is
/// queued but has not run, and one unflushed tail row keeps a WAL tail. No
/// worker, so nothing runs until the test drives it. Returns the open runtime
/// with the superseded objects and the full on-disk set before close.
#[cfg(feature = "localfs")]
fn plant_reclaim_debt(
    backend: &'static StorageBackend,
    root: &std::path::Path,
) -> (
    StorageRuntime<'static>,
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
) {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    runtime.commit(&put_batch(b"gc-a", b"one")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime.commit(&put_batch(b"gc-a", b"two")).expect("commit");
    runtime.commit(&put_batch(b"gc-b", b"x")).expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let superseded = table_data_object_files(root);
    assert!(superseded.len() >= 2, "two flushes: {superseded:?}");
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    let compacted = runtime.maintenance(&compact).expect("compact");
    assert_eq!(compacted.task(), MaintenanceTask::Compact);
    runtime
        .commit(&put_batch(b"tail", b"unflushed"))
        .expect("commit the unflushed tail row");
    let before_close = table_data_object_files(root);
    assert!(
        superseded
            .iter()
            .all(|object| before_close.contains(object)),
        "the superseded objects are still on disk: {before_close:?}"
    );
    assert!(
        before_close.len() > superseded.len(),
        "the compaction output exists"
    );
    (runtime, superseded, before_close)
}

#[cfg(feature = "localfs")]
fn wal_segment_files(root: &std::path::Path) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(root.join("wal"))
        .map(|entries| {
            entries
                .flatten()
                .filter(|entry| entry.path().is_file())
                .map(|entry| entry.path().display().to_string())
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(feature = "localfs")]
fn quarantine_object_files(root: &std::path::Path) -> std::collections::BTreeSet<String> {
    let mut files = std::collections::BTreeSet::new();
    let Ok(branches) = std::fs::read_dir(root.join("quarantine")) else {
        return files;
    };
    for branch_dir in branches.flatten() {
        let Ok(objects) = std::fs::read_dir(branch_dir.path()) else {
            continue;
        };
        for object in objects.flatten() {
            // The inventory manifest is bookkeeping, not a quarantined object.
            let name = object.file_name().to_string_lossy().into_owned();
            if object.path().is_file() && !name.starts_with("manifest") {
                files.insert(object.path().display().to_string());
            }
        }
    }
    files
}

#[cfg(feature = "localfs")]
fn reopen_and_drain(backend: &'static StorageBackend) -> StorageRuntime<'static> {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("reopen durable runtime")
        .into_runtime();
    drain_maintenance_to_idle(&mut runtime);
    runtime
}

/// A clean close drains the session's reclaim debt itself: the on-disk set
/// shrinks by exactly the superseded objects, and the reopened database reads
/// as before.
#[cfg(feature = "localfs")]
#[test]
fn api_clean_close_drains_the_sessions_reclaim_debt() {
    let root = temp_dir_for_api_test("maintenance-close-drain-reclaims");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let (mut runtime, superseded, before_close) = plant_reclaim_debt(backend, &root);
    let expected: std::collections::BTreeSet<String> =
        before_close.difference(&superseded).cloned().collect();

    // #3649: the drive stops the moment a sweep leaves nothing behind; one
    // that spun its budget down could not finish inside it. The budget is far
    // above any loaded runner's close (worker stop, drain, checkpoint, fsyncs),
    // so the bound is never a timing race; the stop rule itself is pinned by
    // `close_reclaim_should_continue_truth_table`.
    let budget = std::time::Duration::from_secs(10);
    let started = std::time::Instant::now();
    let close = runtime
        .close_with_options(
            StorageCloseOptions::graceful().with_reclaim_budget(ReclaimBudget::Bounded(budget)),
        )
        .expect("close");
    let elapsed = started.elapsed();
    assert!(
        elapsed < budget,
        "the close spun its reclaim budget down: {elapsed:?}"
    );
    assert!(close.maintenance_drained(), "{close:?}");
    assert_eq!(table_data_object_files(&root), expected);
    assert!(
        quarantine_object_files(&root).is_empty(),
        "the purge emptied the quarantine: {:?}",
        quarantine_object_files(&root)
    );

    let runtime = reopen_and_drain(backend);
    assert_eq!(read_value(&runtime, b"gc-a"), Some(b"two".to_vec()));
    assert_eq!(read_value(&runtime, b"tail"), Some(b"unflushed".to_vec()));
    assert_eq!(table_data_object_files(&root), expected);
}

/// The drive is bounded by its budget: a zero budget runs no round, the debt
/// survives the close intact, and the next open reclaims it.
#[cfg(feature = "localfs")]
#[test]
fn api_close_reclaim_is_bounded_by_the_budget() {
    let root = temp_dir_for_api_test("maintenance-close-drain-budget");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let (mut runtime, superseded, before_close) = plant_reclaim_debt(backend, &root);
    let expected: std::collections::BTreeSet<String> =
        before_close.difference(&superseded).cloned().collect();

    runtime
        .close_with_options(
            StorageCloseOptions::graceful()
                .with_reclaim_budget(ReclaimBudget::Bounded(std::time::Duration::ZERO)),
        )
        .expect("close");
    assert_eq!(
        table_data_object_files(&root),
        before_close,
        "a zero budget reclaims nothing at close"
    );

    let _runtime = reopen_and_drain(backend);
    assert_eq!(
        table_data_object_files(&root),
        expected,
        "the next open reclaims what the close left"
    );
}

/// `ReclaimBudget::Disabled` skips the drive entirely.
#[cfg(feature = "localfs")]
#[test]
fn api_disabled_reclaim_budget_skips_the_close_drain() {
    let root = temp_dir_for_api_test("maintenance-close-drain-disabled");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let (mut runtime, _superseded, before_close) = plant_reclaim_debt(backend, &root);

    runtime
        .close_with_options(
            StorageCloseOptions::graceful().with_reclaim_budget(ReclaimBudget::Disabled),
        )
        .expect("close");
    assert_eq!(table_data_object_files(&root), before_close);
}

/// A retired read view still held across the close pins its objects: the
/// close-time sweep defers, the debt survives, and the next open reclaims
/// once the view is gone.
#[cfg(feature = "localfs")]
#[test]
fn api_close_reclaim_defers_behind_a_held_read_view() {
    let root = temp_dir_for_api_test("maintenance-close-drain-reader-pin");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    runtime
        .commit(&put_batch(b"pin-a", b"one"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime
        .commit(&put_batch(b"pin-a", b"two"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let superseded = table_data_object_files(&root);
    // The view is taken BEFORE the compaction retires the objects it reads.
    let held_view = runtime
        .load_snapshot_for_test(branch())
        .expect("published snapshot");
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact");
    let before_close = table_data_object_files(&root);
    let expected: std::collections::BTreeSet<String> =
        before_close.difference(&superseded).cloned().collect();

    runtime.close().expect("close");
    assert_eq!(
        table_data_object_files(&root),
        before_close,
        "a held retired view defers the close-time sweep"
    );
    drop(held_view);

    let _runtime = reopen_and_drain(backend);
    assert_eq!(table_data_object_files(&root), expected);
}

/// Space-reclamation contract §3.1 (slice 7): after the object drive the
/// close checkpoints and truncates the WAL behind the snapshot — every
/// pre-close segment goes, at most the fresh active segment remains, and the
/// unflushed tail row reads back from the snapshot on the next open.
#[cfg(feature = "localfs")]
#[test]
fn api_close_reclaim_truncates_the_wal_behind_the_close_checkpoint() {
    let root = temp_dir_for_api_test("maintenance-close-drain-wal-tail");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let (mut runtime, superseded, before_close) = plant_reclaim_debt(backend, &root);
    let expected: std::collections::BTreeSet<String> =
        before_close.difference(&superseded).cloned().collect();
    let wal_before = wal_segment_files(&root);
    assert!(
        !wal_before.is_empty(),
        "the unflushed tail row lives in the WAL"
    );

    runtime.close().expect("close");
    assert_eq!(table_data_object_files(&root), expected);
    let wal_after = wal_segment_files(&root);
    assert!(
        wal_after.is_disjoint(&wal_before),
        "the close checkpoint covers every pre-close segment and truncates it: \
         before={wal_before:?} after={wal_after:?}"
    );
    assert!(
        wal_after.len() <= 1,
        "at most the fresh active segment remains: {wal_after:?}"
    );

    let reopened = reopen_and_drain(backend);
    assert_eq!(
        read_value(&reopened, b"tail").as_deref(),
        Some(b"unflushed".as_slice()),
        "the tail row reads back from the close checkpoint's snapshot"
    );
}

/// #3625: the close-time flush — commit `rows` rows of `value_len` bytes of
/// ordinary text on the default branch, 32 rows per commit.
#[cfg(feature = "localfs")]
fn commit_text_rows(runtime: &mut StorageRuntime<'_>, rows: usize, value_len: usize) {
    commit_named_text_rows(runtime, "row", rows, value_len);
}

/// [`commit_text_rows`] with keys `<name>-<index>`, so two sessions write rows
/// a reader can tell apart.
#[cfg(feature = "localfs")]
fn commit_named_text_rows(
    runtime: &mut StorageRuntime<'_>,
    name: &str,
    rows: usize,
    value_len: usize,
) {
    let words = [
        "branch", "commit", "table", "reclaim", "snapshot", "session", "agent", "tool",
    ];
    for chunk in (0..rows).collect::<Vec<_>>().chunks(32) {
        let mutations = chunk
            .iter()
            .map(|i| {
                let mut text = String::new();
                let mut w = *i;
                while text.len() < value_len {
                    text.push_str(words[w % words.len()]);
                    text.push(' ');
                    w = w.wrapping_mul(7).wrapping_add(3);
                }
                text.truncate(value_len);
                CommitMutation::Put {
                    storage_space: engine_space(),
                    key: api_key(format!("{name}-{i:06}").as_bytes()),
                    value: StorageValue::new(text.into_bytes()),
                    ttl: None,
                }
            })
            .collect();
        runtime
            .commit(
                &CommitBatch::new(branch(), mutations, CommitOptions::default()).expect("batch"),
            )
            .expect("commit");
    }
}

#[cfg(feature = "localfs")]
fn snapshot_bytes_on_disk(root: &std::path::Path) -> u64 {
    std::fs::read_dir(root.join("snapshots"))
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|entry| entry.metadata().ok())
                .map(|metadata| metadata.len())
                .sum()
        })
        .unwrap_or(0)
}

/// #3625: a clean close flushes a large unflushed delta into (compressed)
/// tables before its checkpoint, so the snapshot carries only a small delta
/// instead of every row uncompressed; the rows read back after a reopen.
#[cfg(feature = "localfs")]
#[test]
fn api_close_flushes_a_large_delta_into_tables_before_its_checkpoint() {
    let root = temp_dir_for_api_test("maintenance-close-flush-large-delta");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let inline = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let mut runtime = StorageRuntime::open_with_backend(inline, backend)
        .expect("open durable runtime")
        .into_runtime();
    commit_text_rows(&mut runtime, 256, 1024);
    assert!(
        table_data_object_files(&root).is_empty(),
        "nothing flushed during the session"
    );
    runtime.close().expect("close");
    assert!(
        !table_data_object_files(&root).is_empty(),
        "the close flushed the large delta into a table"
    );
    let snapshot = snapshot_bytes_on_disk(&root);
    assert!(
        snapshot < 64 * 1024,
        "the snapshot no longer carries the 256 KiB delta: {snapshot} bytes"
    );
    let reopened = reopen_and_drain(backend);
    assert_eq!(
        read_value(&reopened, b"row-000255").map(|value| value.len()),
        Some(1024),
        "the flushed rows read back"
    );
}

/// #3747: a clean close waits for a table-manifest publish still persisting
/// off-lock on a background worker, because it joins the worker (DUR-022).
/// The publish then records before the close checkpoint, which carries the
/// flushed table as a durable base instead of copying its rows. A close that
/// took the runtime lock while the branch's publish slot was busy would copy
/// all 256 KiB of flushed rows into the snapshot (on CI, under a 1 MiB
/// artifact budget, it was refused and the WAL stayed).
#[cfg(feature = "localfs")]
#[test]
fn api_close_waits_for_an_in_flight_manifest_publish_before_its_checkpoint() {
    let root = temp_dir_for_api_test("maintenance-close-waits-for-in-flight-publish");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    // The default policy: only it runs maintenance on background worker threads.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    commit_text_rows(&mut runtime, 256, 1024);
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let worker = runtime
        .flush_publish_in_flight_worker_for_test(held_tx, proceed_rx)
        .expect("a durable runtime");
    assert!(
        runtime.run_on_background_worker_for_test(Box::new(move || {
            // Rationale: the test stops listening only once it has failed.
            let _ = done_tx.send(worker());
        })),
        "a background worker takes the flush"
    );
    held_rx
        .recv()
        .expect("the flush publish is in flight off-lock");
    // The persist outlasts a close that does not wait for it: that close takes
    // the runtime lock and checkpoints in the meantime.
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(500));
        proceed_tx
            .send(crate::api::runtime::InFlightPublishEnd::Persist)
            .expect("the worker waits to persist");
    });

    runtime.close().expect("close");
    assert_eq!(
        done_rx.try_recv(),
        Ok(true),
        "the in-flight publish recorded before the close returned"
    );
    let snapshot = snapshot_bytes_on_disk(&root);
    assert!(
        snapshot < 64 * 1024,
        "the close checkpoint carries the published table as a durable base, \
         not its 256 KiB of rows: {snapshot} bytes"
    );
    releaser.join().expect("releaser thread");
    let reopened = reopen_and_drain(backend);
    assert_eq!(
        read_value(&reopened, b"row-000255").map(|value| value.len()),
        Some(1024),
        "the flushed rows read back"
    );
}

/// #3747: a publish that panics while the close waits for it fails the close,
/// as any background worker that panics once the close has started does, and
/// leaves the runtime open. Without that the close would checkpoint whatever
/// state the panic left and report success. The publish is in flight on a
/// background worker and panics once the close has requested the shutdown. A
/// second close then completes, and the committed rows survive.
#[cfg(feature = "localfs")]
#[test]
fn api_close_reports_a_panic_in_the_publish_it_waits_for() {
    let root = temp_dir_for_api_test("maintenance-close-reports-in-flight-publish-panic");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    // The default policy: only it runs maintenance on background worker threads.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    commit_text_rows(&mut runtime, 256, 1024);
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let worker = runtime
        .flush_publish_in_flight_worker_for_test(held_tx, proceed_rx)
        .expect("a durable runtime");
    assert!(
        runtime.run_on_background_worker_for_test(Box::new(move || {
            // Rationale: the test stops listening only once it has failed.
            let _ = done_tx.send(worker());
        })),
        "a background worker takes the flush"
    );
    held_rx
        .recv()
        .expect("the flush publish is in flight off-lock");
    // The close reads the workers' panic count before it requests the
    // shutdown, so a panic sent once the request is seen lands after it.
    let shutdown_requested = runtime
        .background_shutdown_requested_flag_for_test()
        .expect("a durable runtime has a background controller");
    let releaser = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !shutdown_requested.load(std::sync::atomic::Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "close did not request the background shutdown"
            );
            std::thread::yield_now();
        }
        proceed_tx
            .send(crate::api::runtime::InFlightPublishEnd::Panic)
            .expect("the worker waits to go on");
    });

    let error = runtime
        .close()
        .expect_err("a publish panic during the close's wait fails the close");
    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
    assert_eq!(error.code(), "failed_precondition.storage_api.maintenance");
    assert!(done_rx.recv().is_err(), "the in-flight publish panicked");
    releaser.join().expect("releaser thread");

    runtime
        .close()
        .expect("the runtime stayed open, and a second close completes");
    let reopened = reopen_and_drain(backend);
    assert_eq!(
        read_value(&reopened, b"row-000255").map(|value| value.len()),
        Some(1024),
        "the committed rows survive the panicked publish"
    );
}

/// A background worker that panics after the close has started fails the
/// close, whether or not it holds a publish slot, and leaves the runtime open
/// (DUR-022). The task holds no slot and panics 400 ms after the close
/// requests the shutdown: past the 250 ms after which the close used to
/// detach a worker and miss its panic. A second close then completes.
#[cfg(feature = "localfs")]
#[test]
fn test_a_worker_panic_after_the_close_starts_fails_the_close() {
    use std::time::{Duration, Instant};

    let root = temp_dir_for_api_test("maintenance-close-reports-a-late-worker-panic");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    // The default policy: only it runs maintenance on background worker threads.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    let shutdown_requested = runtime
        .background_shutdown_requested_flag_for_test()
        .expect("a durable runtime has a background controller");
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    assert!(
        runtime.run_on_background_worker_for_test(Box::new(move || {
            started_tx.send(()).expect("signal the task started");
            let deadline = Instant::now() + Duration::from_secs(10);
            while !shutdown_requested.load(std::sync::atomic::Ordering::Acquire) {
                assert!(
                    Instant::now() < deadline,
                    "close did not request the background shutdown"
                );
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_millis(400));
            // `resume_unwind` skips the panic hook, which keeps the test output quiet.
            std::panic::resume_unwind(Box::new("a worker panicked after the close started"));
        })),
        "a background worker takes the task"
    );
    started_rx.recv().expect("the task is running");

    let error = runtime
        .close()
        .expect_err("a worker panic after the close starts fails the close");
    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
    assert_eq!(error.code(), "failed_precondition.storage_api.maintenance");
    runtime
        .close()
        .expect("the runtime stayed open, and a second close completes");
}

/// Direction control for the test above: a worker panic recorded before the
/// close starts does not fail the close. The close compares the panic count
/// against the count it read before it requested the shutdown, so only a
/// later panic fails it (DUR-022).
#[cfg(feature = "localfs")]
#[test]
fn test_a_worker_panic_before_the_close_does_not_fail_it() {
    use std::time::{Duration, Instant};

    let root = temp_dir_for_api_test("maintenance-close-ignores-an-earlier-worker-panic");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    // The default policy: only it runs maintenance on background worker threads.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    assert!(
        runtime.run_on_background_worker_for_test(Box::new(|| {
            // `resume_unwind` skips the panic hook, which keeps the test output quiet.
            std::panic::resume_unwind(Box::new("a worker panicked before the close"));
        })),
        "a background worker takes the task"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stats = runtime
            .wait_background_idle_until_for_test(Duration::from_millis(250))
            .expect("a durable runtime has background stats");
        if stats.worker_panics == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the worker panic was never recorded"
        );
    }

    let summary = runtime
        .close()
        .expect("a worker panic before the close starts does not fail it");
    assert_eq!(summary.state(), StorageRuntimeState::Closed);
}

/// Every file under `root` with its bytes, keyed by its path below `root`.
#[cfg(feature = "localfs")]
fn directory_contents(
    root: &std::path::Path,
) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    fn walk(
        dir: &std::path::Path,
        root: &std::path::Path,
        files: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
    ) {
        for entry in std::fs::read_dir(dir).expect("read a directory").flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, root, files);
            } else {
                let bytes = std::fs::read(&path).expect("read a file");
                let relative = path.strip_prefix(root).expect("a path under the root");
                files.insert(relative.to_path_buf(), bytes);
            }
        }
    }
    let mut files = std::collections::BTreeMap::new();
    walk(root, root, &mut files);
    files
}

/// The paths added, removed or rewritten between two [`directory_contents`].
#[cfg(feature = "localfs")]
fn changed_paths(
    before: &std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
    after: &std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
) -> Vec<std::path::PathBuf> {
    before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .cloned()
        .collect()
}

/// #3753: a background task still building when the close starts publishes
/// nothing once the close has returned. Rows are committed before and after the
/// build starts. The worker is parked between its build and its publish. It is
/// let go when the close returns, or after 250 ms if the close is still waiting
/// for it, as the close does (DUR-022). No file in the directory changes after
/// the close returns, and every committed row reads back.
#[cfg(feature = "localfs")]
fn assert_a_build_that_outlasts_the_close_publishes_nothing(
    build: crate::api::runtime::ParkedBuild,
) {
    use std::sync::mpsc::channel;
    use std::time::Duration;

    let root = temp_dir_for_api_test("maintenance-build-outlasts-close");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    // The default policy: only it runs maintenance on background worker threads.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    commit_named_text_rows(&mut runtime, "before", 256, 1024);

    let (held_tx, held_rx) = channel();
    let (proceed_tx, proceed_rx) = channel();
    let (done_tx, done_rx) = channel();
    let worker = runtime
        .built_worker_for_test(build, held_tx, proceed_rx)
        .expect("a durable runtime");
    assert!(
        runtime.run_on_background_worker_for_test(Box::new(move || {
            worker();
            // Rationale: the test stops listening only once it has failed.
            let _ = done_tx.send(());
        })),
        "a background worker takes the task"
    );
    held_rx
        .recv()
        .expect("the task is built and not yet published");
    commit_named_text_rows(&mut runtime, "after", 32, 1024);
    let (returned_tx, returned_rx) = channel::<()>();
    let releaser = std::thread::spawn(move || {
        // Rationale: a timeout means the close is waiting for the worker; let it go.
        let _ = returned_rx.recv_timeout(Duration::from_millis(250));
        // Rationale: the worker stops listening only once it has failed.
        let _ = proceed_tx.send(());
    });

    runtime.close().expect("close");
    let at_close = directory_contents(&root);
    // Rationale: the releaser has already let the worker go if it timed out.
    let _ = returned_tx.send(());
    done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("the worker finishes");
    releaser.join().expect("releaser thread");
    let changed = changed_paths(&at_close, &directory_contents(&root));
    assert!(
        changed.is_empty(),
        "files changed after the close returned: {changed:?}"
    );

    let reopened = reopen_and_drain(backend);
    for key in [b"before-000255".as_slice(), b"after-000031".as_slice()] {
        assert_eq!(
            read_value(&reopened, key).map(|value| value.len()),
            Some(1024),
            "{} reads back",
            String::from_utf8_lossy(key)
        );
    }
}

#[cfg(feature = "localfs")]
#[test]
fn test_a_flush_that_outlasts_the_close_publishes_nothing_after_it_returns() {
    assert_a_build_that_outlasts_the_close_publishes_nothing(
        crate::api::runtime::ParkedBuild::Flush,
    );
}

#[cfg(feature = "localfs")]
#[test]
fn test_a_checkpoint_that_outlasts_the_close_publishes_nothing_after_it_returns() {
    assert_a_build_that_outlasts_the_close_publishes_nothing(
        crate::api::runtime::ParkedBuild::Checkpoint,
    );
}

/// #3869: a table-manifest persist in flight at close never lands over the next
/// session's manifest. The persist is parked in flight on a background worker
/// and let go 500 ms after the close starts. The close returns only once the
/// persist has finished (DUR-022). The same process then reopens the path,
/// writes more rows and closes, which flushes those rows into a table,
/// publishes its manifest, checkpoints over the table and truncates the WAL. A
/// third session reads every row of both sessions.
#[cfg(feature = "localfs")]
#[test]
fn test_a_persist_in_flight_at_close_never_lands_over_the_next_session() {
    use std::sync::mpsc::{channel, TryRecvError};
    use std::time::Duration;

    let root = temp_dir_for_api_test("maintenance-persist-outlasts-close");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    // The default policy: only it runs maintenance on background worker threads.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard);
    let open = || {
        StorageRuntime::open_with_backend(options, backend)
            .expect("open durable runtime")
            .into_runtime()
    };
    let mut first = open();
    commit_named_text_rows(&mut first, "first", 256, 1024);

    let (held_tx, held_rx) = channel();
    let (proceed_tx, proceed_rx) = channel();
    let (done_tx, done_rx) = channel();
    let worker = first
        .flush_publish_in_flight_worker_for_test(held_tx, proceed_rx)
        .expect("a durable runtime");
    assert!(
        first.run_on_background_worker_for_test(Box::new(move || {
            // Rationale: the test stops listening only once it has failed.
            let _ = done_tx.send(worker());
        })),
        "a background worker takes the flush"
    );
    held_rx.recv().expect("the persist is in flight off-lock");
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(500));
        // Rationale: the worker stops listening only once it has failed.
        let _ = proceed_tx.send(crate::api::runtime::InFlightPublishEnd::Persist);
    });

    first.close().expect("first close");
    assert!(
        !matches!(done_rx.try_recv(), Err(TryRecvError::Empty)),
        "the first close returned while its persist was still in flight"
    );
    releaser.join().expect("releaser thread");
    let mut second = open();
    commit_named_text_rows(&mut second, "second", 256, 1024);
    second.close().expect("second close");

    let third = reopen_and_drain(backend);
    for key in [b"first-000255".as_slice(), b"second-000255".as_slice()] {
        assert_eq!(
            read_value(&third, key).map(|value| value.len()),
            Some(1024),
            "{} reads back",
            String::from_utf8_lossy(key)
        );
    }
}

/// DUR-022: a clean close returns only once every background worker has
/// finished. A task is parked on a real background worker and let go 1 s after
/// the close starts, well past the 250 ms the close used to wait before
/// detaching it. The task has finished by the time the close returns.
#[cfg(feature = "localfs")]
#[test]
fn test_close_returns_only_after_its_background_workers_finish() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc::channel, Arc};
    use std::time::Duration;

    let root = temp_dir_for_api_test("maintenance-close-joins-workers");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    // The default policy: only it runs maintenance on background worker threads.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    let (started_tx, started_rx) = channel();
    let (proceed_tx, proceed_rx) = channel::<()>();
    let finished = Arc::new(AtomicBool::new(false));
    let worker_finished = Arc::clone(&finished);
    assert!(
        runtime.run_on_background_worker_for_test(Box::new(move || {
            // Rationale: the test stops listening only once it has failed.
            let _ = started_tx.send(());
            // Rationale: a closed channel also lets the task finish.
            let _ = proceed_rx.recv();
            worker_finished.store(true, Ordering::Release);
        })),
        "a background worker takes the task"
    );
    started_rx.recv().expect("the task is running");
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(1));
        // Rationale: the task stops listening only once it has finished.
        let _ = proceed_tx.send(());
    });

    runtime.close().expect("close");
    assert!(
        finished.load(Ordering::Acquire),
        "close returned while a background worker was still running"
    );
    releaser.join().expect("releaser thread");
}

/// The close's cancel flag stops a drain round before it starts a task. A
/// flag set before the round makes it do nothing at all, not even record its
/// idle wake; a flag set once the round has started stops it before its first
/// task. Either way the queued task stays queued, and the same round without
/// the flag runs it.
#[cfg(feature = "localfs")]
#[test]
fn test_a_cancelled_drain_round_starts_no_task() {
    use crate::api::runtime::DrainCancel;
    use crate::lifecycle::ReclaimWakeOrigin;

    let root = temp_dir_for_api_test("maintenance-cancelled-drain-round");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    // Enqueue-only: no worker runs the queued task, so only the rounds below can.
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    commit_text_rows(&mut runtime, 32, 1024);
    runtime
        .enqueue_lifecycle_maintenance_for_test(
            crate::lifecycle::MaintenanceTaskRequest::checkpoint(),
        )
        .expect("enqueue a checkpoint");
    let pending = |runtime: &StorageRuntime<'_>| {
        runtime
            .maintenance_status()
            .expect("maintenance status")
            .pending_tasks()
    };
    let idle_wakes = |runtime: &StorageRuntime<'_>| {
        runtime
            .reclaim_ledger_for_test()
            .expect("a durable runtime")
            .idle_wakes()
    };
    let queued = pending(&runtime);
    assert!(queued > 0, "a task is queued");
    let wakes = idle_wakes(&runtime);

    assert_eq!(
        runtime
            .run_durable_drain_round_for_test(DrainCancel::BeforeTheRound, ReclaimWakeOrigin::Idle),
        Some(0),
        "a round cancelled before it starts completes no task"
    );
    assert_eq!(
        idle_wakes(&runtime),
        wakes,
        "a round cancelled before it starts records no wake"
    );
    assert_eq!(pending(&runtime), queued, "the queued task stays queued");
    assert_eq!(
        runtime.run_durable_drain_round_for_test(
            DrainCancel::OnceTheRoundStarts,
            ReclaimWakeOrigin::Ordinary
        ),
        Some(0),
        "a round cancelled once it starts completes no task"
    );
    assert_eq!(pending(&runtime), queued, "the queued task stays queued");
    assert!(
        runtime
            .run_durable_drain_round_for_test(DrainCancel::Never, ReclaimWakeOrigin::Ordinary)
            .expect("a durable runtime")
            > 0,
        "the same round without the flag runs the task"
    );
    runtime.close().expect("close");
}

/// #3625 direction control: a small delta stays in the close snapshot — no
/// table (and no level-0 churn) for a short session.
#[cfg(feature = "localfs")]
#[test]
fn api_close_keeps_a_small_delta_in_the_snapshot() {
    let root = temp_dir_for_api_test("maintenance-close-flush-small-delta");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let inline = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    let mut runtime = StorageRuntime::open_with_backend(inline, backend)
        .expect("open durable runtime")
        .into_runtime();
    commit_text_rows(&mut runtime, 8, 256);
    runtime.close().expect("close");
    assert!(
        table_data_object_files(&root).is_empty(),
        "a small delta is not worth a table"
    );
    assert!(snapshot_bytes_on_disk(&root) > 0, "the snapshot holds it");
    let reopened = reopen_and_drain(backend);
    assert_eq!(
        read_value(&reopened, b"row-000007").map(|value| value.len()),
        Some(256)
    );
}

/// A backend that refuses deletes during the close-time sweep must not turn
/// the clean close into a failure: the close completes and the debt stays on
/// disk (what reclaims it afterwards is #3608).
#[cfg(feature = "localfs")]
#[test]
fn api_close_reclaim_fault_leaves_the_debt_for_the_next_open() {
    use crate::testkit::{BackendOperation, FaultKind, FaultMode, FaultRule, FaultScript};
    let root = temp_dir_for_api_test("maintenance-close-drain-fault");
    let faulting = crate::testkit::leak_static(StorageBackend::faulting_local_fs(
        root.clone(),
        FaultScript::new([FaultRule::with_mode(
            BackendOperation::DeleteObject,
            std::num::NonZeroU64::new(1).expect("nonzero"),
            FaultKind::Unavailable,
            FaultMode::Continuously,
        )]),
    ));
    let (mut runtime, superseded, before_close) = plant_reclaim_debt(faulting, &root);
    let expected: std::collections::BTreeSet<String> =
        before_close.difference(&superseded).cloned().collect();

    runtime
        .close()
        .expect("a failing close-time reclaim never fails the close");
    assert!(
        superseded
            .iter()
            .all(|object| table_data_object_files(&root).contains(object)),
        "refused deletes leave the debt on disk"
    );

    // #3608 (slice 8): the refused deletes left this branch's quarantine
    // entries with their sources still on disk. The next open's mark names
    // them retry candidates, the sweep retries the delete through the existing
    // entries, and the chained purge removes the copies.
    let healthy = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut reopened = reopen_and_drain(healthy);
    assert_eq!(
        table_data_object_files(&root),
        expected,
        "the reopen retries the refused source deletes"
    );
    assert!(
        quarantine_object_files(&root).is_empty(),
        "the purge removed the quarantine copies"
    );
    let ledger = reopened
        .reclaim_ledger_for_test()
        .expect("durable runtime has a reclaim ledger");
    let sweep = ledger
        .last(ReclaimFamily::TableObjectSweep)
        .expect("the reopen's sweep is recorded");
    assert_eq!(sweep.outcome(), ReclaimOutcome::Reclaimed, "{sweep:?}");
    assert_eq!(
        sweep.objects_affected(),
        superseded.len(),
        "every refused source was retried: {sweep:?}"
    );
    assert_eq!(read_value(&reopened, b"gc-a"), Some(b"two".to_vec()));
    reopened.close().expect("close");
}

/// More superseded objects than one sweep stages: the drive runs the extra
/// rounds inside the budget until nothing is left, and purges after each.
#[cfg(feature = "localfs")]
#[test]
fn api_close_reclaim_runs_multiple_rounds_within_the_budget() {
    let root = temp_dir_for_api_test("maintenance-close-drain-multi-round");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let mut runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("open durable runtime")
        .into_runtime();
    // One more L0 object than a single sweep stages.
    for index in 0..=crate::lifecycle::TABLE_OBJECT_SWEEP_MAX_OBJECTS {
        runtime
            .commit(&put_batch(format!("multi-{index}").as_bytes(), b"v"))
            .expect("commit");
        runtime
            .flush_default_branch_for_test()
            .expect("flush one more L0 table");
    }
    let superseded = table_data_object_files(&root);
    assert!(superseded.len() > crate::lifecycle::TABLE_OBJECT_SWEEP_MAX_OBJECTS);
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact");
    let before_close = table_data_object_files(&root);
    let expected: std::collections::BTreeSet<String> =
        before_close.difference(&superseded).cloned().collect();
    assert!(!expected.is_empty(), "the compaction output exists");

    // Staging dozens of objects (each a durable publish) can outrun the
    // default budget on a slow disk; the rounds, not the clock, are under test.
    runtime
        .close_with_options(
            StorageCloseOptions::graceful()
                .with_reclaim_budget(ReclaimBudget::Bounded(std::time::Duration::from_secs(30))),
        )
        .expect("close");
    assert_eq!(table_data_object_files(&root), expected);
    assert!(quarantine_object_files(&root).is_empty());
}

// ---------------------------------------------------------------------------
// Space-reclamation contract §3.1 (slice 8): the idle (quiescence) wake, the
// one-wake-per-quiet-period rule, and debt-aware low-tier fairness.
// ---------------------------------------------------------------------------

/// The idle-wake debounce the slice-8 scenarios open with (manual clock).
#[cfg(feature = "localfs")]
const IDLE_WAKE_DEBOUNCE_MILLIS: u64 = 100;

#[cfg(feature = "localfs")]
fn open_inline_durable_runtime(
    name: &str,
    options: StorageOpenOptions,
) -> (StorageRuntime<'static>, std::path::PathBuf) {
    let root = temp_dir_for_api_test(name);
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let runtime = StorageRuntime::open_with_backend(
        options
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::DeterministicInline,
            )
            .with_quiescence_debounce_millis_for_test(IDLE_WAKE_DEBOUNCE_MILLIS),
        backend,
    )
    .expect("open durable runtime")
    .into_runtime();
    (runtime, root)
}

/// Two flushed L0 tables superseded by a compaction while an off-lock reader
/// holds the pre-compaction view: the chain runs on the inline executor and
/// the sweep defers `ReaderPinned`. Returns the superseded object files.
#[cfg(feature = "localfs")]
fn plant_reader_deferred_debt(
    runtime: &mut StorageRuntime<'static>,
    root: &std::path::Path,
) -> (
    std::collections::BTreeSet<String>,
    std::sync::Arc<crate::branch::read::BranchReadView>,
) {
    runtime
        .commit(&put_batch(b"idle-a", b"one"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime
        .commit(&put_batch(b"idle-a", b"two"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    let superseded = table_data_object_files(root);
    let held_view = runtime
        .load_snapshot_for_test(branch())
        .expect("published snapshot");
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact");
    runtime.wait_background_idle_for_test();
    let deferred = runtime
        .reclaim_ledger_for_test()
        .expect("ledger")
        .last(ReclaimFamily::TableObjectSweep)
        .expect("the sweep ran");
    assert_eq!(deferred.outcome(), ReclaimOutcome::Deferred, "{deferred:?}");
    assert_eq!(
        deferred.deferral(),
        Some(MaintenanceDeferralReason::ReaderPinned)
    );
    assert!(
        superseded
            .iter()
            .all(|object| table_data_object_files(root).contains(object)),
        "the deferred sweep left every superseded object"
    );
    (superseded, held_view)
}

/// The reader drops during a quiet period: no commit, no publish, no explicit
/// verb — the idle wake alone retries the sweep after the debounce, and the
/// superseded objects go.
#[cfg(feature = "localfs")]
#[test]
fn api_idle_wake_retries_a_reader_deferred_sweep_without_any_commit() {
    let (mut runtime, root) = open_inline_durable_runtime(
        "maintenance-idle-wake-retries",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let (superseded, held_view) = plant_reader_deferred_debt(&mut runtime, &root);
    let visible_before = runtime.visible_version_for_test();
    assert!(
        runtime.reclaim_owed_for_test(),
        "the deferred sweep left debt owed"
    );

    drop(held_view);
    // Short of the debounce: nothing fires.
    assert!(
        runtime.advance_maintenance_clock_for_test(std::time::Duration::from_millis(
            IDLE_WAKE_DEBOUNCE_MILLIS - 1
        ))
    );
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime
            .reclaim_ledger_for_test()
            .expect("ledger")
            .idle_wakes(),
        0
    );
    assert!(superseded
        .iter()
        .all(|object| table_data_object_files(&root).contains(object)));

    // The debounce elapses: the one idle wake runs the sweep and its purge.
    assert!(runtime.advance_maintenance_clock_for_test(std::time::Duration::from_millis(1)));
    runtime.wait_background_idle_for_test();

    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(ledger.idle_wakes(), 1, "{ledger:?}");
    assert_eq!(ledger.last_idle_wake(), Some(visible_before), "{ledger:?}");
    let sweep = ledger
        .last(ReclaimFamily::TableObjectSweep)
        .expect("sweep recorded");
    assert_eq!(sweep.outcome(), ReclaimOutcome::Reclaimed, "{sweep:?}");
    assert!(
        superseded
            .iter()
            .all(|object| !table_data_object_files(&root).contains(object)),
        "the idle wake's sweep reclaimed the superseded objects"
    );
    assert_eq!(
        runtime.visible_version_for_test(),
        visible_before,
        "no commit was needed"
    );
    // Only a sweep that finds nothing proves the family clean: the debt stays
    // owed past the purge, and the next quiet period's wake settles it.
    assert!(runtime.reclaim_owed_for_test(), "{ledger:?}");
    runtime
        .commit(&put_batch(b"idle-b", b"three"))
        .expect("commit");
    runtime.wait_background_idle_for_test();
    assert!(
        runtime.advance_maintenance_clock_for_test(std::time::Duration::from_millis(
            IDLE_WAKE_DEBOUNCE_MILLIS
        ))
    );
    runtime.wait_background_idle_for_test();
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(ledger.idle_wakes(), 2, "{ledger:?}");
    assert_eq!(
        ledger
            .last(ReclaimFamily::TableObjectSweep)
            .map(crate::lifecycle::ReclaimPass::outcome),
        Some(ReclaimOutcome::Nothing)
    );
    assert!(
        !runtime.reclaim_owed_for_test(),
        "the clean sweep settled the debt"
    );
    assert_eq!(runtime.suspected_debt_objects_for_test(), 0);
}

/// A runtime with nothing owed arms no idle wake: time passing runs nothing.
#[cfg(feature = "localfs")]
#[test]
fn api_clean_idle_runtime_arms_no_idle_wake() {
    let (runtime, _root) = open_inline_durable_runtime(
        "maintenance-idle-wake-clean",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    runtime
        .commit(&put_batch(b"clean-a", b"one"))
        .expect("commit");
    runtime.wait_background_idle_for_test();
    assert!(!runtime.reclaim_owed_for_test());
    let started_before = runtime.maintenance_status().expect("status").started();

    assert!(
        runtime.advance_maintenance_clock_for_test(std::time::Duration::from_millis(
            IDLE_WAKE_DEBOUNCE_MILLIS * 10
        ))
    );
    runtime.wait_background_idle_for_test();

    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(ledger.idle_wakes(), 0, "{ledger:?}");
    assert_eq!(
        runtime.maintenance_status().expect("status").started(),
        started_before,
        "no task started on the passage of time"
    );
}

/// One idle wake per quiet period: a sweep still deferred at the wake waits
/// for the next activity edge (a commit's drain), which arms a fresh wake.
/// Never a periodic poll against a long-held reader.
#[cfg(feature = "localfs")]
#[test]
fn api_idle_wake_fires_once_per_quiet_period_and_rearms_on_activity() {
    let (mut runtime, root) = open_inline_durable_runtime(
        "maintenance-idle-wake-once",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let (superseded, held_view) = plant_reader_deferred_debt(&mut runtime, &root);
    let debounce = std::time::Duration::from_millis(IDLE_WAKE_DEBOUNCE_MILLIS);

    // Wake 1: the reader is still held, the sweep defers again.
    assert!(runtime.advance_maintenance_clock_for_test(debounce));
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime
            .reclaim_ledger_for_test()
            .expect("ledger")
            .idle_wakes(),
        1
    );
    assert!(runtime.reclaim_owed_for_test());
    // Time alone never wakes again in the same quiet period.
    for _ in 0..3 {
        assert!(runtime.advance_maintenance_clock_for_test(debounce));
        runtime.wait_background_idle_for_test();
    }
    assert_eq!(
        runtime
            .reclaim_ledger_for_test()
            .expect("ledger")
            .idle_wakes(),
        1,
        "the quiet period's one idle wake is spent"
    );
    assert!(superseded
        .iter()
        .all(|object| table_data_object_files(&root).contains(object)));

    // Activity (a commit's ordinary drain) starts a new quiet period.
    runtime
        .commit(&put_batch(b"idle-b", b"three"))
        .expect("commit");
    runtime.wait_background_idle_for_test();
    assert!(runtime.advance_maintenance_clock_for_test(debounce));
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime
            .reclaim_ledger_for_test()
            .expect("ledger")
            .idle_wakes(),
        2
    );

    // The reader goes; the next period's wake reclaims.
    drop(held_view);
    runtime
        .commit(&put_batch(b"idle-c", b"four"))
        .expect("commit");
    runtime.wait_background_idle_for_test();
    assert!(runtime.advance_maintenance_clock_for_test(debounce));
    runtime.wait_background_idle_for_test();
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(ledger.idle_wakes(), 3, "{ledger:?}");
    assert!(
        superseded
            .iter()
            .all(|object| !table_data_object_files(&root).contains(object)),
        "the third wake's sweep reclaimed the superseded objects"
    );
    // The debt stays owed until a sweep proves the family clean (the next
    // quiet period's wake); see the retry scenario for that settle.
    assert!(runtime.reclaim_owed_for_test(), "{ledger:?}");
}

/// #3645: a reader released AFTER the quiet period spent its one idle wake
/// still gets its debt reclaimed with no further write — the last release of a
/// retired view re-arms the idle wake while reclaim waits on a reader. Only the
/// LAST handle's release counts: dropping one of two clones wakes nothing.
#[cfg(feature = "localfs")]
#[test]
fn api_reader_release_after_the_idle_retry_rearms_reclaim() {
    let (mut runtime, root) = open_inline_durable_runtime(
        "maintenance-late-reader-release",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let (superseded, held_view) = plant_reader_deferred_debt(&mut runtime, &root);
    let debounce = std::time::Duration::from_millis(IDLE_WAKE_DEBOUNCE_MILLIS);
    let visible_before = runtime.visible_version_for_test();

    // The quiet period's one idle wake runs while the reader is held: it
    // defers again and spends the wake.
    assert!(runtime.advance_maintenance_clock_for_test(debounce));
    runtime.wait_background_idle_for_test();
    let idle_wakes = |runtime: &StorageRuntime<'static>| {
        runtime
            .reclaim_ledger_for_test()
            .expect("ledger")
            .idle_wakes()
    };
    assert_eq!(idle_wakes(&runtime), 1);

    // Releasing one of two handles is not a release of the view.
    let second_handle = std::sync::Arc::clone(&held_view);
    drop(held_view);
    for _ in 0..3 {
        assert!(runtime.advance_maintenance_clock_for_test(debounce));
        runtime.wait_background_idle_for_test();
    }
    assert_eq!(idle_wakes(&runtime), 1, "a live handle still pins the view");
    assert!(superseded
        .iter()
        .all(|object| table_data_object_files(&root).contains(object)));

    // The last handle goes: one debounce later the re-armed wake reclaims.
    drop(second_handle);
    assert!(runtime.advance_maintenance_clock_for_test(debounce));
    runtime.wait_background_idle_for_test();
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(ledger.idle_wakes(), 2, "{ledger:?}");
    assert!(
        superseded
            .iter()
            .all(|object| !table_data_object_files(&root).contains(object)),
        "the released reader's debt was reclaimed without another write"
    );
    assert_eq!(runtime.visible_version_for_test(), visible_before);

    // Nothing waits on a reader now: time alone wakes nothing further.
    let settled = idle_wakes(&runtime);
    for _ in 0..3 {
        assert!(runtime.advance_maintenance_clock_for_test(debounce));
        runtime.wait_background_idle_for_test();
    }
    assert_eq!(idle_wakes(&runtime), settled);
}

/// #3645: close removes the release waker, so a reader holding a view past the
/// close carries no scheduler state and its release fires nothing.
#[cfg(feature = "localfs")]
#[test]
fn api_close_removes_the_view_release_waker() {
    let (mut runtime, root) = open_inline_durable_runtime(
        "maintenance-close-removes-release-waker",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let (_superseded, held_view) = plant_reader_deferred_debt(&mut runtime, &root);
    let signal = runtime
        .view_release_signal_for_test()
        .expect("a durable runtime has a release signal");
    assert!(signal.waker_installed_for_test());
    assert!(signal.reclaim_waits_on_reader());

    runtime
        .close_with_options(
            StorageCloseOptions::graceful().with_reclaim_budget(ReclaimBudget::Disabled),
        )
        .expect("close");
    assert!(
        !signal.waker_installed_for_test(),
        "close removed the waker"
    );
    drop(held_view);
}

/// #3645: only a durable runtime has a release signal — cache mode runs no
/// reclaim, so nothing can wait on a reader there.
#[cfg(feature = "localfs")]
#[test]
fn api_only_a_durable_runtime_has_a_view_release_signal() {
    assert!(open_manual_runtime()
        .view_release_signal_for_test()
        .is_none());
    let (runtime, _root) = open_inline_durable_runtime(
        "maintenance-durable-has-release-signal",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    assert!(runtime.view_release_signal_for_test().is_some());
    // The runtime's debug form carries the slot, including its release signal.
    let rendered = format!("{runtime:?}");
    for fact in [
        "RuntimeSlot",
        "published_branches",
        "commit_waiters",
        "release_signal: Some(ViewReleaseSignal",
    ] {
        assert!(
            rendered.contains(fact),
            "{fact} missing from the runtime debug form"
        );
    }
}

/// #3645 direction control: releasing a retired reader when no reclaim waits on
/// a reader arms nothing — the release signal is not a periodic poll.
#[cfg(feature = "localfs")]
#[test]
fn api_reader_release_with_nothing_owed_arms_no_wake() {
    let (mut runtime, _root) = open_inline_durable_runtime(
        "maintenance-release-nothing-owed",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    runtime
        .commit(&put_batch(b"release-a", b"one"))
        .expect("commit");
    let held_view = runtime
        .load_snapshot_for_test(branch())
        .expect("published snapshot");
    // A structural change (the flush install) republishes, retiring the view.
    runtime
        .flush_default_branch_for_test()
        .expect("flush retires the held view");
    runtime.wait_background_idle_for_test();
    assert!(!runtime.reclaim_owed_for_test());
    let started_before = runtime.maintenance_status().expect("status").started();

    assert!(
        runtime.retired_readers_alive_for_test(),
        "the flush retired the held view"
    );
    drop(held_view);
    assert!(!runtime.retired_readers_alive_for_test());
    assert!(
        runtime.advance_maintenance_clock_for_test(std::time::Duration::from_millis(
            IDLE_WAKE_DEBOUNCE_MILLIS * 10
        ))
    );
    runtime.wait_background_idle_for_test();
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(ledger.idle_wakes(), 0, "{ledger:?}");
    assert_eq!(
        runtime.maintenance_status().expect("status").started(),
        started_before
    );
}

/// Debt settled between arming and firing: the idle wake finds nothing owed
/// and queues no sweep — the ledger records the wake and no new pass.
#[cfg(feature = "localfs")]
#[test]
fn api_idle_wake_after_the_debt_settled_queues_no_sweep() {
    let (mut runtime, root) = open_inline_durable_runtime(
        "maintenance-idle-wake-settled",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let (superseded, held_view) = plant_reader_deferred_debt(&mut runtime, &root);
    drop(held_view);
    // Two explicit reclaims: the first stages and purges, the second's sweep
    // finds nothing and settles the debt — all before the debounce elapses.
    let reclaim =
        MaintenanceRequest::new(MaintenanceTask::Reclaim, MaintenanceScope::Branch(branch()));
    for _ in 0..2 {
        runtime.maintenance(&reclaim).expect("reclaim");
        runtime.wait_background_idle_for_test();
    }
    assert!(superseded
        .iter()
        .all(|object| !table_data_object_files(&root).contains(object)));
    assert!(
        !runtime.reclaim_owed_for_test(),
        "the second sweep settled the debt"
    );
    let passes_before = runtime
        .reclaim_ledger_for_test()
        .expect("ledger")
        .totals()
        .passes();

    assert!(
        runtime.advance_maintenance_clock_for_test(std::time::Duration::from_millis(
            IDLE_WAKE_DEBOUNCE_MILLIS
        ))
    );
    runtime.wait_background_idle_for_test();

    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(
        ledger.idle_wakes(),
        1,
        "the armed wake still fires: {ledger:?}"
    );
    assert_eq!(
        ledger.totals().passes(),
        passes_before,
        "a wake with nothing owed runs no pass: {ledger:?}"
    );
}

/// The foreground verb wakes the worker only for the follow-ups it queued. A
/// verb that leaves nothing pending is not an activity edge: it runs no empty
/// round and does not re-open the quiet period whose one idle wake is spent —
/// time alone still wakes nothing, exactly as before the verb.
#[cfg(feature = "localfs")]
#[test]
fn api_foreground_verb_with_nothing_queued_is_not_an_activity_edge() {
    let (mut runtime, root) = open_inline_durable_runtime(
        "maintenance-verb-no-wake",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let (_superseded, _held_view) = plant_reader_deferred_debt(&mut runtime, &root);
    let debounce = std::time::Duration::from_millis(IDLE_WAKE_DEBOUNCE_MILLIS);
    // Spend the quiet period's one idle wake; the reader still pins the sweep.
    assert!(runtime.advance_maintenance_clock_for_test(debounce));
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime
            .reclaim_ledger_for_test()
            .expect("ledger")
            .idle_wakes(),
        1
    );
    assert!(runtime.reclaim_owed_for_test());
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0
    );

    // A flush with nothing to flush queues no follow-up.
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&flush).expect("flush verb");
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0,
        "the verb left nothing queued"
    );
    let started_after_verb = runtime.maintenance_status().expect("status").started();

    for _ in 0..3 {
        assert!(runtime.advance_maintenance_clock_for_test(debounce));
        runtime.wait_background_idle_for_test();
    }
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(
        ledger.idle_wakes(),
        1,
        "a verb with nothing queued must not wake the worker and re-arm the spent period: {ledger:?}"
    );
    assert_eq!(
        runtime.maintenance_status().expect("status").started(),
        started_after_verb,
        "no task started on the passage of time"
    );
}

/// A round's pending count is the queue's size plus the armed preheat flag:
/// a round that made progress with work still queued re-arms the next round
/// by itself, so the follow-ups one task chains drain without any further
/// external wake. One task per wake makes every chained follow-up its own
/// round; a single enqueue (one wake) is the only external signal.
#[cfg(feature = "localfs")]
#[test]
fn api_round_with_work_still_queued_rearms_without_an_external_wake() {
    let (runtime, _root) = open_inline_durable_runtime(
        "maintenance-round-rearm",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_background_max_tasks_per_wake(1),
    );
    for index in 0..3u8 {
        runtime
            .commit(&put_batch(format!("rearm-{index}").as_bytes(), b"value"))
            .expect("commit");
    }
    runtime.wait_background_idle_for_test();
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0
    );

    // One wake, several tasks: the completed checkpoint chains its snapshot
    // prune and WAL-truncation follow-ups, each drained by its own round.
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Global,
        ))
        .expect("enqueue checkpoint");
    runtime.wait_background_idle_for_test();

    let status = runtime.maintenance_status().expect("status");
    assert_eq!(
        status.pending_tasks(),
        0,
        "every chained follow-up drained on self-armed rounds: {status:?}"
    );
    assert!(
        status.completed() >= 2,
        "the checkpoint and at least one follow-up ran: {status:?}"
    );
    let after = runtime
        .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
        .expect("diagnostics");
    assert!(after.checkpoint().snapshot_id().is_some());
}

/// A fixed-point compaction that removes no input table owes nothing: it
/// notes no debt and queues no mark, so compacting a branch with nothing to
/// compact leaves the reclaim ledger and the queue untouched.
#[cfg(feature = "localfs")]
#[test]
fn api_compaction_that_removes_no_input_queues_no_mark() {
    let (mut runtime, _root) = open_inline_durable_runtime(
        "maintenance-compact-no-input",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    runtime.commit(&put_batch(b"solo", b"one")).expect("commit");
    runtime.wait_background_idle_for_test();
    assert!(!runtime.reclaim_owed_for_test());
    let started_before = runtime.maintenance_status().expect("status").started();

    // No durable table on the branch: the compaction drains to its fixed
    // point at once and removes nothing.
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact");
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0,
        "nothing removed, nothing to mark"
    );
    assert!(
        !runtime.reclaim_owed_for_test(),
        "a compaction that removed nothing notes no debt"
    );
    runtime.wait_background_idle_for_test();
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(
        ledger.last(ReclaimFamily::TableObjectMark),
        None,
        "{ledger:?}"
    );
    assert_eq!(
        runtime.maintenance_status().expect("status").started(),
        started_before,
        "no task started for a no-op compaction"
    );
}

/// The per-task runners share the rule: only a `Completed` rewrite dropped
/// input refs, so a compaction or materialization that finds nothing to do
/// notes no debt and queues no mark (direction control for the debt note at
/// each runner's completion site).
#[cfg(feature = "localfs")]
#[test]
fn api_noop_compaction_and_materialization_runners_owe_nothing() {
    let (mut runtime, _root) = open_inline_durable_runtime(
        "maintenance-noop-runners",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    runtime.commit(&put_batch(b"solo", b"one")).expect("commit");
    runtime.wait_background_idle_for_test();
    assert!(!runtime.reclaim_owed_for_test());

    // No durable table: the compaction runner itself finds nothing to rewrite.
    runtime
        .force_branch_compaction_for_test(branch())
        .expect("forced compaction");
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0,
        "a no-op compaction queues no mark"
    );
    assert!(
        !runtime.reclaim_owed_for_test(),
        "a no-op compaction notes no debt"
    );

    // A root branch holds no inherited layers: nothing to materialize.
    let materialize = MaintenanceRequest::new(
        MaintenanceTask::Materialize,
        MaintenanceScope::Branch(branch()),
    );
    let summary = runtime.maintenance(&materialize).expect("materialize");
    assert_eq!(summary.status(), MaintenanceSummaryStatus::Deferred);
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0,
        "a no-op materialization queues no mark"
    );
    assert!(
        !runtime.reclaim_owed_for_test(),
        "a no-op materialization notes no debt"
    );
    // The inline scheduler would run a wrongly queued mark at once, leaving
    // nothing pending; the ledger is where it would show.
    runtime.wait_background_idle_for_test();
    let ledger = runtime.reclaim_ledger_for_test().expect("ledger");
    assert_eq!(
        ledger.last(ReclaimFamily::TableObjectMark),
        None,
        "neither no-op runner queued a mark: {ledger:?}"
    );
}

/// Close with an idle wake armed: the close completes (its own drive tries the
/// sweep once more and yields to the held reader) and the armed wake is
/// cancelled with the workers — it never fires into a closed runtime.
#[cfg(feature = "localfs")]
#[test]
fn api_close_cancels_an_armed_idle_wake() {
    let (mut runtime, root) = open_inline_durable_runtime(
        "maintenance-idle-wake-close",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
    );
    let (superseded, held_view) = plant_reader_deferred_debt(&mut runtime, &root);
    assert!(runtime.reclaim_owed_for_test());

    let close = runtime.close().expect("close");
    assert!(close.maintenance_drained());
    // A closed runtime has no clock to advance and no worker to wake.
    assert!(!runtime.advance_maintenance_clock_for_test(std::time::Duration::from_secs(1)));
    assert!(superseded
        .iter()
        .all(|object| table_data_object_files(&root).contains(object)));
    drop(held_view);
}

/// Debt-aware fairness: with suspected debt at the threshold a round services
/// the low tier ahead of an upper-tier task even before the fairness floor;
/// below the threshold the ladder runs the upper tier first.
#[cfg(feature = "localfs")]
fn fairness_scenario(name: &str, threshold_objects: u64) -> (bool, bool) {
    let (mut runtime, _root) = open_inline_durable_runtime(
        name,
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_background_max_tasks_per_wake(1)
            .with_low_tier_debt_threshold_objects_for_test(threshold_objects),
    );
    runtime
        .commit(&put_batch(b"fair-a", b"one"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush first L0 table");
    runtime
        .commit(&put_batch(b"fair-a", b"two"))
        .expect("commit");
    runtime
        .flush_default_branch_for_test()
        .expect("flush second L0 table");
    // The compaction drops two input refs: debt 2, the mark queued and run by
    // the notified single-task round; the sweep it chains stays queued.
    let compact =
        MaintenanceRequest::new(MaintenanceTask::Compact, MaintenanceScope::Branch(branch()));
    runtime.maintenance(&compact).expect("compact");
    assert!(runtime.reclaim_owed_for_test());
    assert!(runtime.suspected_debt_objects_for_test() >= 2);
    let sweep_ran_before = runtime
        .reclaim_ledger_for_test()
        .expect("ledger")
        .last(ReclaimFamily::TableObjectSweep)
        .is_some();
    // An upper-tier task (a checkpoint of the two commits) joins the queue; the
    // enqueue's wake runs exactly one round of one task.
    runtime
        .commit(&put_batch(b"fair-b", b"three"))
        .expect("commit");
    runtime
        .enqueue_lifecycle_maintenance_for_test(
            crate::lifecycle::MaintenanceTaskRequest::checkpoint(),
        )
        .expect("enqueue checkpoint");
    // The enqueue's wake coalesces onto the round the mark's chain queued;
    // run exactly that one round of one task.
    assert!(runtime.run_one_background_round_for_test());
    let sweep_ran_after = runtime
        .reclaim_ledger_for_test()
        .expect("ledger")
        .last(ReclaimFamily::TableObjectSweep)
        .is_some();
    runtime.wait_background_idle_for_test();
    (sweep_ran_before, sweep_ran_after)
}

#[cfg(feature = "localfs")]
#[test]
fn api_debt_at_the_threshold_services_reclaim_before_the_fairness_floor() {
    let (before, after) = fairness_scenario("maintenance-fairness-debt", 2);
    assert!(!before, "the sweep was still queued behind the mark");
    assert!(
        after,
        "with debt at the threshold the round ran the sweep, not the checkpoint"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn api_debt_below_the_threshold_keeps_the_upper_tier_first() {
    let (before, after) = fairness_scenario("maintenance-fairness-floor", 1_000);
    assert!(!before, "the sweep was still queued behind the mark");
    assert!(
        !after,
        "below the threshold the ladder ran the checkpoint first; the sweep waits for the floor"
    );
}

/// #3646 (from the external #3596 review): before the sweep moves a
/// superseded input, the catalogue still records it and the audit counts it
/// as unreferenced; the Audit tier's table and unreferenced facts must still
/// add up to the physical table bytes, each file counted once.
#[cfg(feature = "localfs")]
#[test]
fn api_audit_footprint_families_are_disjoint_before_the_sweep() {
    let root = temp_dir_for_api_test("review-3596-footprint-overlap");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let (runtime, _, _) = plant_reclaim_debt(backend, &root);
    let footprint = runtime
        .diagnostics(
            DiagnosticsRequest::new(DiagnosticsScope::Global).with_detail(DiagnosticsDetail::Audit),
        )
        .expect("audit")
        .footprint();
    let actual = table_data_object_bytes(&root);
    assert!(
        footprint.unreferenced_bytes().unwrap() > 0,
        "fixture has debt"
    );
    assert_eq!(
        footprint.live_table_bytes().unwrap() + footprint.unreferenced_bytes().unwrap(),
        actual,
        "canonical table families must not count a file twice: {footprint:?}"
    );
}

/// #3646, the other side of the overlap: after a reopen the table catalog holds
/// only the tables the manifests reference, so the prior session's orphans are
/// unreferenced but NOT catalogued — the live figure must not subtract them.
#[cfg(feature = "localfs")]
#[test]
fn api_audit_footprint_does_not_subtract_uncatalogued_orphans() {
    let (root, backend, superseded, _) =
        plant_reclaim_debt_and_close("maintenance-footprint-uncatalogued-orphans");
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    let runtime = StorageRuntime::open_with_backend(options, backend)
        .expect("reopen durable runtime")
        .into_runtime();
    let footprint = runtime
        .diagnostics(
            DiagnosticsRequest::new(DiagnosticsScope::Global).with_detail(DiagnosticsDetail::Audit),
        )
        .expect("audit")
        .footprint();
    assert_eq!(
        footprint.unreferenced_objects(),
        Some(superseded.len()),
        "{footprint:?}"
    );
    assert_eq!(
        footprint.live_table_bytes().unwrap() + footprint.unreferenced_bytes().unwrap(),
        table_data_object_bytes(&root),
        "each file counted once, orphans uncatalogued: {footprint:?}"
    );
}

/// #3644 (from the external #3596 review): the close's reclaim budget also
/// governs reclaim tasks that were already queued before the close — a
/// disabled or zero budget starts none of them, and the debt stays on disk for
/// the next open to reclaim.
#[cfg(feature = "localfs")]
#[test]
fn api_disabled_close_budget_leaves_an_already_queued_sweep_for_the_next_open() {
    let root = temp_dir_for_api_test("review-3596-disabled-queued");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let (mut runtime, _, before) = plant_reclaim_debt(backend, &root);
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Quarantine,
            MaintenanceScope::Global,
        ))
        .expect("queue sweep");
    runtime
        .close_with_options(
            StorageCloseOptions::graceful().with_reclaim_budget(ReclaimBudget::Disabled),
        )
        .expect("close");
    assert_eq!(
        table_data_object_files(&root),
        before,
        "disabled close must leave already queued reclaim debt intact"
    );
}

/// #3644 (from the external #3596 review): the close's reclaim budget also
/// governs reclaim tasks that were already queued before the close — a
/// disabled or zero budget starts none of them, and the debt stays on disk for
/// the next open to reclaim.
#[cfg(feature = "localfs")]
#[test]
fn api_zero_close_budget_leaves_an_already_queued_sweep_for_the_next_open() {
    let root = temp_dir_for_api_test("review-3596-zero-queued");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let (mut runtime, _, before) = plant_reclaim_debt(backend, &root);
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Quarantine,
            MaintenanceScope::Global,
        ))
        .expect("queue sweep");
    runtime
        .close_with_options(
            StorageCloseOptions::graceful()
                .with_reclaim_budget(ReclaimBudget::Bounded(std::time::Duration::ZERO)),
        )
        .expect("close");
    assert_eq!(
        table_data_object_files(&root),
        before,
        "zero budget must cover already queued reclaim tasks"
    );
}

// ---- #3643: sealed timeline segments -------------------------------------

/// #3643: every timeline segment object under `root`, as `id/ordinal` names.
#[cfg(feature = "localfs")]
fn timeline_segment_files(root: &std::path::Path) -> std::collections::BTreeSet<String> {
    let mut files = std::collections::BTreeSet::new();
    let Ok(sealings) = std::fs::read_dir(root.join("timeline")) else {
        return files;
    };
    for sealing in sealings.flatten() {
        let Ok(segments) = std::fs::read_dir(sealing.path()) else {
            continue;
        };
        for segment in segments.flatten() {
            if segment.path().is_file() {
                files.insert(format!(
                    "{}/{}",
                    sealing.file_name().to_string_lossy(),
                    segment.file_name().to_string_lossy()
                ));
            }
        }
    }
    files
}

#[cfg(feature = "localfs")]
fn open_timeline_runtime(
    backend: &'static StorageBackend,
    policy: StorageMaintenanceSchedulingPolicy,
    strict: bool,
) -> StorageApiResult<StorageRuntime<'static>> {
    StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(policy)
            .with_strict_recovery(strict),
        backend,
    )
    .map(crate::api::StorageOpenOutcome::into_runtime)
}

/// #3667: commit versions are database-global, so a default branch that was
/// alone again after a fork was deleted owns only some of the versions below a
/// flush-watermark candidate; its table manifest cannot cover the rest, and
/// the proof is incomplete. The inline flush-watermark runner must defer that
/// (as its proof arm and the background runner already do), not fail the
/// drain and record a maintenance failure.
#[cfg(feature = "localfs")]
#[test]
fn api_flush_watermark_defers_when_a_deleted_forks_versions_leave_a_gap() {
    let root = temp_dir_for_api_test("flush-watermark-deleted-fork-gap");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    let child = branch_with(0x67);
    let mut micros = 0;
    let mut commit = |runtime: &mut StorageRuntime<'static>, branch, key: &[u8]| {
        micros += 10;
        runtime
            .commit_for_test(
                &put_batch_for(branch, key, b"v"),
                strata_core::Timestamp::from_micros(micros),
            )
            .expect("commit");
    };
    commit(&mut runtime, branch(), b"gap-a");
    fork_branch(&mut runtime, child);
    commit(&mut runtime, child, b"gap-child-1");
    commit(&mut runtime, branch(), b"gap-b");
    commit(&mut runtime, child, b"gap-child-2");
    commit(&mut runtime, branch(), b"gap-c");
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::Delete,
            Some(BranchGeneration::new(1)),
        ))
        .expect("delete the fork");
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("enqueue flush");

    drain_maintenance_to_idle(&mut runtime);
    let status = runtime.maintenance_status().expect("status");
    assert!(
        status.recent_failures().is_empty(),
        "an incomplete flush-watermark proof defers, it is not a failure: {:?}",
        status.recent_failures()
    );
    assert!(
        runtime
            .read_point(&PointReadRequest::new(
                branch(),
                engine_space(),
                api_key(b"gap-c"),
                ReadBound::Latest,
            ))
            .expect("read")
            .row()
            .is_some(),
        "the default branch still reads its rows"
    );
}

/// #3643: `count` commits to one key, commit `i` (from 0) writing `v{i}` at
/// logical timestamp `(i + 1) * 10`.
#[cfg(feature = "localfs")]
fn commit_timeline_history(runtime: &mut StorageRuntime<'static>, count: u64) {
    for index in 0..count {
        runtime
            .commit_for_test(
                &put_batch(b"history", format!("v{index}").as_bytes()),
                strata_core::Timestamp::from_micros((index + 1) * 10),
            )
            .expect("commit");
    }
}

#[cfg(feature = "localfs")]
fn read_history_at(runtime: &StorageRuntime<'static>, micros: u64) -> StorageApiResult<Vec<u8>> {
    runtime
        .read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"history"),
            ReadBound::AtTimestamp(strata_core::Timestamp::from_micros(micros)),
        ))
        .map(|outcome| {
            outcome
                .row()
                .expect("history row")
                .value()
                .expect("put row")
                .as_bytes()
                .to_vec()
        })
}

#[cfg(feature = "localfs")]
fn checkpoint_now(runtime: &mut StorageRuntime<'static>) {
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Global,
        ))
        .expect("checkpoint request");
    drain_maintenance_to_idle(runtime);
}

#[cfg(feature = "localfs")]
fn live_snapshot_id(runtime: &StorageRuntime<'static>) -> Option<u64> {
    runtime
        .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
        .expect("diagnostics")
        .checkpoint()
        .snapshot_id()
}

/// #3643 (the P1 of the external #3596 review): once the retained timeline
/// alone exceeds the checkpoint payload cap, a fully flushed database still
/// checkpoints — the timeline lives in segments the snapshot only references
/// — and its history survives a close and reopen exactly.
#[cfg(feature = "localfs")]
#[test]
fn api_timeline_history_above_the_payload_cap_still_checkpoints() {
    let root = temp_dir_for_api_test("timeline-over-cap");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    // 100 retained commits are 2,400 bytes of timeline entries alone, over a
    // 2,048-byte cap; the flushed rows leave nothing else in the delta.
    runtime.set_checkpoint_delta_cap_for_test(2048);
    commit_timeline_history(&mut runtime, 100);
    runtime
        .flush_default_branch_for_test()
        .expect("all rows flushed");
    checkpoint_now(&mut runtime);

    assert!(
        live_snapshot_id(&runtime).is_some(),
        "the checkpoint published under the cap"
    );
    assert!(
        !timeline_segment_files(&root).is_empty(),
        "the timeline went to a segment object"
    );

    runtime.close().expect("close");
    let reopened = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("reopen");
    for (micros, expected) in [(10, "v0"), (15, "v0"), (555, "v54"), (1000, "v99")] {
        assert_eq!(
            read_history_at(&reopened, micros).expect("history read"),
            expected.as_bytes(),
            "as of {micros}"
        );
    }
}

/// #3643: a segment no snapshot references is reclaimed — one a crashed
/// checkpoint left under a higher id by the open reconcile, one sealed below
/// the live snapshot by it too — while every referenced segment stays, and
/// the history reads back exactly.
#[cfg(feature = "localfs")]
#[test]
fn api_reopen_reclaims_timeline_segments_no_snapshot_references() {
    let root = temp_dir_for_api_test("timeline-orphans");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    commit_timeline_history(&mut runtime, 5);
    checkpoint_now(&mut runtime);
    runtime.close().expect("close");
    let referenced = timeline_segment_files(&root);
    assert!(!referenced.is_empty());

    // Plant two unreferenced copies of a real segment.
    let source = root
        .join("timeline")
        .join(referenced.iter().next().expect("one"));
    // The local backend stores an object `name` as `name.object@`.
    for planted in [
        "ffffffffffffff00/0000000000000000.object@",
        "0000000000000001/0000000000000007.object@",
    ] {
        let path = root.join("timeline").join(planted);
        std::fs::create_dir_all(path.parent().expect("dir")).expect("mkdir");
        std::fs::copy(&source, &path).expect("plant");
    }

    let mut reopened = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::DeterministicInline,
        true,
    )
    .expect("reopen");
    reopened.wait_background_idle_for_test();
    assert_eq!(
        timeline_segment_files(&root),
        referenced,
        "the open reconcile reclaimed exactly the unreferenced segments"
    );
    assert_eq!(read_history_at(&reopened, 35).expect("read"), b"v2");
    reopened.close().expect("close");
}

/// #3643: a lost timeline segment is never read as a gap. Strict recovery
/// refuses the open as corruption. Lossy recovery opens degraded and rebuilds
/// the timeline from the branch's rows, which carry every commit's stamp
/// (#3798, DUR-020), so a timestamp read into that history answers exactly.
#[cfg(feature = "localfs")]
#[test]
fn api_a_missing_timeline_segment_fails_strict_recovery_and_lossy_rebuilds_from_rows() {
    let root = temp_dir_for_api_test("timeline-missing");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    commit_timeline_history(&mut runtime, 5);
    runtime.close().expect("close");
    let segments = timeline_segment_files(&root);
    assert!(!segments.is_empty(), "the clean close checkpointed");
    for segment in &segments {
        std::fs::remove_file(root.join("timeline").join(segment)).expect("remove");
    }

    let error = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect_err("strict recovery refuses a missing segment");
    assert_eq!(
        error.class(),
        StorageApiErrorClass::FailedPrecondition,
        "{error:?}"
    );
    assert_eq!(
        error.code(),
        "failed_precondition.storage_api.recovery_degraded"
    );

    let lossy = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        false,
    )
    .expect("lossy recovery opens");
    assert_eq!(
        lossy
            .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
            .expect("diagnostics")
            .recovery()
            .health(),
        Some(RecoveryHealthSummary::Degraded)
    );
    for (micros, expected) in [(15, b"v0"), (25, b"v1"), (50, b"v4")] {
        assert_eq!(
            read_history_at(&lossy, micros).expect("history rebuilt from rows"),
            expected,
            "as of {micros}"
        );
    }
}

/// #3643: a corrupt segment is refused like a missing one — its reference's
/// CRC no longer matches, so strict recovery fails closed.
#[cfg(feature = "localfs")]
#[test]
fn api_a_corrupt_timeline_segment_fails_strict_recovery_closed() {
    let root = temp_dir_for_api_test("timeline-corrupt");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    commit_timeline_history(&mut runtime, 5);
    runtime.close().expect("close");
    let segment = root.join("timeline").join(
        timeline_segment_files(&root)
            .into_iter()
            .next()
            .expect("a segment"),
    );
    let mut bytes = std::fs::read(&segment).expect("read");
    bytes[40] ^= 0xff;
    std::fs::write(&segment, bytes).expect("corrupt");

    let error = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect_err("strict recovery refuses a corrupt segment");
    assert_eq!(
        error.class(),
        StorageApiErrorClass::FailedPrecondition,
        "{error:?}"
    );
    assert_eq!(
        error.code(),
        "failed_precondition.storage_api.recovery_degraded"
    );
}

/// #3643: a segment sealed by an older checkpoint and still referenced by the
/// live one survives the superseded prune that follows. A forked child's
/// tail stays unchanged while the parent commits, so the second checkpoint
/// re-uses the child's segment the first sealed; the prune deletes the first
/// snapshot and the parent's stale tail, but must keep the child's — else the
/// strict reopen below would find the live snapshot referencing nothing.
#[cfg(feature = "localfs")]
#[test]
fn api_a_reused_timeline_segment_survives_the_superseded_prune() {
    let root = temp_dir_for_api_test("timeline-reused-tail");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    commit_timeline_history(&mut runtime, 3);
    let child = branch_with(0x5c);
    fork_branch(&mut runtime, child);
    checkpoint_now(&mut runtime);
    let first = live_snapshot_id(&runtime).expect("first checkpoint");
    let first_sealed = timeline_segment_files(&root);
    assert_eq!(
        first_sealed.len(),
        1,
        "parent and child share their identical tail (fork dedup): {first_sealed:?}"
    );

    runtime
        .commit_for_test(
            &put_batch(b"history", b"v3"),
            strata_core::Timestamp::from_micros(40),
        )
        .expect("parent commit");
    checkpoint_now(&mut runtime);
    assert!(live_snapshot_id(&runtime).expect("second checkpoint") > first);
    let after = timeline_segment_files(&root);
    assert_eq!(
        after.len(),
        2,
        "the parent's new tail, and the shared one the child still references: {after:?}"
    );
    assert!(
        first_sealed.is_subset(&after),
        "the first-sealed tail the child re-uses survived the prune: {first_sealed:?} {after:?}"
    );

    runtime.close().expect("close");
    let reopened = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("reopen strict: every referenced segment is still on disk");
    assert_eq!(read_history_at(&reopened, 40).expect("read"), b"v3");
}

/// #3643: recovery seeds each branch's durable segment refs from that
/// branch's own kind-5 group. Two branches with different histories (the
/// child committed after the fork) are checkpointed, the database is reopened,
/// and only the parent commits: the second checkpoint must re-use the child's
/// recovered tail and seal only the parent's. A branch seeded from another
/// branch's group would find nothing that lines up and seal its tail again.
#[cfg(feature = "localfs")]
#[test]
fn api_recovery_seeds_each_branch_with_its_own_timeline_segments() {
    let root = temp_dir_for_api_test("timeline-per-branch-seed");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    commit_timeline_history(&mut runtime, 3);
    let child = branch_with(0x5d);
    fork_branch(&mut runtime, child);
    runtime
        .commit_for_test(
            &put_batch_for(child, b"history", b"child"),
            strata_core::Timestamp::from_micros(35),
        )
        .expect("child commit");
    checkpoint_now(&mut runtime);
    let first_sealed = timeline_segment_files(&root);
    assert_eq!(first_sealed.len(), 2, "a tail per branch: {first_sealed:?}");
    runtime.close().expect("close");

    let mut reopened = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("reopen strict");
    reopened
        .commit_for_test(
            &put_batch(b"history", b"v3"),
            strata_core::Timestamp::from_micros(40),
        )
        .expect("parent commit");
    checkpoint_now(&mut reopened);
    let after = timeline_segment_files(&root);
    assert_eq!(
        after.len(),
        2,
        "the parent's new tail and the child's recovered one: {after:?}"
    );
    assert_eq!(
        first_sealed.intersection(&after).count(),
        1,
        "the child's recovered tail is re-used, not sealed again: {first_sealed:?} {after:?}"
    );
    assert_eq!(read_history_at(&reopened, 40).expect("read"), b"v3");
}

/// #3643: a segment that is internally valid but is not the one the snapshot
/// references — another database's, with its own CRC — is refused by the
/// reference check, not silently loaded as this database's history.
#[cfg(feature = "localfs")]
#[test]
fn api_a_substituted_timeline_segment_fails_strict_recovery_closed() {
    let seal_history = |name: &str, first_ts: u64| {
        let root = temp_dir_for_api_test(name);
        let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
        let mut runtime = open_timeline_runtime(
            backend,
            StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            true,
        )
        .expect("open");
        for index in 0..5u64 {
            runtime
                .commit_for_test(
                    &put_batch(b"history", b"v"),
                    strata_core::Timestamp::from_micros(first_ts + index),
                )
                .expect("commit");
        }
        runtime.close().expect("close");
        (root, backend)
    };
    let (root, backend) = seal_history("timeline-substituted", 10);
    let (other_root, _) = seal_history("timeline-substitute-source", 500);
    let segment = timeline_segment_files(&root)
        .into_iter()
        .next()
        .expect("a segment");
    let substitute = timeline_segment_files(&other_root)
        .into_iter()
        .next()
        .expect("a substitute");
    std::fs::copy(
        other_root.join("timeline").join(substitute),
        root.join("timeline").join(segment),
    )
    .expect("substitute");

    let error = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect_err("strict recovery refuses a substituted segment");
    assert_eq!(
        error.class(),
        StorageApiErrorClass::FailedPrecondition,
        "{error:?}"
    );
    assert_eq!(
        error.code(),
        "failed_precondition.storage_api.recovery_degraded"
    );
}

/// #3643 (re-review P2): a first checkpoint that died after publishing its
/// timeline segment, before any snapshot existed, leaves segments no snapshot
/// references. A reopen with no attested snapshot still reconciles them away —
/// read-only, with nothing to checkpoint.
#[cfg(feature = "localfs")]
#[test]
fn api_a_reopen_without_a_snapshot_reclaims_a_first_checkpoints_orphan_segments() {
    let root = temp_dir_for_api_test("timeline-first-checkpoint-orphan");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    commit_timeline_history(&mut runtime, 5);
    assert_eq!(live_snapshot_id(&runtime), None);
    // The durable state at that crash boundary: the segment the first
    // checkpoint would seal, and no snapshot.
    let bytes = crate::format::encode_timeline_segment(&[crate::format::SnapshotTimelineEntry {
        commit_version: strata_core::CommitVersion::new(1),
        commit_timestamp: strata_core::Timestamp::from_micros(10),
        committed_at: None,
    }])
    .expect("encode");
    let path = root.join("timeline/0000000000000001/0000000000000000.object@");
    std::fs::create_dir_all(path.parent().expect("dir")).expect("mkdir");
    std::fs::write(&path, bytes).expect("plant");
    runtime
        .close_with_options(
            StorageCloseOptions::graceful().with_reclaim_budget(ReclaimBudget::Disabled),
        )
        .expect("close without a checkpoint");
    assert!(!timeline_segment_files(&root).is_empty());

    for _ in 0..2 {
        let mut reopened = open_timeline_runtime(
            backend,
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
            true,
        )
        .expect("reopen");
        drain_maintenance_to_idle(&mut reopened);
        assert_eq!(
            live_snapshot_id(&reopened),
            None,
            "read-only: nothing checkpointed"
        );
        assert!(
            timeline_segment_files(&root).is_empty(),
            "the open reconcile reclaimed the orphan segment"
        );
        assert_eq!(
            reopened
                .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
                .expect("diagnostics")
                .recovery()
                .health(),
            Some(RecoveryHealthSummary::Healthy),
            "no telemetry debt from reconciling a snapshot-less database"
        );
        reopened
            .close_with_options(
                StorageCloseOptions::graceful().with_reclaim_budget(ReclaimBudget::Disabled),
            )
            .expect("close");
    }
}

/// #3643 fork dedup across checkpoints: a child forked AFTER its parent's tail
/// was sealed holds the same history, so the next checkpoint re-references the
/// parent's segment through the live snapshot's references — nothing new is
/// written for the child.
#[cfg(feature = "localfs")]
#[test]
fn api_a_child_forked_after_a_checkpoint_shares_its_parents_sealed_tail() {
    let root = temp_dir_for_api_test("timeline-late-fork-dedup");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("open");
    commit_timeline_history(&mut runtime, 3);
    checkpoint_now(&mut runtime);
    let sealed = timeline_segment_files(&root);
    assert_eq!(sealed.len(), 1, "{sealed:?}");

    fork_branch(&mut runtime, branch_with(0x6d));
    checkpoint_now(&mut runtime);
    assert_eq!(
        timeline_segment_files(&root),
        sealed,
        "the child re-references the parent's sealed tail"
    );

    runtime.close().expect("close");
    let reopened = open_timeline_runtime(
        backend,
        StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
        true,
    )
    .expect("reopen strict");
    assert_eq!(read_history_at(&reopened, 30).expect("read"), b"v2");
}

// ----------------------------------------------------------------------------
// #3687: a cache preheat that loses the Preheat-lane race must not be left
// queued. The runtime arms a flag, never a standing task; an orphaned
// CachePreheat made `pending_tasks()` nonzero with nothing to start it, which
// suppressed the write-admission wait's forced flush / L0 compaction.
// ----------------------------------------------------------------------------

/// A `CachePreheat` task standing in for a background worker mid-chunk.
#[cfg(feature = "localfs")]
fn in_flight_preheat() -> crate::lifecycle::MaintenanceTask {
    crate::lifecycle::MaintenanceTask::new_for_test(
        1_000_000,
        crate::lifecycle::MaintenanceTaskRequest::cache_preheat(),
    )
    .expect("in-flight preheat task")
}

/// Open a deterministic durable runtime, hold the Preheat lane, then publish a
/// table (arming the preheat) and drain: the drain's preheat step runs while
/// the lane is held — the exact race #3687 orphaned a task on.
#[cfg(feature = "localfs")]
fn drain_with_preheat_lane_held(
    name: &str,
) -> (StorageRuntime<'static>, crate::lifecycle::MaintenanceTask) {
    let mut runtime = open_durable_runtime_with_options(
        name,
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            )
            .with_cache_preheat_policy(StorageCachePreheatPolicy::WhenIdle),
    );
    runtime
        .commit(&put_batch(b"preheat-lane-race", b"value"))
        .expect("commit");
    let held = in_flight_preheat();
    runtime.set_active_lifecycle_maintenance_for_test(held);
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    runtime
        .maintenance(&flush)
        .expect("flush publishes a table");
    runtime
        .drain_maintenance()
        .expect("drain with the preheat lane held");
    (runtime, held)
}

#[cfg(feature = "localfs")]
fn pending_preheats(runtime: &StorageRuntime<'static>) -> usize {
    runtime
        .pending_lifecycle_maintenance_kinds_for_test()
        .iter()
        .filter(|kind| **kind == crate::lifecycle::MaintenanceTaskKind::CachePreheat)
        .count()
}

#[cfg(feature = "localfs")]
#[test]
fn preheat_refused_by_a_busy_lane_is_not_left_queued() {
    let (mut runtime, held) = drain_with_preheat_lane_held("preheat-lane-busy-no-orphan");

    assert_eq!(
        pending_preheats(&runtime),
        0,
        "a preheat the busy lane cannot start must not stand in the queue"
    );
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("status")
            .pending_tasks(),
        0,
        "nothing startable was queued, so nothing may read as pending"
    );

    // The trigger is a flag and survives the refusal: once the lane frees,
    // the next drain runs the owed pass and leaves the queue empty.
    runtime.clear_active_lifecycle_maintenance_for_test(held);
    let drained = runtime
        .drain_maintenance()
        .expect("drain after the lane frees");
    assert!(
        drained.drained_tasks() >= 1,
        "the armed preheat must still run once its lane frees"
    );
    assert_eq!(pending_preheats(&runtime), 0);
    assert_eq!(drained.queue().pending_tasks(), 0);
}

/// Call-site consequence: the write-admission wait forces its flush (frozen
/// backlog) or L0->L1 compaction (level-zero backlog) only over an empty
/// queue. After the preheat lane race it must still enqueue that work.
#[cfg(feature = "localfs")]
#[test]
fn pressure_wait_still_forces_maintenance_after_a_preheat_lane_race() {
    use crate::lifecycle::{LifecycleStoragePressureReason, MaintenanceTaskKind};

    for (name, reason, forced) in [
        (
            "preheat-lane-race-frozen-backlog",
            LifecycleStoragePressureReason::FrozenBacklog,
            MaintenanceTaskKind::Flush,
        ),
        (
            "preheat-lane-race-l0-backlog",
            LifecycleStoragePressureReason::LevelZeroTableBacklog,
            MaintenanceTaskKind::Compaction,
        ),
    ] {
        let (runtime, _held) = drain_with_preheat_lane_held(name);
        let pending = runtime.pressure_maintenance_for_background_wait_for_test(branch(), reason);
        let kinds = runtime.pending_lifecycle_maintenance_kinds_for_test();
        assert!(
            kinds.contains(&forced),
            "{reason:?} pressure must enqueue its {forced:?}; pending kinds {kinds:?}"
        );
        assert!(
            !kinds.contains(&MaintenanceTaskKind::CachePreheat),
            "no orphaned preheat may stand in for real progress: {kinds:?}"
        );
        assert_eq!(pending, kinds.len());
    }
}

// ---- #3692: emptied directories ------------------------------------------

/// #3692: every empty directory under `root` (never `root` itself), relative
/// to it, split into the permanent family roots (one component) and the
/// directories below them.
#[cfg(feature = "localfs")]
fn empty_dirs(root: &std::path::Path) -> (Vec<String>, Vec<String>) {
    fn walk(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<String>) {
        let entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read dir")
            .map(|entry| entry.expect("dir entry"))
            .collect();
        if entries.is_empty() && dir != root {
            out.push(
                dir.strip_prefix(root)
                    .expect("under root")
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        for entry in entries {
            if entry.file_type().expect("file type").is_dir() {
                walk(root, &entry.path(), out);
            }
        }
    }
    let mut all = Vec::new();
    walk(root, root, &mut all);
    all.sort();
    all.into_iter().partition(|dir| !dir.contains('/'))
}

/// #3692: the directories directly under `timeline/`, by name.
#[cfg(feature = "localfs")]
fn timeline_dirs(root: &std::path::Path) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(root.join("timeline")).map_or_else(
        |_| std::collections::BTreeSet::new(),
        |entries| {
            entries
                .flatten()
                .filter(|entry| entry.path().is_dir())
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .collect()
        },
    )
}

/// #3692: `sessions` open → commit → clean-close cycles on one database, each
/// its own session exactly as a CLI loop of `strata <db> kv put` is.
#[cfg(feature = "localfs")]
fn run_put_close_sessions(backend: &'static StorageBackend, sessions: u64) {
    for index in 0..sessions {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            backend,
        )
        .expect("open durable runtime")
        .into_runtime();
        runtime
            .commit(&put_batch(b"k", format!("v{index}").as_bytes()))
            .expect("commit");
        runtime.close().expect("clean close");
    }
}

/// #3692 (a): every clean close checkpoints, seals timeline segments into a
/// new `timeline/<sealing id>/` directory and prunes the superseded ones. A
/// loop of sessions leaves no empty directory below any family root — before
/// the fix, one per checkpoint (4 KiB each on ext4) accumulated forever.
#[cfg(feature = "localfs")]
#[test]
fn api_clean_close_loop_leaves_no_empty_directories() {
    const SESSIONS: u64 = 12;
    let root = temp_dir_for_api_test("empty-dirs-close-loop");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    run_put_close_sessions(backend, SESSIONS);

    let segments = timeline_segment_files(&root);
    assert!(
        !segments.is_empty(),
        "the loop sealed timeline segments (the test is not vacuous)"
    );
    let (_family_roots, below) = empty_dirs(&root);
    assert_eq!(below, Vec::<String>::new(), "no emptied directory survives");
    let holding: std::collections::BTreeSet<String> = segments
        .iter()
        .filter_map(|segment| segment.split('/').next().map(str::to_owned))
        .collect();
    assert_eq!(
        timeline_dirs(&root),
        holding,
        "every timeline directory holds a live segment ({SESSIONS} checkpoints)"
    );

    let reopened = reopen_and_drain(backend);
    assert_eq!(
        read_value(&reopened, b"k"),
        Some(format!("v{}", SESSIONS - 1).into_bytes())
    );
}

/// #3692 (b): a 1.2.6 database carries one empty `timeline/<id>/` per past
/// checkpoint. The reopen's reconcile prune (queued by bootstrap, run by the
/// open reclaim wake — never inline in `open`) sweeps them; the live segments
/// stay and the data reads back. A reopen with no leftovers changes nothing.
#[cfg(feature = "localfs")]
#[test]
fn api_reopen_reconcile_sweeps_leftover_empty_timeline_dirs() {
    let root = temp_dir_for_api_test("empty-dirs-reopen-sweep");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    run_put_close_sessions(backend, 3);
    let live_segments = timeline_segment_files(&root);
    let live_dirs = timeline_dirs(&root);
    assert!(!live_segments.is_empty(), "the sessions sealed segments");

    // Plant what 1.2.6 left behind: empty sealing directories, the shape
    // `timeline_segment` names.
    let planted: Vec<String> = (0x100_u64..0x110)
        .map(|id| format!("{id:016x}"))
        .filter(|name| !live_dirs.contains(name))
        .collect();
    for name in &planted {
        std::fs::create_dir(root.join("timeline").join(name)).expect("plant leftover");
    }
    assert_eq!(empty_dirs(&root).1.len(), planted.len(), "planted");

    // `open` itself removes nothing (DUR-018/DUR-019): the sweep rides the
    // reconcile prune the open reclaim wake runs.
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
        backend,
    )
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        empty_dirs(&root).1.len(),
        planted.len(),
        "open is not a reclaim pass"
    );
    drain_maintenance_to_idle(&mut runtime);
    assert_eq!(
        empty_dirs(&root).1,
        Vec::<String>::new(),
        "the reconcile swept every leftover"
    );
    assert_eq!(timeline_segment_files(&root), live_segments);
    assert_eq!(timeline_dirs(&root), live_dirs);
    assert_eq!(read_value(&runtime, b"k"), Some(b"v2".to_vec()));
    runtime.close().expect("close");

    // No leftovers: a reopen + drain leaves the timeline tree as it found it.
    let segments_before = timeline_segment_files(&root);
    let dirs_before = timeline_dirs(&root);
    let reopened = reopen_and_drain(backend);
    assert_eq!(timeline_segment_files(&root), segments_before);
    assert_eq!(timeline_dirs(&root), dirs_before);
    assert_eq!(empty_dirs(&root).1, Vec::<String>::new());
    drop(reopened);
}

/// #3800: versions a pruning compaction removed stay removed after a crash
/// (recovery contract R4). `v1` is still in the last checkpoint's delta and
/// `v2`..`v3` are still in the WAL above it; the compaction dropped all three
/// from the tables. Recovery used to reinstall the delta row and replay the
/// two commits, so the key's history listed them again until the next prune.
/// Both delta paths: the seeded branch's checkpoint-and-manifest combine, and
/// a created branch's (non-seeded) combine.
#[cfg(feature = "localfs")]
#[test]
fn test_a_crash_after_pruning_does_not_bring_pruned_versions_back() {
    let options = pruning_options()
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue);
    for seeded in [true, false] {
        let (backend, mut runtime) = open_durable_runtime_with_backend(
            if seeded {
                "prune-crash-stays-pruned-seeded"
            } else {
                "prune-crash-stays-pruned-created"
            },
            options,
        );
        let target = if seeded {
            branch()
        } else {
            let created = BranchId::from_bytes([0x3E; 16]);
            runtime
                .branch(&BranchRequest::new(
                    created,
                    BranchAction::Create,
                    Some(BranchGeneration::new(1)),
                ))
                .expect("create a second branch");
            created
        };
        let history = |runtime: &StorageRuntime<'_>| -> Vec<Vec<u8>> {
            runtime
                .read_history(&HistoryReadRequest::new(
                    target,
                    engine_space(),
                    api_key(b"k"),
                ))
                .expect("history")
                .rows()
                .iter()
                .filter_map(|row| row.value().map(|value| value.as_bytes().to_vec()))
                .collect()
        };
        runtime
            .commit(&put_batch_for(target, b"k", b"v1"))
            .expect("v1");
        runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("checkpoint with v1 in its delta");
        for value in [b"v2", b"v3", b"v4", b"v5", b"v6"] {
            runtime
                .commit(&put_batch_for(target, b"k", value))
                .expect("commit");
        }
        runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(target),
            ))
            .expect("flush");
        runtime
            .force_branch_compaction_for_test(target)
            .expect("pruning compaction");
        let pruned = history(&runtime);
        assert!(
            !pruned.contains(&b"v1".to_vec()),
            "seeded={seeded}: the compaction pruned v1: {pruned:?}"
        );
        let floor = runtime
            .retained_history_floor_for_test(target)
            .expect("floor");
        drop(runtime);

        let runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(options, backend))
            .expect("reopen after a crash")
            .into_runtime();

        assert_eq!(
            history(&runtime),
            pruned,
            "seeded={seeded}: no pruned version comes back"
        );
        assert_eq!(
            runtime
                .retained_history_floor_for_test(target)
                .expect("floor after reopen"),
            floor,
            "seeded={seeded}"
        );
    }
}

/// #3797: with version retention, a crash after a pruning compaction left a
/// commit the WAL still holds pruned in part, and the next open failed
/// (`replay rows are only partially installed`). Replay takes it as already
/// applied: the database reopens, keeps its floor, and serves the survivors.
#[cfg(feature = "localfs")]
#[test]
fn test_a_crash_after_pruning_part_of_a_commit_reopens() {
    let (backend, mut runtime) =
        open_durable_runtime_with_backend("prune-partial-commit-crash", pruning_options());
    let both = CommitBatch::new(
        branch(),
        [(b"k1", b"a0"), (b"k2", b"b0")]
            .into_iter()
            .map(|(key, value)| CommitMutation::Put {
                storage_space: engine_space(),
                key: api_key(key),
                value: StorageValue::new(value.to_vec()),
                ttl: None,
            })
            .collect(),
        CommitOptions::default(),
    )
    .expect("valid put batch");
    let first = runtime
        .commit(&both)
        .expect("two-key commit")
        .commit_version();
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    for (index, value) in [b"a1", b"a2", b"a3", b"a4"].into_iter().enumerate() {
        runtime
            .commit(&put_batch(b"k1", value))
            .expect("rewrite k1");
        if index % 2 == 1 {
            runtime.maintenance(&flush).expect("flush");
        }
    }
    runtime
        .force_branch_compaction_for_test(branch())
        .expect("pruning compaction");
    let floor = runtime
        .retained_history_floor_for_test(branch())
        .expect("floor")
        .expect("the compaction pruned");
    assert!(floor > first, "the two-key commit is below the floor");
    drop(runtime);

    let runtime =
        reopen_after_drop(|| StorageRuntime::open_with_backend(pruning_options(), backend))
            .expect("the database reopens after a crash")
            .into_runtime();
    for (key, expected) in [(b"k1", b"a4"), (b"k2", b"b0")] {
        assert_eq!(
            runtime
                .read_point(&PointReadRequest::new(
                    branch(),
                    engine_space(),
                    api_key(key),
                    ReadBound::Latest,
                ))
                .expect("latest read")
                .row()
                .and_then(|row| row.value().map(|value| value.as_bytes().to_vec())),
            Some(expected.to_vec())
        );
    }
    let read = |key: &[u8], version| {
        runtime.read_point(&PointReadRequest::new(
            branch(),
            engine_space(),
            api_key(key),
            ReadBound::AtVersion(version),
        ))
    };
    assert_eq!(
        runtime
            .retained_history_floor_for_test(branch())
            .expect("floor after reopen"),
        Some(floor),
        "the floor survives the crash"
    );
    for key in [b"k1", b"k2"] {
        let error = read(key, first).expect_err("the pruned commit stays below the floor");
        assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
    }
    assert_eq!(
        read(b"k2", floor)
            .expect("at the floor")
            .row()
            .and_then(|row| row.value().map(|value| value.as_bytes().to_vec())),
        Some(b"b0".to_vec()),
        "k2's only version survives at the floor"
    );
}

#[cfg(feature = "localfs")]
fn history_of_k(runtime: &StorageRuntime<'_>) -> Vec<Vec<u8>> {
    runtime
        .read_history(&HistoryReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
        ))
        .expect("history")
        .rows()
        .iter()
        .filter_map(|row| row.value().map(|value| value.as_bytes().to_vec()))
        .collect()
}

/// Builds the #3804 store and drops it without closing (a crash). One key `k`
/// is rewritten at every version. The flush watermark reaches v4, a pruning
/// compaction moves the floor to v4, a second flush takes the watermark to v6,
/// and a second compaction moves the floor to v6, dropping versions the
/// watermark covers. `checkpoint` takes a checkpoint at v2 first, so a trusted
/// checkpoint watermark sits below the floor. Returns the backend and `k`'s
/// history before the crash.
#[cfg(feature = "localfs")]
fn prune_flushed_history_then_crash(
    name: &str,
    options: StorageOpenOptions,
    anchor: bool,
    checkpoint: bool,
) -> (&'static StorageBackend, Vec<Vec<u8>>) {
    let (backend, mut runtime) = open_durable_runtime_with_backend(name, options);
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let mut written = 0u8;
    let mut write_k = |runtime: &mut StorageRuntime<'static>, count: u8| {
        for _ in 0..count {
            written += 1;
            runtime
                .commit(&put_batch(b"k", &[written]))
                .expect("commit k");
        }
    };
    let flush_watermark = |runtime: &StorageRuntime<'_>| {
        runtime
            .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
            .expect("diagnostics")
            .checkpoint()
            .flush_watermark()
    };
    if anchor {
        runtime
            .commit(&put_batch(b"anchor", b"a"))
            .expect("commit the anchor");
    }
    write_k(&mut runtime, if anchor { 1 } else { 2 });
    if checkpoint {
        runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("checkpoint at v2");
    }
    write_k(&mut runtime, 2);
    runtime.enqueue_maintenance(&flush).expect("enqueue flush");
    runtime.drain_maintenance().expect("drain");
    assert_eq!(flush_watermark(&runtime), Some(CommitVersion::new(4)));
    write_k(&mut runtime, 2);
    runtime
        .force_branch_compaction_for_test(branch())
        .expect("first pruning compaction");
    runtime.enqueue_maintenance(&flush).expect("enqueue flush");
    runtime.drain_maintenance().expect("drain");
    write_k(&mut runtime, 2);
    runtime
        .force_branch_compaction_for_test(branch())
        .expect("second pruning compaction");
    assert_eq!(
        runtime
            .retained_history_floor_for_test(branch())
            .expect("floor"),
        Some(CommitVersion::new(6)),
        "anchor={anchor} checkpoint={checkpoint}"
    );
    assert_eq!(
        flush_watermark(&runtime),
        Some(CommitVersion::new(6)),
        "anchor={anchor} checkpoint={checkpoint}: the flush watermark covers versions the second compaction pruned"
    );
    let pruned = history_of_k(&runtime);
    // The survivor below the floor (v5), then v6..v8.
    let kept: Vec<Vec<u8>> = (written - 3..=written)
        .rev()
        .map(|value| vec![value])
        .collect();
    assert_eq!(pruned, kept, "anchor={anchor} checkpoint={checkpoint}");
    drop(runtime);
    (backend, pruned)
}

/// #3804: a pruning compaction can drop every row of a commit that the flush
/// watermark already covers. Opening after a crash checked that every version
/// up to the flush watermark has a durable row, so it counted those versions as
/// a gap. When they began the interval, the tables' commit ranges stopped
/// covering it and the open failed (`manifest flush watermark requires
/// recovered flushed table state`). When they sat inside one table's range, the
/// debug per-version check panicked. A version below the retained-history floor
/// needs no row. `anchor` writes a second key once at v1, which keeps the
/// compaction output's range starting at v1 and puts the gap inside it.
/// `checkpoint` puts a trusted checkpoint watermark below the floor.
#[cfg(feature = "localfs")]
#[test]
fn test_a_crash_after_pruning_flushed_history_reopens() {
    let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
        .with_version_retention_window(Some(2))
        .with_maintenance_scheduling_policy(
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
        );
    for (name, anchor, checkpoint) in [
        ("prune-flushed-crash-below-every-range", false, false),
        ("prune-flushed-crash-inside-a-range", true, false),
        ("prune-flushed-crash-above-a-checkpoint", false, true),
    ] {
        let (backend, pruned) = prune_flushed_history_then_crash(name, options, anchor, checkpoint);
        let runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(options, backend))
            .unwrap_or_else(|error| panic!("{name}: reopen after a crash: {error:?}"))
            .into_runtime();
        assert_eq!(history_of_k(&runtime), pruned, "{name}");
        assert_eq!(
            runtime
                .retained_history_floor_for_test(branch())
                .expect("floor after reopen"),
            Some(CommitVersion::new(6)),
            "{name}"
        );
        let below_floor = runtime
            .read_point(&PointReadRequest::new(
                branch(),
                engine_space(),
                api_key(b"k"),
                ReadBound::AtVersion(CommitVersion::new(2)),
            ))
            .expect_err("a read below the floor is refused");
        assert_eq!(
            below_floor.class(),
            StorageApiErrorClass::HistoryUnavailable,
            "{name}"
        );
        if anchor {
            assert_eq!(
                runtime
                    .read_point(&PointReadRequest::new(
                        branch(),
                        engine_space(),
                        api_key(b"anchor"),
                        ReadBound::Latest,
                    ))
                    .expect("latest anchor")
                    .row()
                    .and_then(|row| row.value().map(|value| value.as_bytes().to_vec())),
                Some(b"a".to_vec())
            );
        }
    }
}

/// Runs the #3829 store and returns the flush watermark after each of three
/// flushes, then crashes and reopens it, checking that the open keeps `k`'s
/// history and the last watermark. `prune` runs a pruning compaction before the
/// three flushes. It drops v5 and v6, which are flushed but above the watermark.
#[cfg(feature = "localfs")]
fn flush_watermarks_after_a_prune(
    name: &str,
    options: StorageOpenOptions,
    prune: bool,
) -> Vec<Option<CommitVersion>> {
    let flush = MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
    let flush_watermark = |runtime: &StorageRuntime<'_>| {
        runtime
            .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
            .expect("diagnostics")
            .checkpoint()
            .flush_watermark()
    };
    let (backend, mut runtime) = open_durable_runtime_with_backend(name, options);
    let mut written = 0u8;
    let mut write_k = |runtime: &mut StorageRuntime<'static>, count: u8| {
        for _ in 0..count {
            written += 1;
            runtime
                .commit(&put_batch(b"k", &[written]))
                .expect("commit k");
        }
    };
    write_k(&mut runtime, 4);
    runtime.enqueue_maintenance(&flush).expect("enqueue flush");
    runtime.drain_maintenance().expect("drain");
    assert_eq!(
        flush_watermark(&runtime),
        Some(CommitVersion::new(4)),
        "{name}"
    );
    write_k(&mut runtime, 6);
    // A foreground flush does not run the watermark task.
    runtime.maintenance(&flush).expect("foreground flush");
    assert_eq!(
        flush_watermark(&runtime),
        Some(CommitVersion::new(4)),
        "{name}"
    );
    if prune {
        runtime
            .force_branch_compaction_for_test(branch())
            .expect("pruning compaction");
        assert_eq!(
            runtime
                .retained_history_floor_for_test(branch())
                .expect("floor"),
            Some(CommitVersion::new(8)),
            "{name}"
        );
    }
    let mut watermarks = Vec::new();
    for _ in 0..3 {
        write_k(&mut runtime, 1);
        runtime.enqueue_maintenance(&flush).expect("enqueue flush");
        runtime.drain_maintenance().expect("drain");
        watermarks.push(flush_watermark(&runtime));
    }
    if !prune {
        assert_eq!(
            runtime
                .retained_history_floor_for_test(branch())
                .expect("floor"),
            None,
            "{name}: the control never prunes"
        );
    }
    let history = history_of_k(&runtime);
    drop(runtime);
    let runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(options, backend))
        .unwrap_or_else(|error| panic!("{name}: reopen after a crash: {error:?}"))
        .into_runtime();
    assert_eq!(history_of_k(&runtime), history, "{name}");
    assert_eq!(
        flush_watermark(&runtime),
        watermarks.last().copied().flatten(),
        "{name}: the reopen keeps the published watermark"
    );
    watermarks
}

/// #3829: a pruning compaction can drop every row of a commit that was flushed
/// but is not yet under the flush watermark. The watermark publish proved that
/// every version above the WAL retention watermark has a durable row, so it
/// counted those versions as a gap and every later candidate failed, leaving
/// WAL reclaim to the next checkpoint. A version below the retained-history
/// floor needs no row. The inline policy proves coverage off the lock; the
/// enqueue policy proves it under the lock in the drain. The control runs
/// without retention, so nothing prunes.
#[cfg(feature = "localfs")]
#[test]
fn test_pruning_does_not_stall_the_flush_watermark() {
    let expected: Vec<_> = (11..=13).map(|v| Some(CommitVersion::new(v))).collect();
    for (policy, label) in [
        (
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
            "inline",
        ),
        (
            StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            "enqueue",
        ),
    ] {
        for prune in [true, false] {
            // The control keeps every version, so nothing prunes.
            let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_version_retention_window(prune.then_some(2))
                .with_maintenance_scheduling_policy(policy);
            let name = format!("flush-watermark-{label}-prune-{prune}");
            assert_eq!(
                flush_watermarks_after_a_prune(&name, options, prune),
                expected,
                "{name}: the flush watermark advances"
            );
        }
    }
}

/// #3829: the flush-watermark publish proof must exempt only versions the open
/// check exempts too, or a crash leaves a watermark the open rejects. Versions
/// are database-global, so a commit on a fork that was later deleted leaves a
/// version with no row on the default branch. The test setter puts the
/// in-memory floor above that version while the table manifest records no
/// floor. In production a compaction leaves the live floor ahead when it
/// raises the floor in memory and its manifest publish fails or defers. The
/// proof takes the lower of the two floors, so the gap defers the watermark
/// and the reopen succeeds. Each policy reaches one proof builder: inline the
/// off-lock one, enqueue the under-lock one.
#[cfg(feature = "localfs")]
#[test]
fn test_flush_watermark_exempts_only_what_the_durable_floor_exempts() {
    for (policy, label) in [
        (
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
            "inline",
        ),
        (
            StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            "enqueue",
        ),
    ] {
        let name = format!("flush-watermark-floor-ahead-of-manifest-{label}");
        let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
            .with_maintenance_scheduling_policy(policy);
        let (backend, mut runtime) = open_durable_runtime_with_backend(&name, options);
        let flush =
            MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
        let flush_watermark = |runtime: &StorageRuntime<'_>| {
            runtime
                .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
                .expect("diagnostics")
                .checkpoint()
                .flush_watermark()
        };
        runtime.commit(&put_batch(b"k", b"1")).expect("commit v1");
        runtime.enqueue_maintenance(&flush).expect("enqueue flush");
        runtime.drain_maintenance().expect("drain");
        assert_eq!(
            flush_watermark(&runtime),
            Some(CommitVersion::new(1)),
            "{name}"
        );
        let child = branch_with(0x38);
        fork_branch(&mut runtime, child);
        runtime
            .commit(&put_batch_for(child, b"fork", b"2"))
            .expect("commit v2 on the fork");
        runtime
            .branch(&BranchRequest::new(
                child,
                BranchAction::Delete,
                Some(BranchGeneration::new(1)),
            ))
            .expect("delete the fork");
        runtime.commit(&put_batch(b"k", b"3")).expect("commit v3");
        runtime.commit(&put_batch(b"k", b"4")).expect("commit v4");
        runtime
            .set_retained_history_floor_for_test(branch(), CommitVersion::new(4))
            .expect("in-memory floor above v2");
        runtime.enqueue_maintenance(&flush).expect("enqueue flush");
        runtime.drain_maintenance().expect("drain");
        assert_eq!(
            flush_watermark(&runtime),
            Some(CommitVersion::new(1)),
            "{name}: the fork's version is a gap the durable floor does not exempt"
        );
        drop(runtime);
        let runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(options, backend))
            .unwrap_or_else(|error| panic!("{name}: reopen after a crash: {error:?}"))
            .into_runtime();
        assert_eq!(
            history_of_k(&runtime),
            vec![b"4".to_vec(), b"3".to_vec(), b"1".to_vec()],
            "{name}"
        );
    }
}

/// #3829: when the live floor and the table manifest's floor agree, a version
/// below them needs no row even when no prune removed it. A deleted branch's
/// commit at v5 sits below the floor of 9 next to the pruned v6 and v7, so the
/// watermark advances past all three, and the reopen accepts it.
#[cfg(feature = "localfs")]
#[test]
fn test_flush_watermark_advances_past_a_deleted_branchs_version_below_the_floor() {
    for (policy, label) in [
        (
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
            "inline",
        ),
        (
            StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            "enqueue",
        ),
    ] {
        let name = format!("flush-watermark-deleted-branch-below-floor-{label}");
        let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
            .with_version_retention_window(Some(2))
            .with_maintenance_scheduling_policy(policy);
        let (backend, mut runtime) = open_durable_runtime_with_backend(&name, options);
        let flush =
            MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
        let flush_watermark = |runtime: &StorageRuntime<'_>| {
            runtime
                .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
                .expect("diagnostics")
                .checkpoint()
                .flush_watermark()
        };
        let write_k = |runtime: &mut StorageRuntime<'static>,
                       values: std::ops::RangeInclusive<u8>| {
            for value in values {
                runtime
                    .commit(&put_batch(b"k", &[value]))
                    .expect("commit k");
            }
        };
        write_k(&mut runtime, 1..=4);
        runtime.enqueue_maintenance(&flush).expect("enqueue flush");
        runtime.drain_maintenance().expect("drain");
        assert_eq!(
            flush_watermark(&runtime),
            Some(CommitVersion::new(4)),
            "{name}"
        );
        let other = branch_with(0x39);
        runtime
            .branch(&BranchRequest::new(
                other,
                BranchAction::Create,
                Some(BranchGeneration::new(1)),
            ))
            .expect("create a second branch");
        runtime
            .commit(&put_batch_for(other, b"other", b"5"))
            .expect("commit v5 on the second branch");
        runtime
            .branch(&BranchRequest::new(
                other,
                BranchAction::Delete,
                Some(BranchGeneration::new(1)),
            ))
            .expect("delete the second branch");
        write_k(&mut runtime, 6..=11);
        runtime.maintenance(&flush).expect("foreground flush");
        runtime
            .force_branch_compaction_for_test(branch())
            .expect("pruning compaction");
        assert_eq!(
            runtime
                .retained_history_floor_for_test(branch())
                .expect("floor"),
            Some(CommitVersion::new(9)),
            "{name}"
        );
        write_k(&mut runtime, 12..=12);
        runtime.enqueue_maintenance(&flush).expect("enqueue flush");
        runtime.drain_maintenance().expect("drain");
        assert_eq!(
            flush_watermark(&runtime),
            Some(CommitVersion::new(12)),
            "{name}: v5, v6 and v7 sit below the floor both sides record"
        );
        let history = history_of_k(&runtime);
        drop(runtime);
        let runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(options, backend))
            .unwrap_or_else(|error| panic!("{name}: reopen after a crash: {error:?}"))
            .into_runtime();
        assert_eq!(history_of_k(&runtime), history, "{name}");
        assert_eq!(
            flush_watermark(&runtime),
            Some(CommitVersion::new(12)),
            "{name}"
        );
    }
}

#[cfg(feature = "localfs")]
fn lossy_prune_options(policy: StorageDurabilityPolicy) -> StorageOpenOptions {
    StorageOpenOptions::durable_local(policy)
        .with_version_retention_window(Some(2))
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::DeterministicInline)
}

/// #3806: commits `k` v1..v4 and flushes them, commits v5..v9 into the memtable, runs
/// a pruning compaction (window 2, so the floor is the unflushed v7), then crashes
/// with an ordered-atomic power loss. Returns the backend and the floor's timestamp.
#[cfg(feature = "localfs")]
fn prune_to_an_unflushed_floor_then_crash(
    name: &str,
    policy: StorageDurabilityPolicy,
) -> (StorageBackend, strata_core::Timestamp) {
    use crate::testkit::FsModel;

    let backend = StorageBackend::reordering_local_fs(temp_dir_for_api_test(name));
    let mut runtime = StorageRuntime::open_with_backend(lossy_prune_options(policy), &backend)
        .expect("open")
        .into_runtime();
    for value in 1..=4u8 {
        runtime.commit(&put_batch(b"k", &[value])).expect("commit");
    }
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("flush v1..v4 to tables");
    let unflushed: Vec<_> = (5..=9u8)
        .map(|value| runtime.commit(&put_batch(b"k", &[value])).expect("commit"))
        .collect();
    runtime
        .force_branch_compaction_for_test(branch())
        .expect("pruning compaction");
    assert_eq!(
        runtime
            .retained_history_floor_for_test(branch())
            .expect("floor"),
        Some(CommitVersion::new(7)),
        "precondition: the floor is v9 minus the window, an unflushed commit"
    );
    drop(runtime);
    backend
        .reordering_crash(FsModel::OrderedAtomic, 7)
        .expect("materialize crash");
    (backend, unflushed[2].commit_timestamp())
}

/// #3806: a pruning compaction under `Standard` takes its floor from the in-memory
/// clock, so the floor's own commit can still sit in the unsynced WAL tail when the
/// manifest that records the floor publishes. A power loss then sheds that tail and
/// leaves the durable floor above every surviving row. The next commit must land at
/// the floor and at or above its timestamp, or it lands below its own branch's floor and
/// every read at it is refused as pruned history. At the floor, not above it: the
/// flush-watermark proof needs a row there, so the watermark keeps advancing.
#[cfg(feature = "localfs")]
#[test]
fn test_a_lossy_crash_after_a_prune_resumes_the_clocks_at_the_floor() {
    let options = || lossy_prune_options(StorageDurabilityPolicy::Standard);
    let (backend, floor_timestamp) = prune_to_an_unflushed_floor_then_crash(
        "lossy-crash-above-floor",
        StorageDurabilityPolicy::Standard,
    );
    let mut runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(options(), &backend))
        .expect("reopen after the lossy crash")
        .into_runtime();
    assert_eq!(
        history_of_k(&runtime),
        vec![vec![4]],
        "precondition: the crash shed every commit at or above the floor"
    );
    let floor = runtime
        .retained_history_floor_for_test(branch())
        .expect("floor after reopen")
        .expect("the floor is durable");
    assert_eq!(floor, CommitVersion::new(7), "floors never move down (R6)");

    let next = runtime
        .commit(&put_batch(b"k", &[42]))
        .expect("commit after the reopen");
    assert_eq!(
        next.commit_version(),
        floor,
        "the version clock resumes just below the floor, so the next commit fills it"
    );
    assert!(
        next.commit_timestamp() >= floor_timestamp,
        "the timestamp clock resumes at or above the floor's timestamp: {:?}",
        next.commit_timestamp()
    );
    for bound in [
        ReadBound::AtVersion(next.commit_version()),
        ReadBound::AtTimestamp(next.commit_timestamp()),
    ] {
        let read = runtime
            .read_point(&PointReadRequest::new(
                branch(),
                engine_space(),
                api_key(b"k"),
                bound,
            ))
            .unwrap_or_else(|error| panic!("a read at the new commit: {:?}", error.code()));
        assert_eq!(
            read.row()
                .and_then(|row| row.value().map(|value| value.as_bytes().to_vec())),
            Some(vec![42])
        );
    }
    // The flush-watermark proof needs a row at every version from the floor up
    // (DUR-021), so the floor version itself must not be left empty.
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("enqueue flush");
    runtime.drain_maintenance().expect("drain");
    assert_eq!(
        runtime
            .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
            .expect("diagnostics")
            .checkpoint()
            .flush_watermark(),
        Some(next.commit_version()),
        "the flush watermark advances past the floor"
    );
    drop(runtime);

    let runtime = reopen_after_drop(|| StorageRuntime::open_with_backend(options(), &backend))
        .expect("second reopen")
        .into_runtime();
    assert_eq!(history_of_k(&runtime), vec![vec![42], vec![4]]);
}

/// #3806, the control: under `Always` the crash sheds nothing, so rows above the
/// floor survive and the clocks resume just above them, not above the floor.
#[cfg(feature = "localfs")]
#[test]
fn test_a_floor_below_the_surviving_rows_leaves_the_reopened_clocks_alone() {
    let (backend, _) = prune_to_an_unflushed_floor_then_crash(
        "crash-below-surviving-rows",
        StorageDurabilityPolicy::Always,
    );
    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            lossy_prune_options(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    let next = runtime
        .commit(&put_batch(b"k", &[42]))
        .expect("commit after the reopen");
    assert_eq!(next.commit_version(), CommitVersion::new(10));
    assert_eq!(
        next.commit_timestamp(),
        strata_core::Timestamp::from_micros(10),
        "the clock resumes above v9's timestamp, the newest surviving row"
    );
}

/// #3834: every file under a branch's own `tables/<branch>/` directory, its
/// table manifest and its data objects.
#[cfg(feature = "localfs")]
fn branch_table_files(
    root: &std::path::Path,
    branch_id: BranchId,
) -> std::collections::BTreeSet<String> {
    fn walk(dir: &std::path::Path, files: &mut std::collections::BTreeSet<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, files);
            } else {
                files.insert(path.display().to_string());
            }
        }
    }
    let mut files = std::collections::BTreeSet::new();
    walk(&root.join("tables").join(branch_id.to_string()), &mut files);
    files
}

/// #3834: the on-disk path of a branch's table manifest.
#[cfg(feature = "localfs")]
fn table_manifest_file(root: &std::path::Path, branch_id: BranchId) -> std::path::PathBuf {
    root.join(format!("tables/{branch_id}/manifest.object@"))
}

/// #3834: the data objects under a branch's own `tables/<branch>/` directory.
#[cfg(feature = "localfs")]
fn branch_data_objects(
    root: &std::path::Path,
    branch_id: BranchId,
) -> std::collections::BTreeSet<String> {
    let prefix = root.join("tables").join(branch_id.to_string());
    table_data_object_files(root)
        .into_iter()
        .filter(|object| std::path::Path::new(object).starts_with(&prefix))
        .collect()
}

#[cfg(feature = "localfs")]
fn deterministic_durable_options() -> StorageOpenOptions {
    StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_maintenance_scheduling_policy(StorageMaintenanceSchedulingPolicy::DeterministicInline)
}

/// #3934 scaffolding: fork `child` off the flushed default branch, queue its
/// materialization (bound to its one inherited layer), then delete it, and
/// with `recreate` create the id again as an empty branch holding one row.
fn queue_a_fork_materialization_then_delete(
    runtime: &mut StorageRuntime<'_>,
    child: BranchId,
    recreate: bool,
) {
    runtime
        .commit(&put_batch(b"parent-row", b"parent"))
        .expect("seed the parent");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("flush the parent");
    fork_branch(runtime, child);
    assert_eq!(
        runtime
            .branch_source_layout_for_test(child)
            .expect("child layout")
            .inherited_layers(),
        1,
        "the child references its parent's tables"
    );
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Materialize,
            MaintenanceScope::Branch(child),
        ))
        .expect("enqueue the child's materialization");
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::Delete,
            Some(BranchGeneration::new(1)),
        ))
        .expect("delete the child");
    if recreate {
        runtime
            .branch(&BranchRequest::new(
                child,
                BranchAction::Create,
                Some(BranchGeneration::new(2)),
            ))
            .expect("recreate the id as an empty branch");
        runtime
            .commit(&put_batch_for(child, b"own-row", b"own"))
            .expect("commit to the recreated branch");
    }
}

/// #3934: a delete leaves the branch's queued maintenance in the queue. The
/// drain that meets it completes: the task is cancelled, as a flush or a
/// compaction of a deleted branch is. With the id recreated, the task, bound to
/// a layer of the dead generation, is cancelled too; it never reaches the new
/// generation, which keeps serving its own rows.
fn assert_a_dead_generations_materialization_is_cancelled(
    runtime: &mut StorageRuntime<'_>,
    child: BranchId,
    recreate: bool,
) {
    queue_a_fork_materialization_then_delete(runtime, child, recreate);

    let drain = runtime
        .drain_maintenance()
        .expect("the drain completes past the dead generation's task");
    let materializations: Vec<_> = drain
        .outcomes()
        .iter()
        .filter(|outcome| outcome.task() == MaintenanceTask::Materialize)
        .map(super::super::maintenance::MaintenanceSummary::status)
        .collect();
    assert_eq!(
        materializations,
        vec![MaintenanceSummaryStatus::Canceled],
        "the dead generation's materialization is cancelled: {drain:?}"
    );
    if recreate {
        let row = runtime
            .read_point(&PointReadRequest::new(
                child,
                engine_space(),
                api_key(b"own-row"),
                ReadBound::Latest,
            ))
            .expect("read the recreated branch");
        assert_eq!(
            row.row()
                .and_then(|row| row.value().map(|value| value.as_bytes().to_vec())),
            Some(b"own".to_vec())
        );
    }
}

/// #3934, direction control: an id recreated by a fork holds a layer of its
/// own at the index its dead generation's queued task names. Its own
/// materialization neither folds into that task nor is cancelled with it:
/// the drain cancels the dead generation's task and completes the new one,
/// which leaves the child owning its rows.
#[test]
#[cfg(feature = "localfs")]
fn test_a_recreated_forks_own_materialization_runs_beside_its_dead_generations() {
    let (_backend, mut runtime) = open_durable_runtime_with_backend(
        "maintenance-recreated-fork-own-materialization",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
    );
    let child = branch_with(0x7e);
    queue_a_fork_materialization_then_delete(&mut runtime, child, false);
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkCurrent { source: branch() },
            Some(BranchGeneration::new(2)),
        ))
        .expect("fork into the dead id");
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Materialize,
            MaintenanceScope::Branch(child),
        ))
        .expect("enqueue the new generation's materialization");

    let drain = runtime.drain_maintenance().expect("drain");
    let mut materializations: Vec<_> = drain
        .outcomes()
        .iter()
        .filter(|outcome| outcome.task() == MaintenanceTask::Materialize)
        .map(super::super::maintenance::MaintenanceSummary::status)
        .collect();
    materializations.sort_by_key(|status| format!("{status:?}"));
    assert_eq!(
        materializations,
        vec![
            MaintenanceSummaryStatus::Canceled,
            MaintenanceSummaryStatus::Completed
        ],
        "{drain:?}"
    );
    assert_eq!(
        runtime
            .branch_source_layout_for_test(child)
            .expect("child layout")
            .inherited_layers(),
        0,
        "the new generation materialized its own layer"
    );
}

/// #3934, direction control: binding a materialization to its branch's
/// generation must not stop a live branch's repeated requests from coalescing.
/// Post-commit coverage re-enqueues a fork's materialization on every commit;
/// each must fold into the one queued task.
fn assert_a_live_forks_materialization_requests_coalesce(runtime: &mut StorageRuntime<'_>) {
    let child = branch_with(0x7f);
    runtime
        .commit(&put_batch(b"parent-row", b"parent"))
        .expect("seed the parent");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("flush the parent");
    fork_branch(runtime, child);
    let request = MaintenanceRequest::new(
        MaintenanceTask::Materialize,
        MaintenanceScope::Branch(child),
    );
    let first = runtime
        .enqueue_maintenance(&request)
        .expect("first enqueue");
    let second = runtime
        .enqueue_maintenance(&request)
        .expect("second enqueue");
    assert_eq!(
        second.pending_tasks(),
        first.pending_tasks(),
        "the second request adds no task: {second:?}"
    );
    assert_eq!(second.coalesced(), first.coalesced() + 1, "{second:?}");
}

#[test]
#[cfg(feature = "localfs")]
fn test_a_live_forks_materialization_requests_coalesce() {
    let (_backend, mut runtime) = open_durable_runtime_with_backend(
        "maintenance-live-fork-materialization-coalesces",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
    );
    assert_a_live_forks_materialization_requests_coalesce(&mut runtime);
}

#[test]
fn test_a_live_cache_forks_materialization_requests_coalesce() {
    let mut runtime = open_manual_runtime();
    assert_a_live_forks_materialization_requests_coalesce(&mut runtime);
}

#[test]
#[cfg(feature = "localfs")]
fn test_a_deleted_branchs_queued_materialization_is_cancelled() {
    let (_backend, mut runtime) = open_durable_runtime_with_backend(
        "maintenance-deleted-branch-stale-materialization",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
    );
    assert_a_dead_generations_materialization_is_cancelled(&mut runtime, branch_with(0x7a), false);
}

#[test]
#[cfg(feature = "localfs")]
fn test_a_recreated_branch_cancels_its_dead_generations_materialization() {
    let (_backend, mut runtime) = open_durable_runtime_with_backend(
        "maintenance-recreated-branch-stale-materialization",
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
    );
    assert_a_dead_generations_materialization_is_cancelled(&mut runtime, branch_with(0x7b), true);
}

#[test]
fn test_a_cache_branchs_queued_materialization_is_cancelled_by_its_delete() {
    let mut runtime = open_manual_runtime();
    assert_a_dead_generations_materialization_is_cancelled(&mut runtime, branch_with(0x7c), false);
}

#[test]
fn test_a_recreated_cache_branch_cancels_its_dead_generations_materialization() {
    let mut runtime = open_manual_runtime();
    assert_a_dead_generations_materialization_is_cancelled(&mut runtime, branch_with(0x7d), true);
}

#[cfg(feature = "localfs")]
fn branch_request(branch_id: BranchId, action: BranchAction) -> BranchRequest {
    BranchRequest::new(branch_id, action, Some(BranchGeneration::new(1)))
}

/// #3834: one row committed to `branch_id`, then flushed to a table of its own.
#[cfg(feature = "localfs")]
fn commit_and_flush(runtime: &mut StorageRuntime<'_>, branch_id: BranchId, key: &[u8]) {
    runtime
        .commit(&put_batch_for(branch_id, key, b"v"))
        .expect("commit");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch_id),
        ))
        .expect("flush");
}

#[cfg(feature = "localfs")]
fn latest_value(runtime: &StorageRuntime<'_>, branch_id: BranchId, key: &[u8]) -> Option<Vec<u8>> {
    runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            api_key(key),
            ReadBound::Latest,
        ))
        .expect("read")
        .row()
        .map(|row| row.value().expect("put row").as_bytes().to_vec())
}

/// #3834, and the direct test #3805 asked for: a branch deleted just before a
/// clean close leaves none of its table files. The delete removes the branch's
/// table manifest, so the reclaim no longer counts its tables as live, and the
/// close-time reclaim takes them.
#[cfg(feature = "localfs")]
#[test]
fn test_a_branch_deleted_just_before_a_clean_close_leaves_none_of_its_tables() {
    let root = temp_dir_for_api_test("deleted-branch-close-reclaim");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    commit_and_flush(&mut runtime, branch(), b"kept");
    let doomed = branch_with(0x3b);
    runtime
        .branch(&branch_request(doomed, BranchAction::Create))
        .expect("create");
    commit_and_flush(&mut runtime, doomed, b"doomed");
    let kept_objects = branch_data_objects(&root, branch());
    assert!(
        !kept_objects.is_empty(),
        "the default branch flushed a table"
    );
    assert!(
        !branch_data_objects(&root, doomed).is_empty(),
        "the doomed branch flushed a table of its own"
    );

    runtime
        .branch(&branch_request(doomed, BranchAction::Delete))
        .expect("delete");
    runtime.close().expect("close");

    assert_eq!(
        branch_table_files(&root, doomed),
        std::collections::BTreeSet::new(),
        "the close leaves neither the deleted branch's manifest nor its tables"
    );
    assert!(
        quarantine_object_files(&root).is_empty(),
        "the close purged what it staged"
    );
    assert_eq!(branch_data_objects(&root, branch()), kept_objects);

    let reopened = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
        backend,
    )
    .expect("reopen")
    .into_runtime();
    let audit = reopened
        .diagnostics(
            DiagnosticsRequest::new(DiagnosticsScope::Global).with_detail(DiagnosticsDetail::Audit),
        )
        .expect("audit");
    assert_eq!(audit.footprint().unreferenced_objects(), Some(0));
    assert_eq!(audit.quarantine().quarantined_objects(), Some(0));
    assert_eq!(
        latest_value(&reopened, branch(), b"kept"),
        Some(b"v".to_vec())
    );
}

/// #3837: a branch deleted while a background flush persists its table
/// manifest off the lock. The persist holds the branch's publish slot, so the
/// delete cannot remove the manifest. The record after the persist finds the
/// branch deleted and removes the manifest instead of confirming it, and the
/// clean close reclaims the branch's tables. Direction control: the same
/// publish for a branch that stays live keeps its manifest and its row.
#[cfg(feature = "localfs")]
#[test]
fn test_a_branch_deleted_during_its_manifest_publish_leaves_none_of_its_tables() {
    for delete in [false, true] {
        let root = temp_dir_for_api_test("deleted-branch-in-flight-publish");
        let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
        let mut runtime =
            StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
                .expect("open")
                .into_runtime();
        let doomed = branch_with(0x3c);
        runtime
            .branch(&branch_request(doomed, BranchAction::Create))
            .expect("create");
        runtime
            .commit(&put_batch_for(doomed, b"doomed", b"v"))
            .expect("commit");

        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(
            runtime
                .flush_publish_in_flight_worker_for_branch_for_test(doomed, held_tx, proceed_rx)
                .expect("a durable runtime"),
        );
        held_rx
            .recv()
            .expect("the flush's manifest publish is in flight off-lock");
        if delete {
            runtime
                .branch(&branch_request(doomed, BranchAction::Delete))
                .expect("delete while the publish holds the branch's slot");
        }
        proceed_tx
            .send(crate::api::runtime::InFlightPublishEnd::Persist)
            .expect("the worker waits to persist");
        assert!(worker.join().expect("worker thread"), "delete={delete}");
        assert!(
            !branch_data_objects(&root, doomed).is_empty(),
            "delete={delete}: the flush wrote a table"
        );
        assert_eq!(
            table_manifest_file(&root, doomed).exists(),
            !delete,
            "delete={delete}: only a live branch keeps the manifest its flush persisted"
        );
        drain_maintenance_to_idle(&mut runtime);
        assert_eq!(
            branch_data_objects(&root, doomed).is_empty(),
            delete,
            "delete={delete}: the session reclaims only a deleted branch's tables"
        );
        runtime.close().expect("close");
        if delete {
            assert_eq!(
                branch_table_files(&root, doomed),
                std::collections::BTreeSet::new(),
                "the close leaves neither the deleted branch's manifest nor its tables"
            );
        }

        let reopened = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            backend,
        )
        .expect("reopen")
        .into_runtime();
        let audit = reopened
            .diagnostics(
                DiagnosticsRequest::new(DiagnosticsScope::Global)
                    .with_detail(DiagnosticsDetail::Audit),
            )
            .expect("audit");
        assert_eq!(
            audit.footprint().unreferenced_objects(),
            Some(0),
            "delete={delete}"
        );
        if !delete {
            assert_eq!(
                latest_value(&reopened, doomed, b"doomed"),
                Some(b"v".to_vec())
            );
        }
    }
}

/// #3837 direction control: the seeded branch deleted while its flush
/// persists its table manifest keeps that manifest, as its delete does
/// (#3834). Recovery reads the seeded manifest before the branch catalog
/// loads, whatever the branch's status, and proves the flush watermark
/// against it.
#[cfg(feature = "localfs")]
#[test]
fn test_deleting_the_seeded_branch_during_its_manifest_publish_keeps_the_manifest() {
    let root = temp_dir_for_api_test("deleted-seeded-branch-in-flight-publish");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    commit_and_flush(&mut runtime, branch(), b"flushed");
    runtime
        .commit(&put_batch(b"in-flight", b"1"))
        .expect("commit");
    let other = branch_with(0x3f);
    runtime
        .branch(&branch_request(other, BranchAction::Create))
        .expect("create");

    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(
        runtime
            .flush_publish_in_flight_worker_for_test(held_tx, proceed_rx)
            .expect("a durable runtime"),
    );
    held_rx
        .recv()
        .expect("the flush's manifest publish is in flight off-lock");
    runtime
        .branch(&branch_request(branch(), BranchAction::Delete))
        .expect("delete the seeded branch");
    proceed_tx
        .send(crate::api::runtime::InFlightPublishEnd::Persist)
        .expect("the worker waits to persist");
    assert!(worker.join().expect("worker thread"));
    assert!(table_manifest_file(&root, branch()).exists());
    drop(runtime);

    reopen_after_drop(|| {
        StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
    })
    .expect("the reopen proves the flush watermark from the seeded manifest");
}

/// #3834: a delete that could not remove the branch's table manifest (here the
/// backend refuses every delete for the session) still succeeds, and the next
/// open removes the leftover manifest and reclaims the tables. The same repair
/// covers databases that leaked before the fix, and a crash between the
/// delete's tombstone and the removal. The open removes it only after a
/// durable re-publish of the branch catalog: an open whose re-publish fails
/// leaves it for the next.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_reopen_reclaims_the_tables_of_a_branch_whose_delete_left_its_manifest() {
    use crate::testkit::{BackendOperation, FaultKind, FaultMode, FaultRule, FaultScript};
    let root = temp_dir_for_api_test("deleted-branch-leftover-manifest");
    let faulting = crate::testkit::leak_static(StorageBackend::faulting_local_fs(
        root.clone(),
        FaultScript::new([FaultRule::with_mode(
            BackendOperation::DeleteObject,
            std::num::NonZeroU64::new(1).expect("nonzero"),
            FaultKind::Unavailable,
            FaultMode::Continuously,
        )]),
    ));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), faulting)
        .expect("open")
        .into_runtime();
    commit_and_flush(&mut runtime, branch(), b"kept");
    let doomed = branch_with(0x3b);
    runtime
        .branch(&branch_request(doomed, BranchAction::Create))
        .expect("create");
    commit_and_flush(&mut runtime, doomed, b"doomed");
    let doomed_objects = branch_data_objects(&root, doomed);
    assert!(!doomed_objects.is_empty());
    runtime
        .branch(&branch_request(doomed, BranchAction::Delete))
        .expect("a refused manifest removal never fails the delete");
    runtime.close().expect("close");
    assert!(
        table_manifest_file(&root, doomed).exists(),
        "the refused removal left the manifest"
    );
    assert_eq!(branch_data_objects(&root, doomed), doomed_objects);

    let healthy = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    healthy.inject_branch_catalog_publish_fault(true);
    let mut unconfirmed = reopen_and_drain(healthy);
    assert!(
        table_manifest_file(&root, doomed).exists(),
        "no removal without a durable catalog"
    );
    assert_eq!(branch_data_objects(&root, doomed), doomed_objects);
    unconfirmed.close().expect("close");

    let reopened = reopen_and_drain(healthy);
    assert_eq!(
        branch_table_files(&root, doomed),
        std::collections::BTreeSet::new(),
        "the reopen removed the leftover manifest and reclaimed the tables"
    );
    assert!(quarantine_object_files(&root).is_empty());
    assert_eq!(
        latest_value(&reopened, branch(), b"kept"),
        Some(b"v".to_vec())
    );
}

/// #3834, the control: deleting a fork source removes only the source's own
/// manifest. Its child names the inherited tables in its own manifest, so they
/// stay on disk and readable through reclaim, close and reopen.
#[cfg(feature = "localfs")]
#[test]
fn test_deleting_a_fork_source_keeps_the_tables_its_child_inherits() {
    let root = temp_dir_for_api_test("deleted-fork-source-keeps-inherited");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    let source = branch_with(0x3c);
    let child = branch_with(0x3d);
    runtime
        .branch(&branch_request(source, BranchAction::Create))
        .expect("create the source");
    commit_and_flush(&mut runtime, source, b"inherited");
    let inherited = branch_data_objects(&root, source);
    assert!(!inherited.is_empty(), "the source flushed a table");
    runtime
        .branch(&branch_request(child, BranchAction::ForkCurrent { source }))
        .expect("fork the child");
    runtime
        .branch(&branch_request(source, BranchAction::Delete))
        .expect("a copy-on-write child does not block its source's delete");
    drain_maintenance_to_idle(&mut runtime);
    assert_eq!(
        latest_value(&runtime, child, b"inherited"),
        Some(b"v".to_vec())
    );
    assert_eq!(branch_data_objects(&root, source), inherited);
    runtime.close().expect("close");

    let reopened = reopen_and_drain(backend);
    assert_eq!(
        latest_value(&reopened, child, b"inherited"),
        Some(b"v".to_vec())
    );
    assert_eq!(
        branch_table_files(&root, source),
        inherited,
        "only the deleted source's manifest is gone; the tables its child inherits stay"
    );
}

/// #3922: a deleted fork source's tables leave at the first clean close once
/// its child materializes them. The child's inherited layer is their last
/// reference. Materializing it into tables the child owns must republish the
/// child's read view: a stale current view still names the source's tables,
/// the reclaim mark pins every table a current view names (COW-001's reader
/// leg), and the close-time reclaim keeps them until the next open.
#[cfg(feature = "localfs")]
#[test]
fn test_a_deleted_fork_sources_tables_leave_at_the_close_once_its_child_materializes() {
    let root = temp_dir_for_api_test("deleted-fork-source-materialized-child");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    let source = branch_with(0x5a);
    let child = branch_with(0x5b);
    runtime
        .branch(&branch_request(source, BranchAction::Create))
        .expect("create the source");
    commit_and_flush(&mut runtime, source, b"inherited");
    assert!(
        !branch_data_objects(&root, source).is_empty(),
        "the source flushed a table"
    );
    runtime
        .branch(&branch_request(child, BranchAction::ForkCurrent { source }))
        .expect("fork the child");
    runtime
        .branch(&branch_request(source, BranchAction::Delete))
        .expect("a copy-on-write child does not block its source's delete");
    let outcome = runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Materialize,
            MaintenanceScope::Branch(child),
        ))
        .expect("materialize the child");
    assert_eq!(
        outcome.status(),
        MaintenanceSummaryStatus::Completed,
        "{outcome:?}"
    );
    drain_maintenance_to_idle(&mut runtime);
    assert_eq!(
        latest_value(&runtime, child, b"inherited"),
        Some(b"v".to_vec())
    );
    runtime.close().expect("close");

    assert_eq!(
        branch_table_files(&root, source),
        std::collections::BTreeSet::new(),
        "the close reclaims the source's tables once nothing references them"
    );
    assert!(
        quarantine_object_files(&root).is_empty(),
        "the close purged what it staged"
    );
    let reopened = reopen_and_drain(backend);
    assert_eq!(
        latest_value(&reopened, child, b"inherited"),
        Some(b"v".to_vec())
    );
}

/// #3922, direction control: a reader that loaded the child's view before its
/// materialization keeps the deleted source's tables it reads. The
/// materialization retires that view, and the sweep defers while it is held
/// (COW-001's reader leg); once it is dropped, the tables are reclaimed.
#[cfg(feature = "localfs")]
#[test]
fn test_a_view_held_across_a_childs_materialization_keeps_its_deleted_sources_tables() {
    let root = temp_dir_for_api_test("materialized-child-held-view");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    let source = branch_with(0x5a);
    let child = branch_with(0x5b);
    runtime
        .branch(&branch_request(source, BranchAction::Create))
        .expect("create the source");
    commit_and_flush(&mut runtime, source, b"inherited");
    let inherited = branch_data_objects(&root, source);
    assert!(!inherited.is_empty(), "the source flushed a table");
    runtime
        .branch(&branch_request(child, BranchAction::ForkCurrent { source }))
        .expect("fork the child");
    runtime
        .branch(&branch_request(source, BranchAction::Delete))
        .expect("delete the source");
    let held = runtime
        .load_snapshot_for_test(child)
        .expect("published view");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Materialize,
            MaintenanceScope::Branch(child),
        ))
        .expect("materialize the child");
    drain_maintenance_to_idle(&mut runtime);
    assert_eq!(
        branch_data_objects(&root, source),
        inherited,
        "the held view keeps the tables it reads"
    );

    drop(held);
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Reclaim,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("reclaim");
    drain_maintenance_to_idle(&mut runtime);
    assert_eq!(
        branch_data_objects(&root, source),
        std::collections::BTreeSet::new(),
        "dropped, the view no longer keeps them"
    );
    assert_eq!(
        latest_value(&runtime, child, b"inherited"),
        Some(b"v".to_vec())
    );
}

/// #3922, direction control: when one of two children materializes, the
/// other still inherits the deleted source's tables through its own manifest,
/// so they survive the close and the reopen.
#[cfg(feature = "localfs")]
#[test]
fn test_a_sibling_still_inheriting_keeps_a_deleted_sources_tables_when_its_twin_materializes() {
    let root = temp_dir_for_api_test("materialized-twin-sibling-inherits");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    let source = branch_with(0x5a);
    let twin = branch_with(0x5b);
    let sibling = branch_with(0x5c);
    runtime
        .branch(&branch_request(source, BranchAction::Create))
        .expect("create the source");
    commit_and_flush(&mut runtime, source, b"inherited");
    let inherited = branch_data_objects(&root, source);
    assert!(!inherited.is_empty(), "the source flushed a table");
    for child in [twin, sibling] {
        runtime
            .branch(&branch_request(child, BranchAction::ForkCurrent { source }))
            .expect("fork a child");
    }
    runtime
        .branch(&branch_request(source, BranchAction::Delete))
        .expect("delete the source");
    let outcome = runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Materialize,
            MaintenanceScope::Branch(twin),
        ))
        .expect("materialize the twin");
    assert_eq!(
        outcome.status(),
        MaintenanceSummaryStatus::Completed,
        "{outcome:?}"
    );
    drain_maintenance_to_idle(&mut runtime);
    runtime.close().expect("close");

    assert_eq!(
        branch_data_objects(&root, source),
        inherited,
        "the sibling's manifest still names the source's tables"
    );
    let reopened = reopen_and_drain(backend);
    for child in [twin, sibling] {
        assert_eq!(
            latest_value(&reopened, child, b"inherited"),
            Some(b"v".to_vec()),
            "{child:?}"
        );
    }
}

/// #3834: the delete removes a branch's manifest only once its tombstone is
/// durable. A delete whose catalog publish fails keeps the manifest, so a
/// crash recovers the branch, still active, from it. A checkpoint has already
/// let the WAL go, so the manifest is the only record of the flushed row.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_delete_whose_tombstone_never_published_keeps_the_branchs_manifest() {
    let root = temp_dir_for_api_test("deleted-branch-unpublished-tombstone");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    let kept = branch_with(0x3e);
    runtime
        .branch(&branch_request(kept, BranchAction::Create))
        .expect("create");
    commit_and_flush(&mut runtime, kept, b"only-in-the-manifest");
    checkpoint_now(&mut runtime);
    backend.inject_branch_catalog_publish_fault(true);
    runtime
        .branch(&branch_request(kept, BranchAction::Delete))
        .expect_err("the tombstone publish fails");
    assert!(table_manifest_file(&root, kept).exists());
    drop(runtime);

    let reopened = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        latest_value(&reopened, kept, b"only-in-the-manifest"),
        Some(b"v".to_vec())
    );
}

/// #3837: a delete whose tombstone publish fails while the branch's flush
/// persists its table manifest off the lock. The delete leaves the branch
/// deleted in memory only, so the record after the persist does not confirm
/// the manifest, but it keeps it, as a failed delete does (#3834): a crash
/// recovers the branch, still active, from it. A checkpoint has already let
/// the WAL go, so the manifest is the only record of the flushed row.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_failed_delete_during_its_manifest_publish_keeps_the_branchs_manifest() {
    let root = temp_dir_for_api_test("failed-delete-in-flight-publish");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    let kept = branch_with(0x3d);
    runtime
        .branch(&branch_request(kept, BranchAction::Create))
        .expect("create");
    commit_and_flush(&mut runtime, kept, b"only-in-the-manifest");
    checkpoint_now(&mut runtime);
    runtime
        .commit(&put_batch_for(kept, b"in-flight", b"v"))
        .expect("commit");

    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(
        runtime
            .flush_publish_in_flight_worker_for_branch_for_test(kept, held_tx, proceed_rx)
            .expect("a durable runtime"),
    );
    held_rx
        .recv()
        .expect("the flush's manifest publish is in flight off-lock");
    backend.inject_branch_catalog_publish_fault(true);
    runtime
        .branch(&branch_request(kept, BranchAction::Delete))
        .expect_err("the tombstone publish fails");
    proceed_tx
        .send(crate::api::runtime::InFlightPublishEnd::Persist)
        .expect("the worker waits to persist");
    assert!(worker.join().expect("worker thread"));
    assert!(table_manifest_file(&root, kept).exists());
    drop(runtime);

    let reopened = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        latest_value(&reopened, kept, b"only-in-the-manifest"),
        Some(b"v".to_vec())
    );
}

/// #3834: deleting the seeded branch (the storage API allows it; the engine
/// never does) leaves its table manifest. Recovery reads that manifest before
/// the branch catalog loads, whatever the branch's status, and proves the
/// flush watermark against it, so without it the reopen fails.
#[cfg(feature = "localfs")]
#[test]
fn test_deleting_the_seeded_branch_keeps_its_manifest_for_recovery() {
    let root = temp_dir_for_api_test("deleted-seeded-branch-manifest");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    runtime.commit(&put_batch(b"seeded", b"1")).expect("commit");
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("enqueue flush");
    drain_maintenance_to_idle(&mut runtime);
    assert!(
        runtime
            .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
            .expect("diagnostics")
            .checkpoint()
            .flush_watermark()
            .is_some(),
        "the flush watermark rests on the seeded branch's manifest"
    );
    let other = branch_with(0x3f);
    runtime
        .branch(&branch_request(other, BranchAction::Create))
        .expect("create");
    runtime
        .branch(&branch_request(branch(), BranchAction::Delete))
        .expect("delete the seeded branch");
    assert!(table_manifest_file(&root, branch()).exists());
    drop(runtime);

    reopen_after_drop(|| {
        StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
    })
    .expect("the reopen proves the flush watermark from the seeded manifest");
}

/// #3834: a reader that loaded a branch's view before the branch's delete
/// keeps the tables it reads. The delete retires the view, and the sweep
/// defers while it is held; once it is dropped, the tables are reclaimed.
#[cfg(feature = "localfs")]
#[test]
fn test_a_view_held_across_a_branch_delete_keeps_its_tables() {
    let root = temp_dir_for_api_test("deleted-branch-held-view");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    let doomed = branch_with(0x3b);
    runtime
        .branch(&branch_request(doomed, BranchAction::Create))
        .expect("create");
    commit_and_flush(&mut runtime, doomed, b"held");
    let objects = branch_data_objects(&root, doomed);
    assert!(!objects.is_empty());
    let held = runtime
        .load_snapshot_for_test(doomed)
        .expect("published view");
    runtime
        .branch(&branch_request(doomed, BranchAction::Delete))
        .expect("delete");
    drain_maintenance_to_idle(&mut runtime);
    assert_eq!(
        branch_data_objects(&root, doomed),
        objects,
        "the held view keeps the tables it reads"
    );

    drop(held);
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Reclaim,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("reclaim");
    drain_maintenance_to_idle(&mut runtime);
    assert_eq!(
        branch_data_objects(&root, doomed),
        std::collections::BTreeSet::new(),
        "dropped, the view no longer keeps them"
    );
}

/// #3834: an open that finds no dead table manifest writes nothing to the
/// branch catalog. The durable catalog re-publish that gates the removal runs
/// only when there is something to remove.
#[cfg(feature = "localfs")]
#[test]
fn test_an_open_with_no_dead_manifest_leaves_the_branch_catalog_untouched() {
    let root = temp_dir_for_api_test("open-no-dead-manifest-catalog");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = StorageRuntime::open_with_backend(deterministic_durable_options(), backend)
        .expect("open")
        .into_runtime();
    let other = branch_with(0x3c);
    runtime
        .branch(&branch_request(other, BranchAction::Create))
        .expect("create");
    commit_and_flush(&mut runtime, other, b"live");
    runtime.close().expect("close");
    let catalog = root.join("manifest/branch-catalog.object@");
    let before = std::fs::read(&catalog).expect("the branch catalog");

    let mut reopened = reopen_and_drain(backend);
    assert_eq!(
        std::fs::read(&catalog).expect("the branch catalog"),
        before,
        "nothing dead, nothing re-published"
    );
    reopened.close().expect("close");
}

/// #3831: deleting a copy-on-write fork leaves its parent holding every table
/// the two shared, which the delete's release plan protects as still
/// reachable. That is the normal outcome of deleting a fork, not a fault:
/// recovery health stays healthy and version pruning keeps working for the
/// rest of the session. The control deletes a created branch.
#[cfg(feature = "localfs")]
#[test]
fn test_deleting_a_fork_keeps_health_and_version_pruning() {
    for fork in [false, true] {
        let options = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
            .with_version_retention_window(Some(2))
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::DeterministicInline,
            );
        let (backend, mut runtime) = open_durable_runtime_with_backend(
            &format!("fork-delete-keeps-pruning-{fork}"),
            options,
        );
        let flush =
            MaintenanceRequest::new(MaintenanceTask::Flush, MaintenanceScope::Branch(branch()));
        let write_k = |runtime: &mut StorageRuntime<'static>,
                       values: std::ops::RangeInclusive<u8>| {
            for value in values {
                runtime
                    .commit(&put_batch(b"k", &[value]))
                    .expect("commit k");
            }
        };
        write_k(&mut runtime, 1..=4);
        runtime.enqueue_maintenance(&flush).expect("enqueue flush");
        runtime.drain_maintenance().expect("drain");
        let other = branch_with(0x3d);
        if fork {
            fork_branch(&mut runtime, other);
        } else {
            runtime
                .branch(&branch_request(other, BranchAction::Create))
                .expect("create");
        }
        runtime
            .commit(&put_batch_for(other, b"other", b"5"))
            .expect("commit v5 on the other branch");
        let deleted = runtime
            .branch(&branch_request(other, BranchAction::Delete))
            .expect("delete the other branch");
        let protected = deleted.cleanup().expect("cleanup").protected_tables();
        assert_eq!(
            protected > 0,
            fork,
            "fork={fork}: only a fork shares tables its delete must keep ({protected})"
        );
        assert_eq!(
            runtime
                .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
                .expect("diagnostics")
                .recovery()
                .health(),
            Some(RecoveryHealthSummary::Healthy),
            "fork={fork}"
        );

        write_k(&mut runtime, 6..=11);
        runtime.maintenance(&flush).expect("foreground flush");
        runtime
            .force_branch_compaction_for_test(branch())
            .expect("compact");
        assert_eq!(
            runtime
                .retained_history_floor_for_test(branch())
                .expect("floor"),
            Some(CommitVersion::new(9)),
            "fork={fork}: the window of 2 below v11 prunes to v9"
        );
        let read_k = |runtime: &StorageRuntime<'_>, version: u64| {
            runtime.read_point(&PointReadRequest::new(
                branch(),
                engine_space(),
                api_key(b"k"),
                ReadBound::AtVersion(CommitVersion::new(version)),
            ))
        };
        let assert_pruned_history = |runtime: &StorageRuntime<'_>, when: &str| {
            for version in [11_u8, 9] {
                let value = read_k(runtime, u64::from(version))
                    .expect("at or above the floor")
                    .row()
                    .expect("k has a row")
                    .value()
                    .expect("put row")
                    .as_bytes()
                    .to_vec();
                assert_eq!(value, vec![version], "fork={fork} {when}: v{version}");
            }
            let error = read_k(runtime, 8).expect_err("v8 is below the floor");
            assert_eq!(
                error.code(),
                "history_unavailable.storage_api.retained",
                "fork={fork} {when}"
            );
        };
        assert_pruned_history(&runtime, "after the prune");
        runtime.close().expect("close");
        let reopened = StorageRuntime::open_with_backend(options, backend)
            .expect("reopen")
            .into_runtime();
        assert_pruned_history(&reopened, "after a reopen");
    }
}
