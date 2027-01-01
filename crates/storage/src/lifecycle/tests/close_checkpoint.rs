//! Space-reclamation contract §3.1 (slice 7): the close-time checkpoint.
//!
//! A clean close publishes one multi-branch snapshot covering every branch's
//! uncovered rows (the product default plus an empty never-flushed root, the
//! engine's `_system_` shape), truncates the covered WAL behind it and prunes
//! the snapshots it supersedes — so the next open replays nothing. Every
//! deferral leaves the WAL exactly as the durable record the next open
//! replays.

use super::checkpoint::shared::{
    assemble_shell, branch_id, durable_batch, generation_guard, open_runtime, physical_key,
    CheckpointBackendEvent, CheckpointTestBackend,
};
use super::*;
use crate::commit::{CommitBranchGeneration, CommitManualTimestampSource};
use crate::layout::ObjectLayout;
use crate::service::{DatabaseManifestService, SnapshotService};
use strata_core::{BranchId, CommitVersion};

fn wal_objects(backend: &CheckpointTestBackend) -> Vec<String> {
    let prefix = ObjectLayout::wal_prefix().expect("wal prefix");
    backend
        .object_snapshot()
        .keys()
        .filter(|object| object.as_str().starts_with(prefix.as_str()))
        .map(|object| object.as_str().to_owned())
        .collect()
}

fn snapshot_ids(backend: &CheckpointTestBackend) -> Vec<u64> {
    SnapshotService::new(backend)
        .list_snapshots()
        .expect("list snapshots")
        .iter()
        .map(crate::service::SnapshotObject::snapshot_id)
        .collect()
}

fn events_since(backend: &CheckpointTestBackend, from: usize) -> Vec<CheckpointBackendEvent> {
    backend.events()[from..].to_vec()
}

/// Reopens the store and reports how many WAL records recovery replayed.
fn reopen_counting_replay(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
) -> (
    LifecycleDurableLocalRuntime<'static, CommitManualTimestampSource>,
    usize,
) {
    let mut shell = assemble_shell(branch, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    let replayed = outcome.wal().record_count();
    let runtime = shell.complete_recovery(&outcome).expect("open runtime");
    (runtime, replayed)
}

fn commit(
    runtime: &mut LifecycleDurableLocalRuntime<'static, CommitManualTimestampSource>,
    branch: BranchId,
    key: &'static [u8],
) {
    runtime
        .execute_durable_commit(durable_batch(branch, key, b"value"), generation_guard())
        .expect("durable commit");
}

fn row_is_present(
    runtime: &LifecycleDurableLocalRuntime<'static, CommitManualTimestampSource>,
    branch: BranchId,
    key: &'static [u8],
) -> bool {
    runtime
        .read_view_for_branch(branch)
        .expect("read view")
        .latest(&physical_key(branch, key))
        .expect("latest read")
        .is_some()
}

/// The engine's shape: the seeded branch plus an empty root that received a
/// commit and never flushed. One close, one snapshot covering both, the WAL
/// truncated to the fresh active segment, and a reopen that replays nothing
/// yet reads every row.
#[test]
fn clean_close_checkpoints_every_branch_and_truncates_the_wal() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe1);
    let extra = branch_id(0xe2);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-multi-a");
    commit(&mut runtime, initial, b"close-multi-b");
    runtime
        .create_branch(
            extra,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("create the empty root");
    commit(&mut runtime, extra, b"close-multi-root");
    commit(&mut runtime, initial, b"close-multi-c");
    let wal_before = wal_objects(backend);
    let events_before = backend.event_count();

    let close = runtime.close().expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    let events = events_since(backend, events_before);
    assert_eq!(
        events
            .iter()
            .filter(|event| **event == CheckpointBackendEvent::SnapshotCreate)
            .count(),
        1,
        "one snapshot covers both branches: {events:?}"
    );
    assert!(
        events.contains(&CheckpointBackendEvent::ObjectDelete),
        "the covered WAL segment is truncated: {events:?}"
    );
    assert_eq!(snapshot_ids(backend), vec![1]);
    let manifest = DatabaseManifestService::new(backend)
        .load_required()
        .expect("database manifest");
    assert_eq!(manifest.snapshot_id(), Some(1));
    assert_eq!(
        manifest.snapshot_watermark(),
        Some(4),
        "the snapshot covers every commit of both branches"
    );
    let wal_after = wal_objects(backend);
    assert!(
        wal_after.iter().all(|object| !wal_before.contains(object)),
        "every pre-close segment is covered and deleted: before={wal_before:?} after={wal_after:?}"
    );
    assert!(
        wal_after.len() <= 1,
        "at most the fresh active segment remains: {wal_after:?}"
    );

    let (reopened, replayed) = reopen_counting_replay(initial, backend);
    assert_eq!(replayed, 0, "the next open replays nothing");
    for (branch, key) in [
        (initial, b"close-multi-a" as &'static [u8]),
        (initial, b"close-multi-b"),
        (initial, b"close-multi-c"),
        (extra, b"close-multi-root"),
    ] {
        assert!(
            row_is_present(&reopened, branch, key),
            "row {key:?} on {branch:?} survives through the snapshot"
        );
    }
}

/// #3916: a copy-on-write fork that owns nothing does not stop the close-time
/// checkpoint. The checkpoint stores each branch's unflushed rows; the fork's
/// inherited rows stay in the source's tables its manifest references. The
/// close used to skip here (#2798's "fresh-fork window"), so a database with
/// a live fork never reclaimed its WAL.
#[test]
fn close_checkpoint_covers_a_fresh_fork() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe3);
    let fork = branch_id(0xe4);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-fork-base");
    runtime
        .rotate_active_for_maintenance()
        .expect("rotate initial");
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                initial,
                None,
                FlushTableIdentitySeed::new("close-fork-seed").expect("seed"),
                FlushTableObjectId::new("close-fork-object").expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("flush initial");
    runtime
        .fork_current(
            initial,
            fork,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("fork");
    commit(&mut runtime, initial, b"close-fork-tail");
    let wal_before = wal_objects(backend);
    let events_before = backend.event_count();

    let close = runtime.close().expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    let events = events_since(backend, events_before);
    assert!(events.contains(&CheckpointBackendEvent::SnapshotCreate));
    assert_eq!(snapshot_ids(backend), vec![1]);
    let wal_after = wal_objects(backend);
    assert!(
        wal_after.iter().all(|object| !wal_before.contains(object)),
        "every pre-close segment is covered and deleted: before={wal_before:?} after={wal_after:?}"
    );

    let mut shell = assemble_shell(initial, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    assert_eq!(
        outcome.wal().record_count(),
        0,
        "the next open replays nothing"
    );
    let reopened = shell.complete_recovery(&outcome).expect("open runtime");
    assert!(reopened.current_recovery_health_for_test().is_healthy());
    assert!(
        row_is_present(&reopened, fork, b"close-fork-base"),
        "the fork reads its inherited row through its manifest"
    );
    assert!(row_is_present(&reopened, initial, b"close-fork-base"));
    assert!(row_is_present(&reopened, initial, b"close-fork-tail"));
    assert!(
        !row_is_present(&reopened, fork, b"close-fork-tail"),
        "the source's post-fork write stays out of the fork"
    );
}

/// A non-seeded branch holding a durable table base no longer defers the
/// close checkpoint (space-reclamation contract §3.2, slice 12): one snapshot
/// covers both branches and records both as durable-base holders, the WAL is
/// truncated behind it, and the next open replays nothing.
#[test]
fn close_checkpoint_completes_with_a_flushed_non_seeded_branch() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe5);
    let extra = branch_id(0xe6);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-flushed-root-a");
    runtime
        .create_branch(
            extra,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("create the root");
    commit(&mut runtime, extra, b"close-flushed-root-base");
    runtime
        .rotate_active_for_branch_for_maintenance(extra)
        .expect("rotate extra");
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                extra,
                None,
                FlushTableIdentitySeed::new("close-flushed-root-seed").expect("seed"),
                FlushTableObjectId::new("close-flushed-root-object").expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("flush extra");
    commit(&mut runtime, initial, b"close-flushed-root-b");
    let wal_before = wal_objects(backend);
    let events_before = backend.event_count();

    let close = runtime.close().expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    let events = events_since(backend, events_before);
    assert_eq!(
        events
            .iter()
            .filter(|event| **event == CheckpointBackendEvent::SnapshotCreate)
            .count(),
        1,
        "one snapshot covers both branches: {events:?}"
    );
    assert_eq!(snapshot_ids(backend), vec![1]);
    let wal_after = wal_objects(backend);
    assert!(
        wal_after.iter().all(|object| !wal_before.contains(object)),
        "every pre-close segment is covered and deleted: before={wal_before:?} after={wal_after:?}"
    );

    let mut shell = assemble_shell(initial, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    assert_eq!(
        outcome.wal().record_count(),
        0,
        "the next open replays nothing"
    );
    assert_eq!(
        outcome.checkpoint().durable_base_branches(),
        Some(&[extra][..]),
        "the flushed non-seeded branch alone holds a durable base"
    );
    let reopened = shell.complete_recovery(&outcome).expect("open runtime");
    assert!(reopened.current_recovery_health_for_test().is_healthy());
    assert!(row_is_present(&reopened, initial, b"close-flushed-root-a"));
    assert!(row_is_present(&reopened, initial, b"close-flushed-root-b"));
    assert!(row_is_present(&reopened, extra, b"close-flushed-root-base"));
}

/// Flushes `branch`'s current active rows into one table whose manifest
/// publish fails: the table is installed and catalogued, but no durable
/// manifest lists it (#3665).
fn flush_with_failed_manifest(
    runtime: &mut LifecycleDurableLocalRuntime<'static, CommitManualTimestampSource>,
    backend: &'static CheckpointTestBackend,
    branch: BranchId,
    name: &str,
) {
    runtime
        .rotate_active_for_branch_for_maintenance(branch)
        .expect("rotate");
    backend.fail_table_manifest_replacement_on_call(backend.table_manifest_replace_calls() + 1);
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                branch,
                None,
                FlushTableIdentitySeed::new(format!("{name}-seed")).expect("seed"),
                FlushTableObjectId::new(format!("{name}-object")).expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("the flush installs despite the failed manifest publish");
}

/// #3665: a non-seeded branch's flushed table whose manifest was never
/// durably published is not a durable base. The close checkpoint must carry
/// its rows in the snapshot rather than skip them as manifest-covered —
/// otherwise the WAL is truncated behind rows no durable object lists, and
/// the next open reports `MissingTableManifestBase` and loses them. The close
/// first tries to publish the branch's manifest (#3741); here that publish
/// fails too, which is the case where carrying the rows is the only cover.
#[test]
fn close_checkpoint_carries_a_flushed_table_whose_manifest_never_published() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe7);
    let extra = branch_id(0xe8);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"unpublished-root-a");
    runtime
        .create_branch(
            extra,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("create the root");
    commit(&mut runtime, extra, b"unpublished-extra-row");
    flush_with_failed_manifest(&mut runtime, backend, extra, "unpublished-extra");
    commit(&mut runtime, initial, b"unpublished-root-b");
    let close_publish = backend.table_manifest_replace_calls() + 1;
    backend.fail_table_manifest_replacement_on_call(close_publish);

    let close = runtime.close().expect("clean close");
    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        backend.table_manifest_replace_calls(),
        close_publish,
        "the close tried, and failed, to publish the indebted manifest"
    );

    let (reopened, _) = reopen_counting_replay(initial, backend);
    assert!(
        reopened.current_recovery_health_for_test().is_healthy(),
        "{:?}",
        reopened.current_recovery_health_for_test()
    );
    assert!(row_is_present(&reopened, extra, b"unpublished-extra-row"));
    assert!(row_is_present(&reopened, initial, b"unpublished-root-a"));
    assert!(row_is_present(&reopened, initial, b"unpublished-root-b"));
}

/// #3741: a flushed table whose manifest never landed — in production a
/// background publish deferred on a busy per-branch slot, whose flush task the
/// close then canceled — is manifest debt. The close publishes the branch's
/// table manifest before its checkpoint, so the snapshot records the branch as
/// a durable base and skips the table's rows instead of copying them (a copy a
/// small artifact budget refuses, leaving the session's whole WAL behind).
#[test]
fn close_publishes_a_table_manifest_that_never_landed_before_its_checkpoint() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xd1);
    let extra = branch_id(0xd2);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"debt-root-a");
    runtime
        .create_branch(
            extra,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("create the root");
    commit(&mut runtime, extra, b"debt-extra-row");
    flush_with_failed_manifest(&mut runtime, backend, extra, "debt-extra");
    commit(&mut runtime, initial, b"debt-root-b");
    let manifest_calls_before = backend.table_manifest_replace_calls();

    let close = runtime.close().expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    assert_eq!(
        backend.table_manifest_replace_calls(),
        manifest_calls_before + 1,
        "the close published the indebted branch's manifest once"
    );
    let mut shell = assemble_shell(initial, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    assert_eq!(
        outcome.checkpoint().durable_base_branches(),
        Some(&[extra][..]),
        "the table is a durable base, not rows the snapshot copied"
    );
    assert_eq!(
        outcome.wal().record_count(),
        0,
        "the next open replays nothing"
    );
    let reopened = shell.complete_recovery(&outcome).expect("open runtime");
    assert!(
        reopened.current_recovery_health_for_test().is_healthy(),
        "{:?}",
        reopened.current_recovery_health_for_test()
    );
    assert!(row_is_present(&reopened, extra, b"debt-extra-row"));
    assert!(row_is_present(&reopened, initial, b"debt-root-a"));
    assert!(row_is_present(&reopened, initial, b"debt-root-b"));
}

/// #3741 direction control: with every table already listed by a confirmed
/// manifest there is no debt, and the close publishes no table manifest.
#[test]
fn close_publishes_no_table_manifest_when_every_table_is_confirmed() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xd3);
    let extra = branch_id(0xd4);
    let mut runtime = open_runtime(initial, backend);
    runtime
        .create_branch(
            extra,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("create the root");
    commit(&mut runtime, extra, b"settled-extra-row");
    runtime
        .rotate_active_for_branch_for_maintenance(extra)
        .expect("rotate extra");
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                extra,
                None,
                FlushTableIdentitySeed::new("settled-extra-seed").expect("seed"),
                FlushTableObjectId::new("settled-extra-object").expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("the flush publishes its manifest");
    commit(&mut runtime, initial, b"settled-root-row");
    let manifest_calls_before = backend.table_manifest_replace_calls();

    let close = runtime.close().expect("clean close");

    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    assert_eq!(
        backend.table_manifest_replace_calls(),
        manifest_calls_before,
        "no manifest debt, so the close publishes no table manifest"
    );
}

/// #3665: the catalog's manifest-debt flag is catalog-global, so another
/// branch's successful publish clears it while this branch's table is still
/// unpublished. A checkpoint taken then must still treat the unpublished
/// table as volatile and carry its rows.
#[test]
fn checkpoint_carries_an_unpublished_table_after_another_branch_clears_the_debt() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe9);
    let extra = branch_id(0xea);
    let mut runtime = open_runtime(initial, backend);
    runtime
        .create_branch(
            extra,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("create the root");
    commit(&mut runtime, extra, b"masked-extra-row");
    flush_with_failed_manifest(&mut runtime, backend, extra, "masked-extra");
    commit(&mut runtime, initial, b"masked-root-row");
    runtime
        .rotate_active_for_branch_for_maintenance(initial)
        .expect("rotate initial");
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                initial,
                None,
                FlushTableIdentitySeed::new("masked-root-seed").expect("seed"),
                FlushTableObjectId::new("masked-root-object").expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("the root's flush publishes its manifest");
    commit(&mut runtime, initial, b"masked-root-tail");
    let request =
        LifecycleCheckpointRequest::new(initial, 1, strata_core::Timestamp::from_micros(99))
            .expect("request")
            .with_wal_truncation_after_checkpoint(true);
    let outcome = runtime.checkpoint(&request).expect("checkpoint");
    drop(runtime);

    assert_eq!(
        outcome.status(),
        LifecycleCheckpointStatus::Completed,
        "the root's publish cleared the catalog-global debt flag, so the checkpoint runs"
    );
    let (reopened, _) = reopen_counting_replay(initial, backend);
    assert!(
        reopened.current_recovery_health_for_test().is_healthy(),
        "{:?}",
        reopened.current_recovery_health_for_test()
    );
    assert!(row_is_present(&reopened, extra, b"masked-extra-row"));
    assert!(row_is_present(&reopened, initial, b"masked-root-row"));
}

/// #3665 (background path): the off-lock checkpoint captures its durable-table
/// set under the lock. After another branch's publish masks the debt flag, it
/// must still treat an unpublished table as volatile — the same rule as the
/// inline paths — so its rows ride the snapshot and recovery stays healthy.
#[test]
fn background_checkpoint_carries_an_unpublished_table_after_the_debt_is_masked() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xeb);
    let extra = branch_id(0xec);
    let mut runtime = open_runtime(initial, backend);
    runtime
        .create_branch(
            extra,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("create the root");
    commit(&mut runtime, extra, b"bg-masked-extra-row");
    flush_with_failed_manifest(&mut runtime, backend, extra, "bg-masked-extra");
    commit(&mut runtime, initial, b"bg-masked-root-row");
    runtime
        .rotate_active_for_branch_for_maintenance(initial)
        .expect("rotate initial");
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                initial,
                None,
                FlushTableIdentitySeed::new("bg-masked-root-seed").expect("seed"),
                FlushTableObjectId::new("bg-masked-root-object").expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("the root's flush publishes its manifest");
    commit(&mut runtime, initial, b"bg-masked-root-tail");

    runtime
        .enqueue_maintenance(crate::lifecycle::MaintenanceTaskRequest::checkpoint())
        .expect("enqueue checkpoint");
    let step = runtime
        .start_next_background_checkpoint_maintenance()
        .expect("start background checkpoint")
        .expect("background checkpoint step");
    let crate::lifecycle::durable::DurableBackgroundMaintenanceStep::Build(pending) = step else {
        panic!("expected a checkpoint build step, got a completed outcome");
    };
    let built = (*pending).build().expect("build checkpoint");
    let outcome = match runtime.begin_publish_phase(built).expect("begin publish") {
        crate::lifecycle::durable::PreparedPublishStep::Done(result) => {
            result.expect("publish done")
        }
        crate::lifecycle::durable::PreparedPublishStep::OffLock(prepared) => {
            let (prepared, write_result) = prepared.persist_off_lock();
            runtime
                .finish_publish_phase(prepared, write_result)
                .expect("finish publish")
        }
    };
    assert_eq!(
        outcome.status(),
        MaintenanceOutcomeStatus::Completed,
        "the root's publish masked the catalog-global debt flag"
    );
    drop(runtime);

    let (reopened, _) = reopen_counting_replay(initial, backend);
    assert!(
        reopened.current_recovery_health_for_test().is_healthy(),
        "{:?}",
        reopened.current_recovery_health_for_test()
    );
    assert!(row_is_present(&reopened, extra, b"bg-masked-extra-row"));
    assert!(row_is_present(&reopened, initial, b"bg-masked-root-row"));
}

/// Nothing above the retention watermark: a close right after a checkpoint
/// that already covers the visible version publishes no second snapshot.
#[test]
fn close_checkpoint_skips_when_nothing_sits_above_the_watermark() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe7);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-nothing-new");
    let checkpoint = runtime
        .checkpoint_for_explicit_maintenance(initial, true)
        .expect("explicit checkpoint");
    assert_eq!(checkpoint.status(), LifecycleCheckpointStatus::Completed);
    assert_eq!(snapshot_ids(backend), vec![1]);
    let events_before = backend.event_count();

    let close = runtime.close().expect("clean close");

    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Skipped(CloseCheckpointSkip::NothingNew)
    );
    let events = events_since(backend, events_before);
    assert!(!events.contains(&CheckpointBackendEvent::SnapshotCreate));
    assert_eq!(snapshot_ids(backend), vec![1]);
}

/// #3614: a delta still over the snapshot payload cap after the large-delta
/// flush (#3625) — here twenty small commits, each branch below the
/// large-delta threshold, against a shrunken cap — makes the close flush every
/// branch's memtables and retry the checkpoint once. The retry completes with
/// the rows in tables, the WAL is truncated, and the next open replays nothing.
#[test]
fn close_checkpoint_over_the_delta_cap_flushes_and_retries_once() {
    const KEYS: [&[u8]; 20] = [
        b"cap-00", b"cap-01", b"cap-02", b"cap-03", b"cap-04", b"cap-05", b"cap-06", b"cap-07",
        b"cap-08", b"cap-09", b"cap-10", b"cap-11", b"cap-12", b"cap-13", b"cap-14", b"cap-15",
        b"cap-16", b"cap-17", b"cap-18", b"cap-19",
    ];
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe8);
    let mut runtime = open_runtime(initial, backend);
    for key in KEYS {
        commit(&mut runtime, initial, key);
    }
    // Twenty rows' payload exceeds this cap; the row-free retry fits it.
    runtime.set_checkpoint_delta_cap_for_test(512);
    let tables_before = table_data_objects(backend);

    let close = runtime.close().expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    assert_eq!(
        snapshot_ids(backend),
        vec![1],
        "one snapshot, from the retry"
    );
    assert!(
        table_data_objects(backend).len() > tables_before.len(),
        "the retry's flush moved the delta into a table"
    );

    let (reopened, replayed) = reopen_counting_replay(initial, backend);
    assert_eq!(replayed, 0, "the next open replays nothing");
    for key in KEYS {
        assert!(row_is_present(&reopened, initial, key));
    }
}

/// #3614: a delta that no flush can bring under the cap (the cap below the
/// snapshot's row-free sections) defers after the one retry — never a loop —
/// and leaves the WAL as the durable record the next open replays.
#[test]
fn close_checkpoint_over_the_cap_after_the_retry_leaves_the_wal_for_the_next_session() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe7);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-over-cap-a");
    commit(&mut runtime, initial, b"close-over-cap-b");
    runtime.set_checkpoint_delta_cap_for_test(1);
    let wal_before = wal_objects(backend);
    let events_before = backend.event_count();

    let close = runtime.close().expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::DeferredDeltaExceedsCap)
    );
    let events = events_since(backend, events_before);
    assert!(!events.contains(&CheckpointBackendEvent::SnapshotCreate));
    let wal_after = wal_objects(backend);
    assert!(
        wal_before.iter().all(|object| wal_after.contains(object)),
        "every pre-close segment survives: before={wal_before:?} after={wal_after:?}"
    );
    assert!(snapshot_ids(backend).is_empty());

    let (reopened, _replayed) = reopen_counting_replay(initial, backend);
    assert!(row_is_present(&reopened, initial, b"close-over-cap-a"));
    assert!(row_is_present(&reopened, initial, b"close-over-cap-b"));
}

fn table_data_objects(backend: &CheckpointTestBackend) -> Vec<String> {
    backend
        .object_snapshot()
        .keys()
        .map(|object| object.as_str().to_owned())
        .filter(|object| object.starts_with("tables/") && !object.ends_with("/manifest"))
        .collect()
}

/// #3678: a compaction task a background worker had claimed when close began
/// is in flight, and the close drain services it through the close runner.
/// That runner cannot finish a background build and must not re-run it
/// inline: an inline compaction installs output tables that no catalog entry
/// or table manifest records, so the close checkpoint treats them as volatile
/// and captures every row they hold (a bulk load's close then defers on the
/// payload cap and leaves the whole WAL), and the branch can no longer publish
/// a table manifest. The close defers the compaction instead: it writes no
/// table object the manifests do not list, checkpoints, and reopens cleanly.
#[test]
fn close_defers_an_in_flight_compaction_instead_of_running_it_inline() {
    const KEYS: [&[u8]; 8] = [
        b"compaction-0",
        b"compaction-1",
        b"compaction-2",
        b"compaction-3",
        b"compaction-4",
        b"compaction-5",
        b"compaction-6",
        b"compaction-7",
    ];
    use crate::lifecycle::{MaintenanceTask, MaintenanceTaskRequest};
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xed);
    let mut runtime = open_runtime(initial, backend);
    for (index, key) in KEYS.iter().enumerate() {
        let name = format!("compaction-{index}");
        runtime
            .execute_durable_commit(durable_batch(initial, key, b"value"), generation_guard())
            .expect("commit");
        runtime
            .rotate_active_for_branch_for_maintenance(initial)
            .expect("rotate");
        runtime
            .flush_frozen(
                &FlushFrozenRequest::new(
                    initial,
                    None,
                    FlushTableIdentitySeed::new(format!("{name}-seed")).expect("seed"),
                    FlushTableObjectId::new(format!("{name}-object")).expect("object id"),
                )
                .expect("flush request"),
            )
            .expect("flush");
    }
    let flushed_tables = table_data_objects(backend);
    assert_eq!(
        flushed_tables.len(),
        8,
        "eight level-0 tables: {flushed_tables:?}"
    );
    // A background worker claimed a level-0 compaction and stopped mid-build.
    runtime.set_active_maintenance_for_test(
        MaintenanceTask::new_for_test(77, MaintenanceTaskRequest::compaction(initial, 0))
            .expect("task"),
    );
    commit(&mut runtime, initial, b"compaction-tail");

    let close = runtime.close().expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    assert_eq!(
        table_data_objects(backend),
        flushed_tables,
        "close publishes no table object outside what the manifests list"
    );
    // The close snapshot carries only the unflushed tail: the flushed tables
    // stay durable bases. An inline compaction would have made them volatile
    // outputs whose rows the snapshot re-captures — at bulk-load scale, past
    // the payload cap.
    let snapshot_id = *snapshot_ids(backend).last().expect("close snapshot");
    let container = SnapshotService::new(backend)
        .load_required(snapshot_id)
        .expect("snapshot");
    let rows: usize = container
        .sections()
        .iter()
        .filter(|section| section.section_kind() == crate::format::SNAPSHOT_ROW_SECTION_KIND)
        .map(|section| {
            crate::format::decode_snapshot_row_payload(section.payload())
                .expect("rows")
                .len()
        })
        .sum();
    assert_eq!(rows, 1, "only the tail row rides the close snapshot");
    let (reopened, replayed) = reopen_counting_replay(initial, backend);
    assert_eq!(replayed, 0, "the close checkpoint covered the WAL");
    assert!(reopened.current_recovery_health_for_test().is_healthy());
    for key in KEYS {
        assert!(
            row_is_present(&reopened, initial, key),
            "{}",
            String::from_utf8_lossy(key)
        );
    }
    assert!(row_is_present(&reopened, initial, b"compaction-tail"));
}

/// #3928: a materialization still claimed when the close drain runs (an error
/// path or a worker panic left it, #3929) goes through the close runner.
/// That runner holds only the initial branch, so a fork child's
/// materialization was refused and every close attempt failed. Nor may the
/// runner materialize inline: the tables would be installed in memory with no
/// catalog entry and no table manifest, #3678's shape for compaction. The
/// close defers the materialization instead: it completes, writes no table
/// object the manifests do not list, and after a reopen the child still holds
/// its inherited layer and reads its inherited row through it.
#[test]
fn close_defers_an_in_flight_materialization_instead_of_running_it_inline() {
    use crate::lifecycle::{MaintenanceTask, MaintenanceTaskRequest};
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe5);
    let fork = branch_id(0xe6);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"materialize-base");
    runtime
        .rotate_active_for_maintenance()
        .expect("rotate initial");
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                initial,
                None,
                FlushTableIdentitySeed::new("materialize-seed").expect("seed"),
                FlushTableObjectId::new("materialize-object").expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("flush initial");
    runtime
        .fork_current(
            initial,
            fork,
            CommitBranchGeneration::new(1).expect("generation"),
            None,
        )
        .expect("fork");
    let tables_before = table_data_objects(backend);
    // The child's materialization is left claimed, as an error path that
    // never finished it would leave it.
    runtime.set_active_maintenance_for_test(
        MaintenanceTask::new_for_test(91, MaintenanceTaskRequest::materialization(fork))
            .expect("task"),
    );
    let stats_before = runtime.maintenance_status().stats();

    let close = runtime.close().expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    let status = runtime.maintenance_status();
    assert_eq!(status.active_tasks(), 0, "the close drained the claim");
    assert_eq!(
        status.stats().deferred(),
        stats_before.deferred() + 1,
        "the drained materialization is recorded deferred"
    );
    assert_eq!(status.stats().failed(), stats_before.failed());
    assert!(runtime.recent_maintenance_failures().is_empty());
    assert_eq!(
        table_data_objects(backend),
        tables_before,
        "close publishes no table object outside what the manifests list"
    );
    let (reopened, replayed) = reopen_counting_replay(initial, backend);
    assert_eq!(replayed, 0, "the close checkpoint covered the WAL");
    assert!(reopened.current_recovery_health_for_test().is_healthy());
    assert_eq!(
        reopened
            .branch_catalog()
            .branch_state(fork)
            .expect("child state")
            .inherited_layers()
            .len(),
        1,
        "the child still inherits its source's tables: nothing materialized it"
    );
    assert!(
        row_is_present(&reopened, fork, b"materialize-base"),
        "the child reads its inherited row through the layer its manifest names"
    );
}

/// #3848: past its wait for in-flight publishes (a 30 s safety net), the
/// close re-runs the flush task a detached worker still has active. That
/// worker holds the branch's publish slot, its older manifest about to land.
/// A close-time publish beside it would be overwritten by that manifest,
/// which omits the table the close checkpoint skipped as a durable base: its
/// rows would be lost with the WAL truncated behind them. The close's flush
/// defers instead, and the close checkpoint carries the rows.
#[test]
fn test_a_close_flush_defers_while_an_older_manifest_publish_is_in_flight() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xee);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"in-flight-row");
    runtime
        .rotate_active_for_branch_for_maintenance(initial)
        .expect("rotate");
    runtime
        .enqueue_maintenance(crate::lifecycle::MaintenanceTaskRequest::flush(initial))
        .expect("enqueue the flush");
    let Some(crate::lifecycle::DurableBackgroundMaintenanceStep::Build(pending)) = runtime
        .start_next_background_flush_maintenance()
        .expect("start the flush")
    else {
        panic!("the flush must start as a background build");
    };
    let built = pending.build().expect("build the flush");
    let crate::lifecycle::durable::PreparedPublishStep::OffLock(prepared) = runtime
        .begin_publish_phase(built)
        .expect("begin the flush publish")
    else {
        panic!("the flush publish must reach the off-lock persist");
    };
    // The worker stops here: its flush task active, the slot held.
    commit(&mut runtime, initial, b"close-flushed-row");
    let manifest_writes = backend.table_manifest_replace_calls();

    let close = runtime.close().expect("clean close");
    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        backend.table_manifest_replace_calls(),
        manifest_writes,
        "the close writes no manifest while the in-flight persist holds the slot"
    );
    // The checkpoint, not the WAL, carries the rows: the in-flight table is
    // unconfirmed, so it captures that table's rows as volatile (#2863).
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );

    // The detached worker's older manifest lands after the close.
    let (prepared, write_result) = prepared.persist_off_lock();
    // The record runs on the closed runtime. Whatever it returns, the manifest
    // is on disk, and the reopen below is what this test judges.
    let _ = runtime.finish_publish_phase(prepared, write_result);
    drop(runtime);

    let (reopened, replayed) = reopen_counting_replay(initial, backend);
    assert_eq!(replayed, 0, "the close checkpoint covered the WAL");
    assert!(
        reopened.current_recovery_health_for_test().is_healthy(),
        "{:?}",
        reopened.current_recovery_health_for_test()
    );
    assert!(row_is_present(&reopened, initial, b"in-flight-row"));
    assert!(row_is_present(&reopened, initial, b"close-flushed-row"));
}

/// A disabled close-time reclaim budget skips the checkpoint before any
/// work: no snapshot, no rotation, no truncation.
#[test]
fn disabled_reclaim_budget_skips_the_close_checkpoint() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xe9);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-disabled");
    let wal_before = wal_objects(backend);
    let events_before = backend.event_count();

    let close = runtime
        .close_with_reclaim_budget(LifecycleCloseReclaimBudget::Disabled)
        .expect("clean close");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Skipped(CloseCheckpointSkip::Disabled)
    );
    let events = events_since(backend, events_before);
    assert!(!events.contains(&CheckpointBackendEvent::SnapshotCreate));
    assert!(!events.contains(&CheckpointBackendEvent::ObjectDelete));
    assert_eq!(wal_objects(backend), wal_before, "the WAL is untouched");
    assert!(snapshot_ids(backend).is_empty());
}

/// A snapshot publish that fails at close is refused, not retried and not a
/// close failure: no covered segment is deleted before a manifest re-point
/// that never happened, and the next open replays the WAL.
#[test]
fn close_checkpoint_snapshot_publish_failure_leaves_the_wal_intact() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xea);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-publish-fault-a");
    commit(&mut runtime, initial, b"close-publish-fault-b");
    backend.fail_snapshot_publish();
    let wal_before = wal_objects(backend);
    let events_before = backend.event_count();

    let close = runtime
        .close()
        .expect("a refused checkpoint keeps the close clean");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(close.checkpoint(), CloseCheckpointReport::Refused);
    let events = events_since(backend, events_before);
    assert!(
        !events.contains(&CheckpointBackendEvent::ObjectDelete),
        "nothing is deleted without a published snapshot: {events:?}"
    );
    let wal_after = wal_objects(backend);
    assert!(
        wal_before.iter().all(|object| wal_after.contains(object)),
        "every pre-close segment survives: before={wal_before:?} after={wal_after:?}"
    );
    let manifest = DatabaseManifestService::new(backend)
        .load_required()
        .expect("database manifest");
    assert_eq!(manifest.snapshot_id(), None);

    let (reopened, replayed) = reopen_counting_replay(initial, backend);
    assert_eq!(replayed, 2, "the next open replays both commits");
    assert!(row_is_present(&reopened, initial, b"close-publish-fault-a"));
    assert!(row_is_present(&reopened, initial, b"close-publish-fault-b"));
    assert_eq!(
        reopened.visible_version(),
        CommitVersion::new(2),
        "recovery restores the visible version from the WAL"
    );
}

/// A truncation that cannot delete the covered segment is the checkpoint's
/// health debt, not a close failure: the snapshot is attested, the segment
/// stays for a later pass, and the next open replays nothing.
#[test]
fn close_checkpoint_truncation_failure_is_health_debt_not_a_close_failure() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xeb);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-truncate-fault");
    backend.fail_delete();
    let wal_before = wal_objects(backend);

    let close = runtime
        .close()
        .expect("a failed truncation keeps the close clean");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    assert!(
        !runtime.current_recovery_health_for_test().is_healthy(),
        "the failed truncation is recorded as health debt: {:?}",
        runtime.current_recovery_health_for_test()
    );
    let wal_after = wal_objects(backend);
    assert!(
        wal_before.iter().all(|object| wal_after.contains(object)),
        "the undeletable segment stays: before={wal_before:?} after={wal_after:?}"
    );
    assert_eq!(snapshot_ids(backend), vec![1]);

    let (reopened, replayed) = reopen_counting_replay(initial, backend);
    assert_eq!(
        replayed, 0,
        "the attested snapshot covers the leftover segment"
    );
    assert!(row_is_present(&reopened, initial, b"close-truncate-fault"));
}

/// A close that fails AFTER its checkpoint completed (the final WAL sync)
/// retries; the retry sees nothing above the watermark the checkpoint moved
/// and publishes no second snapshot.
#[test]
fn close_retry_after_a_completed_checkpoint_publishes_no_second_snapshot() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xec);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-retry-nothing-new");
    // Sync calls during the close: the reclaim rotation seals the active
    // segment (1), then the WAL close syncs the fresh one (2).
    backend.fail_sync_on_call(backend.sync_calls() + 2);

    let error = runtime
        .close()
        .expect_err("the WAL close sync fails after the checkpoint");
    assert_eq!(runtime.state(), LifecycleState::Closing, "{error:?}");
    assert_eq!(snapshot_ids(backend), vec![1], "the checkpoint completed");

    let close = runtime.close().expect("the retry closes");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Skipped(CloseCheckpointSkip::NothingNew)
    );
    assert_eq!(snapshot_ids(backend), vec![1], "no second snapshot");
}

/// A snapshot published whose manifest re-point failed (the #3612 shape)
/// leaves an orphan at the id the close allocated; a retried close allocates
/// the next id, completes, and the superseded prune removes the orphan.
#[test]
fn close_retry_after_a_partial_publish_advances_the_snapshot_id() {
    let backend: &'static CheckpointTestBackend =
        crate::testkit::leak_static(CheckpointTestBackend::new());
    let initial = branch_id(0xed);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"close-retry-partial");
    // Manifest replaces during the checkpoint: the active-segment persist
    // (1), then the re-point after the snapshot publish (2).
    backend.fail_manifest_replacement_on_call(backend.manifest_replace_calls() + 2);
    backend.fail_sync_on_call(backend.sync_calls() + 2);

    let error = runtime
        .close()
        .expect_err("the WAL close sync fails after the partial checkpoint");
    assert_eq!(runtime.state(), LifecycleState::Closing, "{error:?}");
    assert_eq!(snapshot_ids(backend), vec![1], "the orphan snapshot landed");
    assert_eq!(
        DatabaseManifestService::new(backend)
            .load_required()
            .expect("database manifest")
            .snapshot_id(),
        None,
        "the manifest never attested it"
    );

    let close = runtime.close().expect("the retry closes");

    assert_eq!(close.status(), CloseOutcomeStatus::Complete);
    assert_eq!(
        close.checkpoint(),
        CloseCheckpointReport::Attempted(LifecycleCheckpointStatus::Completed)
    );
    let manifest = DatabaseManifestService::new(backend)
        .load_required()
        .expect("database manifest");
    assert_eq!(
        manifest.snapshot_id(),
        Some(2),
        "the retry allocated the next id"
    );
    assert_eq!(
        snapshot_ids(backend),
        vec![2],
        "the superseded prune removed the orphan"
    );
}
