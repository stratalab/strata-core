//! Fork redesign step 2 (#3475, #3915): the durable fork's failure and
//! recovery contract. A fork flushes its source and publishes the source's
//! manifest, then publishes its catalog, then the child's manifest; each
//! failure fails the fork and leaves no live child. A child a crash left without a
//! manifest is reattached at the next open, unless a checkpoint already
//! recorded it as holding a durable base: then the lost manifest is a fault.

use super::checkpoint::shared::{
    assemble_lossy_shell, assemble_shell, branch_id, durable_batch, generation_guard, open_runtime,
    physical_key, CheckpointTestBackend,
};
use super::*;
use crate::commit::{
    CommitBranchGeneration, CommitBranchGenerationGuard, CommitManualTimestampSource,
};
use crate::object::ObjectName;
use strata_core::{BranchId, CommitVersion};

type Runtime = LifecycleDurableLocalRuntime<'static, CommitManualTimestampSource>;

fn backend() -> &'static CheckpointTestBackend {
    crate::testkit::leak_static(CheckpointTestBackend::new())
}

fn commit(runtime: &mut Runtime, branch: BranchId, key: &'static [u8]) -> CommitVersion {
    runtime
        .execute_durable_commit(durable_batch(branch, key, b"value"), generation_guard())
        .expect("durable commit")
        .commit_version()
        .expect("a mutating commit has a version")
}

fn flush(runtime: &mut Runtime, branch: BranchId, seed: &str) {
    runtime
        .rotate_active_for_branch_for_maintenance(branch)
        .expect("rotate");
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                branch,
                None,
                FlushTableIdentitySeed::new(seed).expect("seed"),
                FlushTableObjectId::new(seed).expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("flush");
}

/// The production fork entry, at the source's latest version.
fn fork(
    runtime: &mut Runtime,
    source: BranchId,
    child: BranchId,
    generation: u64,
    version: CommitVersion,
) -> LifecycleResult<LifecycleBranchForkOutcome> {
    runtime.fork_at_retained_version(
        source,
        child,
        CommitBranchGeneration::new(generation).expect("generation"),
        version,
        CommitVersion::ZERO,
        None,
    )
}

fn reads(runtime: &Runtime, branch: BranchId, key: &'static [u8]) -> bool {
    runtime
        .read_view_for_branch(branch)
        .expect("read view")
        .latest(&physical_key(branch, key))
        .expect("latest read")
        .is_some()
}

fn reopen(initial: BranchId, backend: &'static CheckpointTestBackend) -> Runtime {
    let mut shell = assemble_shell(initial, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    shell.complete_recovery(&outcome).expect("open runtime")
}

fn table_manifest_object_if_any(
    backend: &CheckpointTestBackend,
    branch: BranchId,
) -> Option<ObjectName> {
    let component = format!("{branch}");
    backend
        .object_snapshot()
        .keys()
        .find(|name| {
            let name = name.as_str();
            name.contains(&component) && name.ends_with("manifest")
        })
        .cloned()
}

fn table_manifest_object(backend: &CheckpointTestBackend, branch: BranchId) -> ObjectName {
    table_manifest_object_if_any(backend, branch).expect("the branch's table manifest object")
}

/// The table objects `branch`'s durable table manifest names: its own tables
/// and its inherited layers' tables.
fn durable_table_objects(backend: &CheckpointTestBackend, branch: BranchId) -> Vec<ObjectName> {
    let manifest = crate::format::decode_table_manifest(
        &backend.object_snapshot()[&table_manifest_object(backend, branch)],
    )
    .expect("a table manifest");
    let inherited = manifest
        .inherited_layers()
        .iter()
        .flat_map(|layer| layer.levels().iter());
    manifest
        .levels()
        .iter()
        .chain(inherited)
        .flat_map(|level| level.tables().iter())
        .map(|table| table.object().clone())
        .collect()
}

/// The catalog names no such branch, not even a tombstone: a failed fork the
/// undo can remove is undone exactly, so the retry forks at the same
/// generation. One whose landed manifest cannot be removed deletes its child
/// instead (`assert_deleted_child`).
fn assert_no_child(runtime: &Runtime, child: BranchId, what: &str) {
    assert!(
        runtime.branch_catalog().lookup_descriptor(child).is_err(),
        "{what}: a failed fork leaves no child"
    );
}

/// #3951: the catalog holds the child's tombstone at `generation`.
fn assert_deleted_child(runtime: &Runtime, child: BranchId, generation: u64, what: &str) {
    let descriptor = runtime
        .branch_catalog()
        .lookup_descriptor(child)
        .unwrap_or_else(|_| panic!("{what}: the catalog names the child"));
    assert_eq!(
        descriptor.status(),
        LifecycleBranchStatus::Deleted,
        "{what}: the failed fork's child is deleted"
    );
    assert_eq!(descriptor.generation().get(), generation, "{what}");
}

fn has_table_manifest(backend: &CheckpointTestBackend, branch: BranchId) -> bool {
    table_manifest_object_if_any(backend, branch).is_some()
}

/// The next fork's child manifest lands and fails, and the undo's removal of
/// it fails too.
fn arm_a_child_manifest_that_stays(backend: &CheckpointTestBackend) {
    backend.land_then_fail_table_manifest_replacement_on_call(
        backend.table_manifest_replace_call_count() + 1,
    );
    backend.fail_delete_on_call(backend.delete_call_count() + 1);
}

/// A fork of a flushed `source` into a new `child` whose manifest stays.
fn fail_a_fork_whose_child_manifest_stays(
    runtime: &mut Runtime,
    backend: &CheckpointTestBackend,
    source: BranchId,
    child: BranchId,
) -> CommitVersion {
    let version = commit(runtime, source, b"source-row");
    flush(runtime, source, "source-flush");
    arm_a_child_manifest_that_stays(backend);
    fork(runtime, source, child, 1, version).expect_err("the child's manifest failed");
    assert!(has_table_manifest(backend, child), "the manifest stayed");
    version
}

fn inherited_layers(runtime: &Runtime, branch: BranchId) -> usize {
    runtime
        .branch_catalog()
        .branch_state(branch)
        .expect("branch state")
        .inherited_layers()
        .len()
}

/// The child's manifest publish is required: when it fails, the fork fails
/// and the child is gone from the catalog, in memory and on disk. Before, the
/// failure was health debt, and the child lived on with no manifest.
#[test]
fn test_a_fork_whose_child_manifest_fails_to_publish_fails_and_leaves_no_child() {
    let backend = backend();
    let initial = branch_id(0xc1);
    let child = branch_id(0xc2);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    // The source holds nothing to flush, so the fork's first table-manifest
    // publish is the child's.
    backend
        .fail_table_manifest_replacement_on_call(backend.table_manifest_replace_call_count() + 1);

    fork(&mut runtime, initial, child, 1, version).expect_err("the child's manifest failed");
    assert_no_child(&runtime, child, "in memory");
    runtime.close().expect("close");
    let mut runtime = reopen(initial, backend);
    assert_no_child(&runtime, child, "after a reopen");

    fork(&mut runtime, initial, child, 1, version).expect("the retry forks at the same generation");
    assert!(reads(&runtime, child, b"source-row"));
}

/// The fork publishes its source's manifest before its catalog, so every
/// table the child will reference is durable first. When that publish fails
/// the fork fails before the catalog names a child.
#[test]
fn test_a_fork_whose_sources_manifest_fails_to_publish_fails_and_leaves_no_child() {
    let backend = backend();
    let initial = branch_id(0xc3);
    let child = branch_id(0xc4);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"unflushed-row");
    backend
        .fail_table_manifest_replacement_on_call(backend.table_manifest_replace_call_count() + 1);

    fork(&mut runtime, initial, child, 1, version).expect_err("the source's manifest failed");
    assert_no_child(&runtime, child, "in memory");
    assert!(reads(&runtime, initial, b"unflushed-row"));

    fork(&mut runtime, initial, child, 1, version).expect("the retry publishes the source");
    assert!(reads(&runtime, child, b"unflushed-row"));
    assert_eq!(inherited_layers(&runtime, child), 1);
}

/// A fork into a reused branch id removes the dead generation's manifest
/// before its catalog publish: a crash after the catalog publish must find
/// no manifest rather than a stale one. When the removal fails the fork
/// fails. Before, the failure was health debt and the fork went on.
#[test]
fn test_a_fork_that_cannot_remove_a_stale_manifest_fails_and_leaves_no_child() {
    let backend = backend();
    let initial = branch_id(0xc5);
    let name = branch_id(0xc6);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    fork(&mut runtime, initial, name, 1, version).expect("generation 1");
    let manifest = table_manifest_object(backend, name);
    let bytes = backend.object_snapshot()[&manifest].clone();
    runtime
        .delete_branch(
            name,
            CommitBranchGenerationGuard::exact(CommitBranchGeneration::new(1).expect("g1")),
            None,
        )
        .expect("delete generation 1");
    // The delete removes its manifest; a delete that failed to would leave it.
    backend.replace_object_bytes(&manifest, bytes);
    backend.fail_delete_on_call(backend.delete_call_count() + 1);

    fork(&mut runtime, initial, name, 2, version).expect_err("the stale manifest stays");
    assert_eq!(
        runtime
            .branch_catalog()
            .lookup_descriptor(name)
            .expect("the dead generation's record")
            .generation()
            .get(),
        1,
        "a failed fork leaves the dead generation's record as it was"
    );

    fork(&mut runtime, initial, name, 2, version).expect("the retry removes the stale manifest");
    assert!(reads(&runtime, name, b"source-row"));
}

/// The fork removes a dead generation's manifest only once it has validated
/// in memory. A fork it refuses there, at a version below its floor for one,
/// leaves that manifest as it was: while the delete's tombstone may not be
/// durable, it is the dead generation's only record of its tables.
#[test]
fn test_a_fork_refused_in_memory_leaves_a_dead_generations_manifest() {
    let backend = backend();
    let initial = branch_id(0xdb);
    let name = branch_id(0xdc);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    fork(&mut runtime, initial, name, 1, version).expect("generation 1");
    let manifest = table_manifest_object(backend, name);
    let bytes = backend.object_snapshot()[&manifest].clone();
    runtime
        .delete_branch(
            name,
            CommitBranchGenerationGuard::exact(CommitBranchGeneration::new(1).expect("g1")),
            None,
        )
        .expect("delete generation 1");
    // The delete removes its manifest; a delete that failed to would leave it.
    backend.replace_object_bytes(&manifest, bytes.clone());

    let error = runtime
        .fork_at_retained_version(
            initial,
            name,
            CommitBranchGeneration::new(2).expect("g2"),
            version,
            CommitVersion::new(version.as_u64() + 1),
            None,
        )
        .expect_err("a fork below its floor is refused");
    assert!(
        matches!(error, LifecycleError::BranchHistoryUnavailable { .. }),
        "{error:?}"
    );
    assert_eq!(
        backend.object_snapshot().get(&manifest),
        Some(&bytes),
        "the refused fork leaves the dead generation's manifest"
    );
}

/// The branch catalog is the fork's second publish. When it fails, the fork
/// fails and drops the child from the in-memory catalog too, so the session
/// and the next open agree that no child exists.
#[test]
fn test_a_fork_whose_catalog_fails_to_publish_fails_and_leaves_no_child() {
    let backend = backend();
    let initial = branch_id(0xcb);
    let child = branch_id(0xcc);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    backend
        .fail_branch_catalog_replacement_on_call(backend.branch_catalog_replace_call_count() + 1);

    let error = fork(&mut runtime, initial, child, 1, version).expect_err("the catalog failed");
    assert!(
        matches!(
            error,
            LifecycleError::LowerLayer {
                layer: crate::lifecycle::LifecycleLowerLayer::Service,
                ..
            }
        ),
        "{error:?}"
    );
    assert_no_child(&runtime, child, "in memory");
    runtime.close().expect("close");
    let mut runtime = reopen(initial, backend);
    assert_no_child(&runtime, child, "after a reopen");

    fork(&mut runtime, initial, child, 1, version).expect("the retry forks at the same generation");
    assert!(reads(&runtime, child, b"source-row"));
}

/// A failed publish can still land: a rename whose directory sync failed
/// reports failure with the bytes in place. When the child's manifest lands
/// and its publish fails, the fork removes it before it drops the child from
/// the catalog. Left behind, it would name a branch the catalog does not, and
/// every later open would refuse it.
#[test]
fn test_a_fork_whose_child_manifest_lands_but_fails_leaves_no_manifest_behind() {
    let backend = backend();
    let initial = branch_id(0xd3);
    let child = branch_id(0xd4);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    backend.land_then_fail_table_manifest_replacement_on_call(
        backend.table_manifest_replace_call_count() + 1,
    );

    fork(&mut runtime, initial, child, 1, version).expect_err("the child's manifest failed");
    assert_no_child(&runtime, child, "in memory");
    assert!(runtime.current_recovery_health().is_healthy());
    runtime.close().expect("close");
    let mut runtime = reopen(initial, backend);
    assert_no_child(&runtime, child, "after a reopen");

    fork(&mut runtime, initial, child, 1, version).expect("the retry forks at the same generation");
    assert!(reads(&runtime, child, b"source-row"));
}

/// #3951: the same landed manifest, but its removal fails too. The fork
/// deletes the child rather than keep a live one whose manifest may not be
/// durable: the generation is spent, and the next open removes the deleted
/// branch's manifest. Before, the fork kept the child live, writable, over
/// that manifest.
#[test]
fn test_a_fork_whose_landed_child_manifest_cannot_be_removed_deletes_the_child() {
    let backend = backend();
    let initial = branch_id(0xd5);
    let child = branch_id(0xd6);
    let mut runtime = open_runtime(initial, backend);
    let version = fail_a_fork_whose_child_manifest_stays(&mut runtime, backend, initial, child);

    assert_deleted_child(&runtime, child, 1, "in memory");
    assert!(runtime.current_recovery_health().is_healthy());
    let error = fork(&mut runtime, initial, child, 1, version)
        .expect_err("the failed fork's generation is spent");
    assert_eq!(
        error.code(),
        "failed_precondition.lifecycle.branch_generation"
    );
    runtime.close().expect("close");

    let mut runtime = reopen(initial, backend);
    assert_deleted_child(&runtime, child, 1, "after a reopen");
    assert!(
        !has_table_manifest(backend, child),
        "the open removes the deleted branch's manifest"
    );
    fork(&mut runtime, initial, child, 2, version).expect("the retry forks at the next generation");
    assert!(reads(&runtime, child, b"source-row"));
}

/// #3951: a checkpoint after that fork does not record the deleted child as
/// holding a durable base, so a crash that drops the manifest that stayed
/// leaves nothing for the open to refuse. Before, the child was live, the
/// checkpoint recorded its base, and strict recovery refused the open.
#[test]
fn test_a_failed_forks_child_is_not_a_checkpointed_base_when_its_manifest_is_lost() {
    let backend = backend();
    let initial = branch_id(0xe0);
    let child = branch_id(0xe1);
    let mut runtime = open_runtime(initial, backend);
    fail_a_fork_whose_child_manifest_stays(&mut runtime, backend, initial, child);
    commit(&mut runtime, initial, b"later-row");
    runtime.close().expect("close checkpoints");
    backend.remove_object(&table_manifest_object(backend, child));

    let runtime = reopen(initial, backend);
    assert!(runtime.open_outcome().recovery_health().is_healthy());
    assert_deleted_child(&runtime, child, 1, "after a reopen");
    assert!(reads(&runtime, initial, b"source-row"));
    assert!(reads(&runtime, initial, b"later-row"));
}

/// #3951: the same fork, and the delete's catalog publish fails too. The
/// durable catalog still names the child live over the manifest that stayed,
/// so the fork records health debt, which stops pruning: the next open
/// recovers the child from that manifest, over source tables the session
/// kept. The engine never recorded the child (#3946).
#[test]
fn test_a_failed_fork_whose_child_cannot_be_durably_deleted_records_debt() {
    let backend = backend();
    let initial = branch_id(0xe2);
    let child = branch_id(0xe3);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    arm_a_child_manifest_that_stays(backend);
    // The fork's own catalog publish lands; the delete's fails.
    backend
        .fail_branch_catalog_replacement_on_call(backend.branch_catalog_replace_call_count() + 2);

    fork(&mut runtime, initial, child, 1, version).expect_err("the child's manifest failed");
    assert_deleted_child(&runtime, child, 1, "in memory");
    assert!(!runtime.current_recovery_health().is_healthy());
    runtime.close().expect("close");
    let runtime = reopen(initial, backend);
    assert!(
        reads(&runtime, child, b"source-row"),
        "the open recovers the child the disk still names"
    );
}

/// #3951: the fork deletes its child at the fork's `created_at`, so an open
/// that replays an earlier generation's commits from the WAL tail finds them
/// at or below the tombstone's `deleted_at` and accepts them. A tombstone
/// without one would refuse them as a resurrection, and the open would fail.
#[test]
fn test_a_failed_reforks_deleted_child_keeps_its_earlier_generations_wal_replayable() {
    let generation = |n| CommitBranchGeneration::new(n).expect("generation");
    let backend = backend();
    let initial = branch_id(0xe4);
    let child = branch_id(0xe5);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    fork(&mut runtime, initial, child, 1, version).expect("fork");
    let child_version = commit(&mut runtime, child, b"child-row");
    runtime
        .delete_branch(
            child,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(child_version),
        )
        .expect("delete");
    arm_a_child_manifest_that_stays(backend);
    runtime
        .fork_at_retained_version(
            initial,
            child,
            generation(2),
            version,
            CommitVersion::ZERO,
            Some(child_version),
        )
        .expect_err("the child's manifest failed");
    assert_deleted_child(&runtime, child, 2, "in memory");
    // A crash: the child's commit is in the WAL tail only.
    drop(runtime);

    let runtime = reopen(initial, backend);
    assert_deleted_child(&runtime, child, 2, "after a reopen");
    assert!(reads(&runtime, initial, b"source-row"));
}

/// When the catalog lands and its publish fails, the fork republishes the
/// catalog without the child, so a fork the caller saw fail does not reappear
/// at the next open. Before, the in-memory undo left the disk naming a child
/// the session did not know, and the next open reattached it over source
/// tables the session was free to prune.
#[test]
fn test_a_fork_whose_catalog_lands_but_fails_leaves_no_child_after_a_reopen() {
    let backend = backend();
    let initial = branch_id(0xd7);
    let child = branch_id(0xd8);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    backend.land_then_fail_branch_catalog_replacement_on_call(
        backend.branch_catalog_replace_call_count() + 1,
    );

    fork(&mut runtime, initial, child, 1, version).expect_err("the catalog failed");
    assert_no_child(&runtime, child, "in memory");
    assert!(runtime.current_recovery_health().is_healthy());
    runtime.close().expect("close");
    let mut runtime = reopen(initial, backend);
    assert_no_child(&runtime, child, "after a reopen");

    fork(&mut runtime, initial, child, 1, version).expect("the retry forks at the same generation");
    assert!(reads(&runtime, child, b"source-row"));
}

/// The landed catalog again, and the republish that would drop the child
/// fails too. The disk still names the child, so the fork records health
/// debt: pruning stops, and the next open reattaches the child over source
/// tables the session kept.
#[test]
fn test_a_fork_whose_landed_catalog_cannot_be_republished_records_debt() {
    let backend = backend();
    let initial = branch_id(0xd9);
    let child = branch_id(0xda);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    let next = backend.branch_catalog_replace_call_count() + 1;
    backend.land_then_fail_branch_catalog_replacement_on_call(next);
    backend.fail_branch_catalog_replacement_on_call(next + 1);

    fork(&mut runtime, initial, child, 1, version).expect_err("the catalog failed");
    assert_no_child(&runtime, child, "in memory");
    assert!(!runtime.current_recovery_health().is_healthy());
    runtime.close().expect("close");
    let runtime = reopen(initial, backend);
    assert!(
        reads(&runtime, child, b"source-row"),
        "the next open reattaches the child"
    );
    assert_eq!(inherited_layers(&runtime, child), 1);
}

/// A table the source flushed whose manifest publish failed is manifest debt
/// (#3741). The fork publishes the source's manifest before its catalog, so
/// every table the child's manifest names is one its source's durable
/// manifest lists.
#[test]
fn test_a_fork_publishes_its_sources_manifest_debt_before_the_child_names_it() {
    let backend = backend();
    let initial = branch_id(0xcd);
    let child = branch_id(0xce);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"indebted-row");
    runtime
        .rotate_active_for_branch_for_maintenance(initial)
        .expect("rotate");
    backend
        .fail_table_manifest_replacement_on_call(backend.table_manifest_replace_call_count() + 1);
    runtime
        .flush_frozen(
            &FlushFrozenRequest::new(
                initial,
                None,
                FlushTableIdentitySeed::new("indebted").expect("seed"),
                FlushTableObjectId::new("indebted").expect("object id"),
            )
            .expect("flush request"),
        )
        .expect("the flush installs despite the failed manifest publish");

    fork(&mut runtime, initial, child, 1, version).expect("fork");
    let child_tables = durable_table_objects(backend, child);
    assert_eq!(
        child_tables.len(),
        1,
        "the child references the flushed table"
    );
    assert_eq!(
        durable_table_objects(backend, initial),
        child_tables,
        "the source's durable manifest lists the table the child names"
    );
    runtime.close().expect("close");
    let runtime = reopen(initial, backend);
    assert!(reads(&runtime, child, b"indebted-row"));
}

/// R2: once a checkpoint records a layered child as holding a durable base,
/// a lost manifest is a recorded fault, not a silent reattach: the source may
/// have changed since the fork, so its tables no longer prove the child's.
/// Strict recovery refuses the open.
#[test]
fn test_a_layered_child_whose_manifest_is_lost_after_a_checkpoint_is_a_missing_base() {
    let backend = backend();
    let initial = branch_id(0xc7);
    let child = branch_id(0xc8);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    fork(&mut runtime, initial, child, 1, version).expect("fork");
    assert_eq!(inherited_layers(&runtime, child), 1);
    runtime
        .close()
        .expect("close: the checkpoint records the child's base");
    backend.remove_object(&table_manifest_object(backend, child));

    let mut shell = assemble_shell(initial, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    let error = shell
        .complete_recovery(&outcome)
        .expect_err("a recorded base whose manifest is gone is not reattached");
    assert_eq!(error.code(), "corruption.lifecycle.recovery");

    // An open that allows the loss names the fault, and does not reattach.
    let mut shell = assemble_lossy_shell(initial, backend).expect("lossy shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    let reopened = shell.complete_recovery(&outcome).expect("lossy open");
    let health = reopened.open_outcome().recovery_health();
    assert!(
        health.faults().iter().any(|fault| fault.kind()
            == crate::lifecycle::RecoveryFaultKind::MissingTableManifestBase
            && fault.affected_branch() == Some(child)),
        "the lost manifest is the child's missing base: {health:?}"
    );
    assert_eq!(inherited_layers(&reopened, child), 0, "not reattached");
}

/// The open reattaches a child the catalog names without a manifest on the
/// strength of the catalog it read, which may be visible but not durable. So
/// it publishes the child's manifest only after it re-publishes that catalog
/// durably: a manifest over a catalog that then reverted would name a branch
/// the catalog does not. An open whose re-publish fails publishes nothing and
/// fails; the next one reattaches the child.
#[test]
fn test_an_open_publishes_a_reattached_childs_manifest_only_over_a_durable_catalog() {
    let backend = backend();
    let initial = branch_id(0xdd);
    let child = branch_id(0xde);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    fork(&mut runtime, initial, child, 1, version).expect("fork");
    let child_manifest = table_manifest_object(backend, child);
    drop(runtime); // A crash: no close, no checkpoint.
    backend.remove_object(&child_manifest);
    backend
        .fail_branch_catalog_replacement_on_call(backend.branch_catalog_replace_call_count() + 1);

    let mut shell = assemble_shell(initial, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    assert!(
        shell.complete_recovery(&outcome).is_err(),
        "the catalog re-publish failed, so the open fails"
    );
    assert!(
        !backend.object_snapshot().contains_key(&child_manifest),
        "no manifest is published over a catalog not known durable"
    );

    let runtime = reopen(initial, backend);
    assert!(reads(&runtime, child, b"source-row"));
    assert_eq!(inherited_layers(&runtime, child), 1, "reattached");
    assert!(backend.object_snapshot().contains_key(&child_manifest));
}

/// A reattached child's manifest publish that fails fails the open rather
/// than leave the child holding layers no manifest records; the next open
/// reattaches it again.
#[test]
fn test_an_open_whose_reattached_manifest_fails_to_publish_fails() {
    let backend = backend();
    let initial = branch_id(0xdf);
    let child = branch_id(0xe0);
    let mut runtime = open_runtime(initial, backend);
    let version = commit(&mut runtime, initial, b"source-row");
    flush(&mut runtime, initial, "source-flush");
    fork(&mut runtime, initial, child, 1, version).expect("fork");
    let child_manifest = table_manifest_object(backend, child);
    drop(runtime); // A crash: no close, no checkpoint.
    backend.remove_object(&child_manifest);
    backend
        .fail_table_manifest_replacement_on_call(backend.table_manifest_replace_call_count() + 1);

    let mut shell = assemble_shell(initial, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    assert!(
        shell.complete_recovery(&outcome).is_err(),
        "the reattached child's manifest did not publish, so the open fails"
    );
    assert!(!backend.object_snapshot().contains_key(&child_manifest));

    let runtime = reopen(initial, backend);
    assert!(reads(&runtime, child, b"source-row"));
    assert_eq!(inherited_layers(&runtime, child), 1, "reattached");
    assert!(backend.object_snapshot().contains_key(&child_manifest));
}

/// Forks a chain from `root` to the depth limit, each link committing a row
/// of its own, and returns the deepest: a fork of it would pass the limit.
fn grow_a_chain_to_the_depth_limit(runtime: &mut Runtime, root: BranchId) -> BranchId {
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let mut source = root;
    for step in 0..limit {
        let link = branch_id(0xd0 + u8::try_from(step).expect("a small depth limit"));
        let version = runtime.visible_version();
        fork(runtime, source, link, 1, version).expect("a chain fork");
        commit(runtime, link, b"link-row");
        source = link;
    }
    assert_eq!(inherited_layers(runtime, source), limit);
    source
}

/// #3917: a fork past the depth limit materializes its source's deepest
/// layer, the root's, whose rows the child then references as the source's
/// own tables. When the materialization's own manifest publish fails (health
/// debt for a background one), the fork publishes the source's manifest again
/// at once, before its catalog, so those tables are durable first; the child
/// reads the whole chain, across a crash too. Direction control: without the
/// failure the fork publishes two manifests, the source's and the child's
/// (`test_a_fork_that_materializes_its_source_queues_the_reclaim`).
#[test]
fn test_a_fork_pays_its_sources_materialization_manifest_debt_before_its_catalog() {
    let backend = backend();
    let initial = branch_id(0xc9);
    let child = branch_id(0xca);
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"root-row");
    let source = grow_a_chain_to_the_depth_limit(&mut runtime, initial);
    flush(&mut runtime, source, "deepest-flush");
    let version = runtime.visible_version();
    // The source holds nothing to flush, so the fork's first table-manifest
    // publish is its materialization's.
    let first_publish = backend.table_manifest_replace_call_count() + 1;
    backend.fail_table_manifest_replacement_on_call(first_publish);

    fork(&mut runtime, source, child, 1, version).expect("the fork pays the debt");
    assert_eq!(
        backend.table_manifest_replace_call_count(),
        first_publish + 2,
        "the failed publish, the source's again, then the child's"
    );
    assert_eq!(inherited_layers(&runtime, source), limit - 1);
    assert!(
        runtime
            .branch_catalog()
            .branch_state(source)
            .expect("source")
            .inherited_layers()
            .iter()
            .all(|layer| layer.source_branch_id() != initial),
        "the deepest layer, the root's, is the one materialized"
    );
    assert_eq!(inherited_layers(&runtime, child), limit);
    let source_tables = durable_table_objects(backend, source);
    let materialized: Vec<ObjectName> = durable_table_objects(backend, child)
        .into_iter()
        .filter(|table| table.as_str().contains("fork-materialization"))
        .collect();
    assert!(!materialized.is_empty(), "the child references them");
    assert!(
        materialized
            .iter()
            .all(|table| source_tables.contains(table)),
        "the source's manifest names every materialized table the child does"
    );

    drop(runtime); // A crash: no close, no checkpoint.

    let runtime = reopen(initial, backend);
    assert_eq!(inherited_layers(&runtime, child), limit);
    assert!(reads(&runtime, child, b"root-row"));
    assert!(reads(&runtime, child, b"link-row"));
}

/// #3917: the fork materializes its source until the chain fits, and fails
/// rather than loop when a materialization leaves the chain as long.
#[test]
fn test_a_fork_requires_its_sources_materialization_to_retire_a_layer() {
    for (before, after, retired) in [(3, 2, true), (3, 3, false), (3, 4, false), (1, 0, true)] {
        let result = crate::lifecycle::require_fork_source_layer_materialized(before, after);
        assert_eq!(result.is_ok(), retired, "{before} -> {after}");
        if let Err(error) = result {
            assert!(
                matches!(error, LifecycleError::MaintenanceTaskFailed { .. }),
                "{error:?}"
            );
        }
    }
}

/// Runs every queued retention task; `true` when there was one.
fn drain_retention(runtime: &mut Runtime) -> bool {
    let mut ran = false;
    while runtime
        .run_next_retention_maintenance()
        .expect("run retention")
        .is_some()
    {
        ran = true;
    }
    ran
}

/// #3917: a background materialization of the source, built off the lock,
/// installs over the layer it read. A fork past the depth limit in the
/// meantime refuses as busy (the storage API waits it out) and materializes
/// nothing, rather than retire that layer itself and waste the build. Once
/// the build installs, the chain fits and the fork lands.
#[test]
fn test_a_fork_refuses_while_its_sources_materialization_builds_off_the_lock() {
    let backend = backend();
    let initial = branch_id(0xcb);
    let child = branch_id(0xcc);
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"root-row");
    let source = grow_a_chain_to_the_depth_limit(&mut runtime, initial);
    flush(&mut runtime, source, "deepest-flush");
    runtime
        .enqueue_maintenance(MaintenanceTaskRequest::materialization_layer(
            source,
            limit - 1,
        ))
        .expect("enqueue the materialization");
    let step = runtime
        .start_next_background_table_rewrite_maintenance()
        .expect("start the materialization")
        .expect("a materialization step");
    let DurableBackgroundMaintenanceStep::Build(pending) = step else {
        panic!("the materialization must start as a background build");
    };

    let version = runtime.visible_version();
    let error = fork(&mut runtime, source, child, 1, version).expect_err("the fork is busy");
    assert!(
        matches!(
            error,
            LifecycleError::BranchBusyOffLock { branch_id, reason }
                if branch_id == source
                    && reason == crate::lifecycle::BRANCH_MATERIALIZATION_BUILDING
        ),
        "{error:?}"
    );
    assert_no_child(&runtime, child, "while the build runs");
    assert_eq!(
        inherited_layers(&runtime, source),
        limit,
        "the fork materialized nothing"
    );

    let built = pending.build().expect("build the materialization");
    match runtime.begin_publish_phase(built).expect("begin publish") {
        PreparedPublishStep::OffLock(prepared) => {
            let (prepared, write_result) = prepared.persist_off_lock();
            runtime
                .finish_publish_phase(prepared, write_result)
                .expect("finish publish");
        }
        PreparedPublishStep::Done(result) => {
            result.expect("publish done");
        }
    }
    assert_eq!(
        inherited_layers(&runtime, source),
        limit - 1,
        "the build retired its layer"
    );
    let version = runtime.visible_version();
    fork(&mut runtime, source, child, 1, version).expect("the fork lands");
    assert_eq!(inherited_layers(&runtime, child), limit);
    assert!(reads(&runtime, child, b"root-row"));
}

/// #3917: a `Materialize` queued on the layer a fork then materializes finds
/// its layer gone when it starts, and is canceled rather than run: its layer
/// is already materialized, and once compaction merges the fork's tables it
/// could not even recognize them as its own, and would fail.
#[test]
fn test_a_queued_materialization_of_a_layer_a_fork_materialized_is_canceled() {
    let backend = backend();
    let initial = branch_id(0xcd);
    let child = branch_id(0xce);
    let limit = crate::branch::config::BranchRuntimeConfig::default().max_inherited_layers();
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"root-row");
    let source = grow_a_chain_to_the_depth_limit(&mut runtime, initial);
    flush(&mut runtime, source, "deepest-flush");
    runtime
        .enqueue_maintenance(MaintenanceTaskRequest::materialization_layer(
            source,
            limit - 1,
        ))
        .expect("enqueue the materialization");

    let version = runtime.visible_version();
    fork(&mut runtime, source, child, 1, version).expect("a queued task does not hold the fork");
    assert_eq!(inherited_layers(&runtime, source), limit - 1);
    let step = runtime
        .start_next_background_table_rewrite_maintenance()
        .expect("start the queued materialization")
        .expect("a materialization step");
    let DurableBackgroundMaintenanceStep::Completed(outcome) = step else {
        panic!("the queued materialization must end as it starts");
    };
    assert_eq!(outcome.status(), MaintenanceOutcomeStatus::Canceled);
}

/// #3917: the fork's materialization replaces its source's deepest layer, so
/// the tables only that layer referenced may now be unreachable. Like a
/// `Materialize` task, it records the replaced tables as reclaim debt and
/// queues the table-object mark. It publishes two manifests: the
/// materialization's, of the source, and the child's.
#[test]
fn test_a_fork_that_materializes_its_source_queues_the_reclaim() {
    let backend = backend();
    let initial = branch_id(0xcf);
    let child = branch_id(0xbf);
    let mut runtime = open_runtime(initial, backend);
    commit(&mut runtime, initial, b"root-row");
    let source = grow_a_chain_to_the_depth_limit(&mut runtime, initial);
    flush(&mut runtime, source, "deepest-flush");
    // Rationale: the growth's publishes queued retention of their own.
    let _ = drain_retention(&mut runtime);
    let debt_before = runtime.suspected_debt_objects();
    let publishes_before = backend.table_manifest_replace_call_count();

    let version = runtime.visible_version();
    fork(&mut runtime, source, child, 1, version).expect("fork");
    assert_eq!(
        backend.table_manifest_replace_call_count(),
        publishes_before + 2,
        "the source's manifest once, then the child's"
    );
    assert!(
        runtime.suspected_debt_objects() > debt_before,
        "the replaced layer's tables are reclaim debt"
    );
    assert!(drain_retention(&mut runtime), "the fork queued the mark");
}

/// #3913: the durable table-rewrite picker ranks a queued materialization
/// (an inherited layer has no pressure score) below a scored compaction. The
/// materialization is queued first, so only the ranking runs the compaction
/// first. The cache runtime's twin is in the compaction tests.
#[test]
fn test_a_durable_queued_materialization_runs_after_a_scored_compaction() {
    let backend = backend();
    let source = branch_id(0xd0);
    let child = branch_id(0xd1);
    let mut runtime = open_runtime(source, backend);
    commit(&mut runtime, source, b"root-row");
    let version = runtime.visible_version();
    fork(&mut runtime, source, child, 1, version).expect("fork");
    for (index, key) in [b"child-0", b"child-1", b"child-2", b"child-3"]
        .into_iter()
        .enumerate()
    {
        commit(&mut runtime, child, key);
        flush(&mut runtime, child, &format!("child-l0-{index}"));
    }
    assert_eq!(inherited_layers(&runtime, child), 1);
    assert_eq!(
        runtime.maintenance_status().pending_tasks(),
        0,
        "nothing is queued before the two tasks under test"
    );

    let materialization = runtime
        .enqueue_maintenance(MaintenanceTaskRequest::materialization_layer(child, 0))
        .expect("enqueue materialization");
    let compaction = runtime
        .enqueue_maintenance(MaintenanceTaskRequest::compaction(child, 0))
        .expect("enqueue compaction");

    let first = runtime
        .run_next_table_rewrite_maintenance()
        .expect("run table rewrite")
        .expect("rewrite outcome");
    assert_eq!(first.task_id(), Some(compaction.task_id()));
    assert_eq!(first.task_kind(), MaintenanceTaskKind::Compaction);
    assert_eq!(first.status(), MaintenanceOutcomeStatus::Completed);
    assert_eq!(inherited_layers(&runtime, child), 1);

    let second = runtime
        .run_next_table_rewrite_maintenance()
        .expect("run table rewrite")
        .expect("rewrite outcome");
    assert_eq!(second.task_id(), Some(materialization.task_id()));
    assert_eq!(second.task_kind(), MaintenanceTaskKind::Materialization);
    assert_eq!(second.status(), MaintenanceOutcomeStatus::Completed);
    assert_eq!(inherited_layers(&runtime, child), 0);
    assert!(reads(&runtime, child, b"root-row"));
}

/// After a durable compaction completes, the runtime re-scores every branch
/// and queues the highest-scored rewrite still owed. Both branches owe an L0
/// compaction; scheduling queues one, and only the completed compaction's
/// resubmit queues the other.
#[test]
fn test_a_durable_compaction_resubmits_the_rewrite_another_branch_still_owes() {
    let backend = backend();
    let source = branch_id(0xd2);
    let child = branch_id(0xd3);
    let mut runtime = open_runtime(source, backend);
    for (index, key) in [b"source-0", b"source-1", b"source-2", b"source-3"]
        .into_iter()
        .enumerate()
    {
        commit(&mut runtime, source, key);
        flush(&mut runtime, source, &format!("source-l0-{index}"));
    }
    let version = runtime.visible_version();
    fork(&mut runtime, source, child, 1, version).expect("fork");
    for (index, key) in [b"child-0", b"child-1", b"child-2", b"child-3"]
        .into_iter()
        .enumerate()
    {
        commit(&mut runtime, child, key);
        flush(&mut runtime, child, &format!("child-l0-{index}"));
    }
    let level_zero = |runtime: &Runtime, branch: BranchId| {
        runtime
            .branch_catalog()
            .branch_state(branch)
            .expect("branch state")
            .owned_levels()[0]
            .len()
    };
    assert_eq!(level_zero(&runtime, source), 4);
    assert_eq!(level_zero(&runtime, child), 4);
    assert_eq!(
        runtime.pending_maintenance_kinds_for_test(),
        vec![MaintenanceTaskKind::Compaction],
        "scheduling queued one branch's compaction"
    );

    let first = runtime
        .run_next_table_rewrite_maintenance()
        .expect("run table rewrite")
        .expect("rewrite outcome");
    assert_eq!(first.task_kind(), MaintenanceTaskKind::Compaction);
    assert_eq!(first.status(), MaintenanceOutcomeStatus::Completed);
    assert_eq!(
        level_zero(&runtime, source) + level_zero(&runtime, child),
        4,
        "one branch's L0 was compacted"
    );
    // It also queued the table-GC mark (retention), which is not under test.
    assert_eq!(
        runtime
            .pending_maintenance_kinds_for_test()
            .into_iter()
            .filter(|kind| *kind == MaintenanceTaskKind::Compaction)
            .count(),
        1,
        "the completed compaction queued the other branch's"
    );

    let second = runtime
        .run_next_table_rewrite_maintenance()
        .expect("run table rewrite")
        .expect("the resubmitted compaction");
    assert_eq!(second.task_kind(), MaintenanceTaskKind::Compaction);
    assert_eq!(second.status(), MaintenanceOutcomeStatus::Completed);
    assert_eq!(level_zero(&runtime, source), 0);
    assert_eq!(level_zero(&runtime, child), 0);
}
