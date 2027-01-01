//! Fork redesign step 2 (#3475, #3915): a fork flushes its source and shares
//! its tables. Every fork is a chain of references to sealed tables: the
//! source's unflushed rows are flushed into its own tables first, so no fork
//! copies a row or writes a table of its own, in the durable runtime or in
//! cache mode. The child's table manifest is published before the fork
//! returns, and a child the open finds without one is reattached to its
//! source's tables from its catalog record.

use super::*;

fn engine_space() -> StorageSpaceId {
    StorageSpaceId::new(vec![0x20]).expect("engine storage space")
}

fn put_at(runtime: &mut StorageRuntime<'_>, branch_id: BranchId, key: &[u8], timestamp: u64) {
    let batch = CommitBatch::new(
        branch_id,
        vec![CommitMutation::Put {
            storage_space: engine_space(),
            key: StorageKey::new(key.to_vec()).expect("key"),
            value: StorageValue::new(key.to_vec()),
            ttl: None,
        }],
        CommitOptions::default(),
    )
    .expect("put batch");
    runtime
        .commit_for_test(&batch, Timestamp::from_micros(timestamp))
        .expect("commit");
}

fn reads_its_own_key(runtime: &StorageRuntime<'_>, branch_id: BranchId, key: &[u8]) -> bool {
    runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            StorageKey::new(key.to_vec()).expect("key"),
            ReadBound::Latest,
        ))
        .expect("read")
        .row()
        .and_then(|row| row.value().map(|value| value.as_bytes().to_vec()))
        .is_some_and(|value| value == key)
}

fn fork(runtime: &mut StorageRuntime<'_>, child: BranchId, source: BranchId) {
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkCurrent { source },
            Some(BranchGeneration::new(1)),
        ))
        .expect("fork");
}

fn layout(
    runtime: &StorageRuntime<'_>,
    branch_id: BranchId,
) -> crate::branch::facts::BranchSourceLayout {
    runtime
        .branch_source_layout_for_test(branch_id)
        .expect("branch layout")
}

/// The child references its sources' tables and holds nothing of its own.
fn assert_shares_without_copying(
    runtime: &StorageRuntime<'_>,
    child: BranchId,
    expected_layers: usize,
    what: &str,
) {
    let child_layout = layout(runtime, child);
    assert_eq!(
        child_layout.inherited_layers(),
        expected_layers,
        "{what}: the child references its sources' tables: {child_layout:?}"
    );
    assert_eq!(
        (
            child_layout.owned_total_tables(),
            child_layout.active_rows(),
            child_layout.frozen_rows()
        ),
        (0, 0, 0),
        "{what}: the child copies no row and owns no table: {child_layout:?}"
    );
}

/// The source's unflushed rows were flushed into its own tables.
fn assert_flushed(runtime: &StorageRuntime<'_>, source: BranchId, what: &str) {
    let source_layout = layout(runtime, source);
    assert_eq!(
        (source_layout.active_rows(), source_layout.frozen_rows()),
        (0, 0),
        "{what}: the fork flushed its source: {source_layout:?}"
    );
}

#[cfg(feature = "localfs")]
fn open_durable(backend: &StorageBackend) -> StorageRuntime<'_> {
    StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                crate::api::StorageMaintenanceSchedulingPolicy::DeterministicInline,
            ),
        backend,
    )
    .expect("durable open")
    .into_runtime()
}

#[cfg(feature = "localfs")]
fn table_manifest_path(root: &std::path::Path, branch_id: BranchId) -> PathBuf {
    root.join(format!("tables/{branch_id}/manifest.object@"))
}

/// Every object under `root` whose name says a fork wrote it for `child`
/// (`fork-{child}-g…`, the per-child tables of #2527 and #3795).
#[cfg(feature = "localfs")]
fn fork_written_objects(root: &std::path::Path, child: BranchId) -> Vec<String> {
    fn walk(dir: &std::path::Path, marker: &str, found: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, marker, found);
            } else if entry.file_name().to_string_lossy().contains(marker) {
                found.push(path.display().to_string());
            }
        }
    }
    let marker = format!("fork-{child}");
    let mut found = Vec::new();
    walk(root, &marker, &mut found);
    found
}

/// A durable fork of a source that holds only unflushed rows flushes the
/// source, publishes its manifest, and references the table the flush
/// wrote. Before, the fork built a table of the source's unflushed rows
/// for the child alone (#2527), or copied every row (#3795).
#[cfg(feature = "localfs")]
#[test]
fn test_a_durable_fork_flushes_its_source_and_shares_every_row() {
    let root = temp_dir_for_api_test("fork-flushes-its-source");
    let backend = StorageBackend::local_fs(root.clone());
    let source = StorageRuntime::default_branch_id_for_test();
    let child = BranchId::from_bytes([0xa1; BranchId::BYTE_LEN]);
    {
        let mut runtime = open_durable(&backend);
        put_at(&mut runtime, source, b"before-fork", 10);
        fork(&mut runtime, child, source);
        assert_flushed(&runtime, source, "durable");
        assert_shares_without_copying(&runtime, child, 1, "durable");
        assert!(
            table_manifest_path(&root, source).is_file(),
            "the fork published its source's manifest"
        );
        assert!(
            table_manifest_path(&root, child).is_file(),
            "the fork published its child's manifest"
        );
        assert_eq!(fork_written_objects(&root, child), Vec::<String>::new());
        assert!(reads_its_own_key(&runtime, child, b"before-fork"));
        // A crash: no close, no checkpoint.
    }
    let runtime = open_durable(&backend);
    assert_shares_without_copying(&runtime, child, 1, "after a crash");
    assert!(reads_its_own_key(&runtime, child, b"before-fork"));
    assert!(reads_its_own_key(&runtime, source, b"before-fork"));
}

/// A source holding several frozen memtables and an active one: the fork
/// flushes all of them, in one flush, and the child reads every row through
/// the source's tables.
#[cfg(feature = "localfs")]
#[test]
fn test_a_fork_flushes_every_frozen_memtable_of_its_source() {
    let root = temp_dir_for_api_test("fork-flushes-every-frozen-memtable");
    let backend = StorageBackend::local_fs(root.clone());
    let source = StorageRuntime::default_branch_id_for_test();
    let child = BranchId::from_bytes([0xa9; BranchId::BYTE_LEN]);
    let keys: [&[u8]; 4] = [b"frozen-1", b"frozen-2", b"frozen-3", b"active"];
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::Disabled,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        for (timestamp, key) in (10..).zip(keys) {
            put_at(&mut runtime, source, key, timestamp);
            if key != b"active" {
                runtime.rotate_branch_for_test(source).expect("rotate");
            }
        }
        let before = layout(&runtime, source);
        assert_eq!(
            (
                before.frozen_table_count(),
                before.active_rows(),
                before.owned_total_tables()
            ),
            (3, 1, 0),
            "three frozen memtables and an active row, nothing flushed: {before:?}"
        );
        fork(&mut runtime, child, source);
        assert_flushed(&runtime, source, "every memtable");
        assert_shares_without_copying(&runtime, child, 1, "durable");
        for key in keys {
            assert!(reads_its_own_key(&runtime, child, key), "{key:?}");
        }
        // A crash: no close, no checkpoint.
    }
    let runtime = open_durable(&backend);
    assert_shares_without_copying(&runtime, child, 1, "after a crash");
    for key in keys {
        assert!(
            reads_its_own_key(&runtime, child, key),
            "{key:?} after a crash"
        );
    }
}

/// A fork of a fork whose middle branch holds unflushed rows flushes the
/// middle branch and references both sources' tables, where it copied every
/// row before.
#[cfg(feature = "localfs")]
#[test]
fn test_a_durable_fork_of_a_fork_with_unflushed_rows_shares_both_sources() {
    let root = temp_dir_for_api_test("fork-of-a-fork-flushes-the-middle");
    let backend = StorageBackend::local_fs(root.clone());
    let root_branch = StorageRuntime::default_branch_id_for_test();
    let middle = BranchId::from_bytes([0xa2; BranchId::BYTE_LEN]);
    let grandchild = BranchId::from_bytes([0xa3; BranchId::BYTE_LEN]);
    {
        let mut runtime = open_durable(&backend);
        put_at(&mut runtime, root_branch, b"root-row", 10);
        fork(&mut runtime, middle, root_branch);
        put_at(&mut runtime, middle, b"middle-row", 20);
        fork(&mut runtime, grandchild, middle);
        assert_flushed(&runtime, middle, "the middle branch");
        assert_shares_without_copying(&runtime, grandchild, 2, "grandchild");
        assert_eq!(
            fork_written_objects(&root, grandchild),
            Vec::<String>::new()
        );
        assert!(reads_its_own_key(&runtime, grandchild, b"root-row"));
        assert!(reads_its_own_key(&runtime, grandchild, b"middle-row"));
    }
    let runtime = open_durable(&backend);
    assert_shares_without_copying(&runtime, grandchild, 2, "after a crash");
    assert!(reads_its_own_key(&runtime, grandchild, b"root-row"));
    assert!(reads_its_own_key(&runtime, grandchild, b"middle-row"));
}

/// A cache fork runs the same code: it flushes its source into in-memory
/// tables and references them. Before, a cache fork of a source with
/// unflushed rows copied every row, which cost a 100k-node graph 26 s.
#[test]
fn test_a_cache_fork_flushes_its_source_and_shares_every_row() {
    let mut runtime = StorageRuntime::open_ephemeral()
        .expect("cache open")
        .into_runtime();
    let source = StorageRuntime::default_branch_id_for_test();
    let child = BranchId::from_bytes([0xa4; BranchId::BYTE_LEN]);
    let grandchild = BranchId::from_bytes([0xa5; BranchId::BYTE_LEN]);
    put_at(&mut runtime, source, b"before-fork", 10);
    fork(&mut runtime, child, source);
    assert_flushed(&runtime, source, "cache");
    assert_shares_without_copying(&runtime, child, 1, "cache");
    assert!(reads_its_own_key(&runtime, child, b"before-fork"));

    put_at(&mut runtime, child, b"child-row", 20);
    fork(&mut runtime, grandchild, child);
    assert_flushed(&runtime, child, "cache middle branch");
    assert_shares_without_copying(&runtime, grandchild, 2, "cache grandchild");
    assert!(reads_its_own_key(&runtime, grandchild, b"before-fork"));
    assert!(reads_its_own_key(&runtime, grandchild, b"child-row"));
}

/// A fork claims its source's publish slot before it flushes the source. A
/// background publish of the source's manifest holds that slot while it
/// persists off-lock, and frees it only under the runtime lock; the fork waits
/// it out off the lock, then forks.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_fork_waits_out_its_sources_manifest_publish_in_flight() {
    let root = temp_dir_for_api_test("fork-waits-out-source-publish");
    let backend: &'static StorageBackend =
        crate::testkit::leak_static(StorageBackend::local_fs(root));
    let mut runtime = open_durable(backend);
    let source = StorageRuntime::default_branch_id_for_test();
    let child = BranchId::from_bytes([0xa6; BranchId::BYTE_LEN]);
    put_at(&mut runtime, source, b"in-flight", 10);

    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(
        runtime
            .flush_publish_in_flight_worker_for_branch_for_test(source, held_tx, proceed_rx)
            .expect("a durable runtime"),
    );
    held_rx
        .recv()
        .expect("the source's flush publish is in flight off-lock");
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
            "the fork waits while the source's publish slot is held"
        );
        assert!(
            runtime.branch_source_layout_for_test(child).is_err(),
            "no child while the fork waits"
        );
        proceed_tx
            .send(crate::api::runtime::InFlightPublishEnd::Persist)
            .expect("the worker waits to persist");
        fork.join()
            .expect("fork thread")
            .expect("the fork lands once the publish does");
    });
    assert!(worker.join().expect("worker thread"));
    assert_shares_without_copying(runtime, child, 1, "after the publish landed");
    assert!(reads_its_own_key(runtime, child, b"in-flight"));
}

/// A background flush of the source that has built its table off the lock
/// installs it over the frozen table it read. A fork in the meantime waits it
/// out, rather than flushing that frozen table itself and orphaning the
/// background flush's table.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_fork_waits_out_its_sources_flush_building_off_the_lock() {
    let root = temp_dir_for_api_test("fork-waits-out-source-flush");
    let backend: &'static StorageBackend =
        crate::testkit::leak_static(StorageBackend::local_fs(root));
    let mut runtime = open_durable(backend);
    let source = StorageRuntime::default_branch_id_for_test();
    let child = BranchId::from_bytes([0xa8; BranchId::BYTE_LEN]);
    put_at(&mut runtime, source, b"built-off-lock", 10);

    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(
        runtime
            .built_worker_for_test(crate::api::runtime::ParkedBuild::Flush, held_tx, proceed_rx)
            .expect("a durable runtime"),
    );
    held_rx
        .recv()
        .expect("the source's flush is built and not yet installed");
    put_at(&mut runtime, source, b"after-the-build", 20);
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
            "the fork waits while the source's flush is building"
        );
        proceed_tx.send(()).expect("the worker waits to install");
        fork.join()
            .expect("fork thread")
            .expect("the fork lands once the flush does");
    });
    worker.join().expect("worker thread");
    let failures = runtime
        .maintenance_status()
        .expect("maintenance status")
        .recent_failures();
    assert!(failures.is_empty(), "no flush was orphaned: {failures:?}");
    assert_shares_without_copying(runtime, child, 1, "after the flush landed");
    assert!(reads_its_own_key(runtime, child, b"built-off-lock"));
    assert!(reads_its_own_key(runtime, child, b"after-the-build"));
}

/// The reattach of a grandchild: a fork of a fork whose manifest is lost in
/// the window between its catalog record and its manifest reattaches to its
/// whole chain, both layers, from the record over its source's manifest.
#[cfg(feature = "localfs")]
#[test]
fn test_a_grandchild_left_without_its_manifest_reattaches_to_its_whole_chain() {
    let root = temp_dir_for_api_test("grandchild-reattaches");
    let backend = StorageBackend::local_fs(root.clone());
    let root_branch = StorageRuntime::default_branch_id_for_test();
    let middle = BranchId::from_bytes([0xaa; BranchId::BYTE_LEN]);
    let grandchild = BranchId::from_bytes([0xab; BranchId::BYTE_LEN]);
    {
        let mut runtime = open_durable(&backend);
        put_at(&mut runtime, root_branch, b"root-row", 10);
        fork(&mut runtime, middle, root_branch);
        put_at(&mut runtime, middle, b"middle-row", 20);
        fork(&mut runtime, grandchild, middle);
        // A crash: no close, no checkpoint.
    }
    let grandchild_manifest = table_manifest_path(&root, grandchild);
    std::fs::remove_file(&grandchild_manifest).expect("the crash window: no grandchild manifest");
    {
        let runtime = open_durable(&backend);
        assert_shares_without_copying(&runtime, grandchild, 2, "reattached");
        assert!(reads_its_own_key(&runtime, grandchild, b"root-row"));
        assert!(reads_its_own_key(&runtime, grandchild, b"middle-row"));
        assert!(
            grandchild_manifest.is_file(),
            "the open published the reattached grandchild's manifest"
        );
    }
    let runtime = open_durable(&backend);
    assert_shares_without_copying(&runtime, grandchild, 2, "the next open");
    assert!(reads_its_own_key(&runtime, grandchild, b"root-row"));
    assert!(reads_its_own_key(&runtime, grandchild, b"middle-row"));
}

/// The fork publishes its catalog before its child's manifest. A crash
/// between the two leaves a catalog record with no manifest. The open
/// reattaches that child to its source's tables from the record (the parent
/// link and fork version, over the source's manifest), copies no row, and
/// publishes the child's manifest, so the next open finds it.
#[cfg(feature = "localfs")]
#[test]
fn test_a_fork_child_left_without_its_manifest_reattaches_to_its_sources_tables() {
    let root = temp_dir_for_api_test("fork-child-reattaches");
    let backend = StorageBackend::local_fs(root.clone());
    let source = StorageRuntime::default_branch_id_for_test();
    let child = BranchId::from_bytes([0xa7; BranchId::BYTE_LEN]);
    {
        let mut runtime = open_durable(&backend);
        put_at(&mut runtime, source, b"before-fork", 10);
        fork(&mut runtime, child, source);
        // A crash: no close, no checkpoint.
    }
    let child_manifest = table_manifest_path(&root, child);
    std::fs::remove_file(&child_manifest).expect("the crash window: no child manifest");
    {
        let runtime = open_durable(&backend);
        assert_shares_without_copying(&runtime, child, 1, "reattached");
        assert!(reads_its_own_key(&runtime, child, b"before-fork"));
        assert!(
            child_manifest.is_file(),
            "the open published the reattached child's manifest"
        );
    }
    let runtime = open_durable(&backend);
    assert_shares_without_copying(&runtime, child, 1, "the next open");
    assert!(reads_its_own_key(&runtime, child, b"before-fork"));
}
