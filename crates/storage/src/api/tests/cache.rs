use super::*;

#[test]
fn open_options_reject_cache_lossy_recovery() {
    let options = StorageOpenOptions::cache().with_strict_recovery(false);
    let validation = options
        .validate()
        .expect_err("cache lossy recovery rejected");
    let open = StorageRuntime::open(options).expect_err("cache lossy recovery rejected");

    assert_eq!(validation.code(), "invalid_argument.storage_api.argument");
    assert_eq!(open.code(), "invalid_argument.storage_api.argument");
}

#[test]
fn open_options_rejects_durable_without_local_backend() {
    let error = StorageRuntime::open(StorageOpenOptions::durable_local(
        StorageDurabilityPolicy::Standard,
    ))
    .expect_err("durable local open requires explicit backend");

    assert_eq!(error.code(), "invalid_argument.storage_api.argument");
}

#[test]
fn open_options_preserves_recovery_strictness() {
    let strict = StorageOpenOptions::cache();
    let lossy = StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
        .with_strict_recovery(false);

    assert!(strict.strict_recovery());
    assert!(!lossy.strict_recovery());
}

#[test]
fn open_cache_returns_open_runtime_and_cache_summary() {
    let outcome =
        StorageRuntime::open(StorageOpenOptions::cache()).expect("cache open should succeed");
    let summary = outcome.summary();
    let runtime = outcome.into_runtime();

    assert_eq!(runtime.state(), StorageRuntimeState::Open);
    assert!(runtime.is_open());
    assert_eq!(summary.mode(), StorageMode::Cache);
    assert_eq!(summary.disposition(), StorageOpenDisposition::Created);
    assert_eq!(summary.recovery_health(), RecoveryHealthSummary::Healthy);
    assert_eq!(summary.recovered_visible_version(), None);
    assert!(summary.maintenance_ready());
    assert_eq!(
        summary.maintenance_scheduling_policy(),
        StorageMaintenanceSchedulingPolicy::Background
    );
    assert!(!summary.has_durable_recovery_facts());
    assert!(summary.backend_capabilities_used());
    assert_eq!(
        runtime.maintenance_scheduling_policy_for_test(),
        crate::lifecycle::LifecycleMaintenanceSchedulingPolicy::Background
    );
    let queue = runtime.maintenance_status().expect("maintenance status");
    assert_eq!(queue.background_worker_count(), 0);
    assert_eq!(queue.background_queue_depth(), 0);
    assert_eq!(queue.background_active_tasks(), 0);
}

#[test]
fn open_ephemeral_returns_open_runtime_and_cache_summary() {
    let outcome = StorageRuntime::open_ephemeral().expect("ephemeral open");
    let summary = outcome.summary();
    let runtime = outcome.into_runtime();

    assert_eq!(runtime.state(), StorageRuntimeState::Open);
    assert_eq!(summary.mode(), StorageMode::Cache);
    assert_eq!(summary.disposition(), StorageOpenDisposition::Created);
    assert_eq!(summary.recovery_health(), RecoveryHealthSummary::Healthy);
    assert_eq!(
        summary.maintenance_scheduling_policy(),
        StorageMaintenanceSchedulingPolicy::Background
    );
    assert!(!summary.has_durable_recovery_facts());
    assert_eq!(
        runtime.maintenance_scheduling_policy_for_test(),
        crate::lifecycle::LifecycleMaintenanceSchedulingPolicy::Background
    );
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("maintenance status")
            .background_worker_count(),
        0
    );
}

#[test]
fn open_cache_helper_returns_open_runtime_and_cache_summary() {
    let outcome = StorageRuntime::open_cache().expect("cache helper open");
    let summary = outcome.summary();
    let runtime = outcome.into_runtime();

    assert_eq!(runtime.state(), StorageRuntimeState::Open);
    assert_eq!(summary.mode(), StorageMode::Cache);
    assert_eq!(summary.disposition(), StorageOpenDisposition::Created);
    assert_eq!(
        summary.maintenance_scheduling_policy(),
        StorageMaintenanceSchedulingPolicy::Background
    );
    assert_eq!(
        runtime
            .maintenance_status()
            .expect("maintenance status")
            .background_worker_count(),
        0
    );
}

#[test]
fn open_cache_ignores_configured_background_worker_count() {
    let configured_workers = 2;
    let outcome = StorageRuntime::open(
        StorageOpenOptions::cache().with_background_worker_count(configured_workers),
    )
    .expect("cache open with configured background worker count");
    let mut runtime = outcome.into_runtime();

    let status = runtime.maintenance_status().expect("maintenance status");
    assert_eq!(status.background_worker_count(), 0);
    assert_eq!(status.background_queue_depth(), 0);
    assert_eq!(status.background_active_tasks(), 0);
    runtime.close().expect("close configured-worker runtime");
}

#[test]
fn cache_load_records_no_source_table_maintenance() {
    let runtime = StorageRuntime::open(StorageOpenOptions::cache())
        .expect("cache open should succeed")
        .into_runtime();

    for index in 0..8 {
        let name = format!("cache-load-{index}");
        runtime
            .commit(&background_put_batch(name.as_bytes(), vec![0x42; 64]))
            .expect("cache load commit");
    }

    // Cache never schedules post-commit source-table maintenance and has no
    // background maintenance executor.
    let status = runtime.maintenance_status().expect("maintenance status");
    assert_eq!(status.pending_tasks(), 0);
    assert_eq!(status.enqueued(), 0);
    assert_eq!(status.background_worker_count(), 0);
    assert_eq!(status.background_active_tasks(), 0);
    assert_eq!(status.background_tasks_completed(), 0);
}

#[cfg(feature = "perf-trace")]
#[test]
fn cache_load_records_zero_durable_and_maintenance_counters() {
    let _capture = crate::observability::perf_trace::begin_test_capture();
    let runtime = StorageRuntime::open(StorageOpenOptions::cache())
        .expect("cache open should succeed")
        .into_runtime();

    for batch in 0..6 {
        for index in 0..8 {
            let name = format!("cache-absence-{batch}-{index}");
            runtime
                .commit(&background_put_batch(name.as_bytes(), vec![0x42; 128]))
                .expect("cache load commit");
        }
    }

    let perf = crate::observability::perf_trace::snapshot();

    // WAL is never built or appended.
    assert_eq!(perf.commit_wal_records_built(), 0);
    assert_eq!(perf.commit_wal_appends(), 0);
    assert_eq!(perf.commit_wal_append_bytes(), 0);

    // No checkpoint or WAL-retention/truncation work.
    assert_eq!(perf.lifecycle_checkpoint_executions(), 0);
    assert_eq!(perf.lifecycle_wal_retention_samples(), 0);
    assert_eq!(perf.lifecycle_wal_checkpoint_enqueue_events(), 0);
    assert_eq!(perf.lifecycle_wal_truncation_deleted_segments(), 0);

    // No post-commit source-table maintenance scheduling or background work.
    assert_eq!(perf.lifecycle_post_commit_maintenance_tasks_enqueued(), 0);
    assert_eq!(perf.lifecycle_background_tasks_completed(), 0);

    // No flush, table rewrite, or compaction work — including zero compaction
    // input rows and bytes.
    assert_eq!(perf.lifecycle_flush_drain_operations_completed(), 0);
    assert_eq!(perf.lifecycle_compaction_operations_completed(), 0);
    assert_eq!(perf.lifecycle_compaction_input_rows(), 0);
    assert_eq!(perf.lifecycle_compaction_input_bytes(), 0);
}

/// The cache-shaped budget profile: a cache database's effective capacity is
/// ~the declared total, not the durable profile's total/8 (which hard-failed
/// a 32GiB cache database at 4.29GB resident — ledger § 10M three-way). A
/// working set well past the OLD active cap (total/8) must be accepted.
#[test]
fn cache_memory_budget_capacity_is_the_declared_total_not_an_eighth() {
    let budget =
        crate::api::StorageMemoryBudget::new(64 * 1024 * 1024).expect("valid memory budget");
    let runtime = StorageRuntime::open(StorageOpenOptions::cache().with_memory_budget(budget))
        .expect("cache open should succeed")
        .into_runtime();

    // 20MiB of values: 2.5x the durable profile's 8MiB active cap at this
    // total, comfortably inside the cache profile's ~43MiB active pool.
    let value = vec![0x5A; 1024 * 1024];
    for index in 0..20 {
        let name = format!("cache-profile-{index:04}");
        runtime
            .commit(&background_put_batch(name.as_bytes(), value.clone()))
            .unwrap_or_else(|error| {
                panic!("write {index} within the cache budget was refused: {error:?}")
            });
    }
}

/// Exceeding the cache-shaped budget still fails closed with the typed
/// resource error — the cap moved to ~the declared total, it did not vanish.
#[test]
fn cache_memory_budget_cap_still_fails_closed() {
    let budget =
        crate::api::StorageMemoryBudget::new(64 * 1024 * 1024).expect("valid memory budget");
    let runtime = StorageRuntime::open(StorageOpenOptions::cache().with_memory_budget(budget))
        .expect("cache open should succeed")
        .into_runtime();

    let value = vec![0x5A; 1024 * 1024];
    let mut refused = false;
    for index in 0..300 {
        let name = format!("cache-cap-{index:04}");
        match runtime.commit(&background_put_batch(name.as_bytes(), value.clone())) {
            Ok(_) => {}
            Err(error) => {
                assert_eq!(error.code(), "resource_exhausted.storage_api.memory_budget");
                assert_eq!(
                    error.class(),
                    crate::api::StorageApiErrorClass::ResourceExhausted
                );
                refused = true;
                break;
            }
        }
    }
    assert!(refused, "a 300MiB load must exceed a 64MiB cache budget");
}

#[test]
fn cache_over_budget_load_is_refused() {
    // Cache now obeys its memory budget (the Default profile). A sustained load that would grow
    // past the finite pools is refused with a typed resource error instead of growing unbounded,
    // and the runtime stays open.
    let runtime = StorageRuntime::open(StorageOpenOptions::cache())
        .expect("cache open should succeed")
        .into_runtime();

    let value = vec![0x5A; 1024 * 1024];
    let mut refused = false;
    for index in 0..300 {
        let name = format!("over-budget-{index:04}");
        match runtime.commit(&background_put_batch(name.as_bytes(), value.clone())) {
            Ok(_) => {}
            Err(error) => {
                assert_eq!(error.code(), "resource_exhausted.storage_api.memory_budget");
                assert_eq!(
                    error.class(),
                    crate::api::StorageApiErrorClass::ResourceExhausted
                );
                refused = true;
                break;
            }
        }
    }

    assert!(
        refused,
        "a sustained cache load must eventually be refused by the budget"
    );
    assert!(
        runtime.is_open(),
        "the runtime stays open after a refused commit"
    );
}

#[test]
fn cache_unlimited_override_allows_large_load() {
    // The named test-only override still lets a cache run unbounded for workloads that need it.
    let runtime = StorageRuntime::open(
        StorageOpenOptions::cache()
            .with_storage_budget_for_test(crate::lifecycle::StorageRuntimeBudget::unlimited()),
    )
    .expect("cache open should succeed")
    .into_runtime();

    let value = vec![0x5A; 1024 * 1024];
    for index in 0..70 {
        let name = format!("over-budget-{index:04}");
        runtime
            .commit(&background_put_batch(name.as_bytes(), value.clone()))
            .unwrap_or_else(|error| panic!("unlimited cache commit {index} must succeed: {error}"));
    }
    assert_eq!(runtime.state(), StorageRuntimeState::Open);
}

fn put_on_branch(branch: BranchId, name: &[u8], value: Vec<u8>) -> CommitBatch {
    CommitBatch::new(
        branch,
        vec![CommitMutation::Put {
            storage_space: StorageSpaceId::new(vec![0x20]).expect("engine storage space"),
            key: StorageKey::new(name.to_vec()).expect("valid key"),
            value: StorageValue::new(value),
            ttl: None,
        }],
        CommitOptions::default(),
    )
    .expect("valid put batch")
}

#[test]
fn cache_multi_branch_over_global_budget_is_refused() {
    // The global budget is the whole point of this work: total_bytes sits just above active_mutable,
    // so no single branch can exceed the total through its own active pool — only two branches'
    // combined resident can. This is the case a per-allocation or per-branch limit cannot reach, and
    // it proves the global pre-commit admission path surfaces the same typed resource error at the
    // public surface as the per-pool path.
    let parts = crate::lifecycle::StorageRuntimeBudgetParts {
        block_cache_bytes: 0,
        table_reader_bytes: 1024,
        active_mutable_bytes: 64 * 1024,
        frozen_mutable_bytes: 1024,
        maintenance_queue_bytes: 1024,
        generated_artifact_bytes: 1024,
        manifest_catalog_bytes: 1024,
        total_bytes: 64 * 1024 + 5 * 1024,
        max_open_readers: 4,
        max_frozen_tables: 4,
        max_pending_maintenance_tasks: 4,
    };
    let budget = crate::lifecycle::StorageRuntimeBudget::from_parts(parts).expect("budget");
    let runtime =
        StorageRuntime::open(StorageOpenOptions::cache().with_storage_budget_for_test(budget))
            .expect("cache open should succeed")
            .into_runtime();

    let branch_a = StorageRuntime::default_branch_id_for_test();
    let branch_b = branch_id(0x73);
    runtime
        .branch(&BranchRequest::new(
            branch_b,
            BranchAction::Create,
            Some(BranchGeneration::new(1)),
        ))
        .expect("create branch b");

    // Each ~48 KiB commit stays under active_mutable (64 KiB), so neither branch trips its own
    // per-pool admission or rotates; but the two branches' combined resident exceeds the total.
    let value = vec![0x55; 48 * 1024];
    runtime
        .commit(&put_on_branch(branch_a, b"a", value.clone()))
        .expect("branch a commit fits the per-branch and global budget");

    let error = runtime
        .commit(&put_on_branch(branch_b, b"b", value))
        .expect_err("branch b commit exceeds the database memory budget");
    assert_eq!(error.code(), "resource_exhausted.storage_api.memory_budget");
    assert_eq!(
        error.class(),
        crate::api::StorageApiErrorClass::ResourceExhausted
    );
    assert!(
        runtime.is_open(),
        "the runtime stays open after a refused commit"
    );
}

/// A cache database at the minimum 1 MiB memory budget.
fn one_mebibyte_cache_runtime() -> StorageRuntime<'static> {
    let budget = crate::api::StorageMemoryBudget::new(1024 * 1024).expect("valid memory budget");
    StorageRuntime::open(StorageOpenOptions::cache().with_memory_budget(budget))
        .expect("cache open should succeed")
        .into_runtime()
}

/// Create `source` and write 150 KiB into it.
fn create_a_written_source(runtime: &StorageRuntime<'_>, source: BranchId) {
    runtime
        .branch(&BranchRequest::new(
            source,
            BranchAction::Create,
            Some(BranchGeneration::new(1)),
        ))
        .expect("create source");
    runtime
        .commit(&put_on_branch(source, b"shared", vec![0x56; 150 * 1024]))
        .expect("the source's rows fit the budget");
}

/// Fork `child` from `source`: the fork seals the source's rows into a table
/// the child inherits.
fn fork_cache_branch(runtime: &StorageRuntime<'_>, source: BranchId, child: BranchId) {
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkCurrent { source },
            Some(BranchGeneration::new(1)),
        ))
        .expect("fork");
}

#[test]
fn cache_memory_budget_counts_tables_only_fork_children_keep() {
    // Six sources, each forked and then deleted: their children's inherited
    // layers keep ~900 KiB of tables resident that no live branch owns. A
    // commit that fits only if those tables are ignored is refused, and one
    // that fits beside them lands.
    let runtime = one_mebibyte_cache_runtime();
    let mut children = Vec::new();
    for index in 0..6u8 {
        let source = branch_id(0x74 + 2 * index);
        let child = branch_id(0x75 + 2 * index);
        create_a_written_source(&runtime, source);
        fork_cache_branch(&runtime, source, child);
        runtime
            .branch(&BranchRequest::new(
                source,
                BranchAction::Delete,
                Some(BranchGeneration::new(1)),
            ))
            .expect("delete source");
        children.push(child);
    }

    let error = runtime
        .commit(&put_on_branch(
            children[0],
            b"too-much",
            vec![0x57; 150 * 1024],
        ))
        .expect_err("the children's tables and the commit exceed the database memory budget");
    assert_eq!(error.code(), "resource_exhausted.storage_api.memory_budget");
    assert_eq!(
        error.class(),
        crate::api::StorageApiErrorClass::ResourceExhausted
    );

    runtime
        .commit(&put_on_branch(children[0], b"fits", vec![0x58; 50 * 1024]))
        .expect(
            "the refused commit left nothing behind, so a commit that fits beside the tables lands",
        );
}

#[test]
fn cache_memory_budget_counts_a_table_a_source_and_its_fork_children_share_once() {
    // A fork costs the cap nothing: seven children inherit one 150 KiB table,
    // which counts once, so a 150 KiB commit lands. Counted once per holder,
    // the table alone would be ~1.2 MiB, past the cap.
    let runtime = one_mebibyte_cache_runtime();
    let source = branch_id(0x8a);
    create_a_written_source(&runtime, source);
    for index in 0..7u8 {
        fork_cache_branch(&runtime, source, branch_id(0x8b + index));
    }

    runtime
        .commit(&put_on_branch(
            branch_id(0x8b),
            b"fits",
            vec![0x59; 150 * 1024],
        ))
        .expect("the shared table counts once");
}

#[cfg(feature = "perf-trace")]
#[test]
fn cache_close_performs_no_durable_finalization_work() {
    let _capture = crate::observability::perf_trace::begin_test_capture();
    let mut runtime = StorageRuntime::open(StorageOpenOptions::cache())
        .expect("cache open should succeed")
        .into_runtime();

    for index in 0..8 {
        let name = format!("cache-close-load-{index}");
        runtime
            .commit(&background_put_batch(name.as_bytes(), vec![0x42; 64]))
            .expect("cache load commit");
    }
    crate::observability::perf_trace::reset();

    let close = runtime.close().expect("cache close");

    // Close reports no durable sync, and performs no checkpoint, WAL
    // truncation, manifest publication, or source-table drain.
    assert!(!close.durable_synced());
    let perf = crate::observability::perf_trace::snapshot();
    assert_eq!(perf.lifecycle_checkpoint_executions(), 0);
    assert_eq!(perf.lifecycle_wal_truncation_deleted_segments(), 0);
    assert_eq!(perf.lifecycle_wal_checkpoint_enqueue_events(), 0);
    assert_eq!(perf.commit_wal_appends(), 0);
    assert_eq!(perf.lifecycle_flush_drain_operations_completed(), 0);
    assert_eq!(perf.lifecycle_compaction_operations_completed(), 0);
    assert_eq!(perf.lifecycle_background_tasks_completed(), 0);
}

#[test]
fn open_cache_can_select_non_background_maintenance_policies_for_tests() {
    for (api_policy, lifecycle_policy, worker_count) in [
        (
            StorageMaintenanceSchedulingPolicy::DeterministicInline,
            crate::lifecycle::LifecycleMaintenanceSchedulingPolicy::Background,
            0,
        ),
        (
            StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            crate::lifecycle::LifecycleMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            0,
        ),
        (
            StorageMaintenanceSchedulingPolicy::Disabled,
            crate::lifecycle::LifecycleMaintenanceSchedulingPolicy::Disabled,
            0,
        ),
    ] {
        let outcome = StorageRuntime::open(
            StorageOpenOptions::cache().with_maintenance_scheduling_policy(api_policy),
        )
        .expect("cache open should preserve explicit maintenance policy");
        let summary = outcome.summary();
        let runtime = outcome.into_runtime();

        assert_eq!(summary.maintenance_scheduling_policy(), api_policy);
        assert_eq!(
            runtime.maintenance_scheduling_policy_for_test(),
            lifecycle_policy
        );
        assert_eq!(
            runtime
                .maintenance_status()
                .expect("maintenance status")
                .background_worker_count(),
            worker_count
        );
    }
}

/// #2538 regression: commits appended after a commit-triggered active-memtable
/// rotation must stay readable through the published-snapshot read path.
///
/// The Model-2 published snapshot holds a live handle to the active memtable,
/// so commits do not republish. Rotation swaps the active out; before the fix,
/// the commit path rotated without republishing, so every acknowledged row
/// after the first rotation was invisible to `read_point` (a permanent,
/// contiguous tail in a pure-commit cache workload).
///
/// Rotation is legal only when the frozen pool (20% of the budget) can hold
/// the rotated table (min(68% of budget, 64MB)), so the budget must be at
/// least 320MB for one rotation; 400MB mirrors the engine's default split.
/// Large values keep the row count (and test time) small.
#[test]
fn cache_commits_after_active_rotation_stay_readable() {
    let budget = StorageMemoryBudget::new(400 * 1024 * 1024).expect("valid budget");
    let runtime = StorageRuntime::open(StorageOpenOptions::cache().with_memory_budget(budget))
        .expect("cache open")
        .into_runtime();
    let branch = StorageRuntime::default_branch_id_for_test();
    let space = StorageSpaceId::new(vec![0x20]).expect("engine storage space");

    // Rotation triggers at half the frozen pool (32MB at this budget); 160
    // rows of 256KiB cross it with margin.
    let value = vec![0x42u8; 256 * 1024];
    let total_rows = 160usize;
    for index in 0..total_rows {
        let key = StorageKey::new(format!("rotation-{index:06}").into_bytes()).expect("key");
        let batch = CommitBatch::new(
            branch,
            vec![CommitMutation::Put {
                storage_space: space.clone(),
                key,
                value: StorageValue::new(value.clone()),
                ttl: None,
            }],
            CommitOptions::default(),
        )
        .expect("valid batch");
        runtime
            .commit(&batch)
            .unwrap_or_else(|error| panic!("commit {index} acknowledged: {error:?}"));
    }

    let mut missing = Vec::new();
    for index in 0..total_rows {
        let key = StorageKey::new(format!("rotation-{index:06}").into_bytes()).expect("key");
        let outcome = runtime
            .read_point(&PointReadRequest::new(
                branch,
                space.clone(),
                key,
                ReadBound::Latest,
            ))
            .expect("read succeeds");
        if outcome.row().is_none() {
            missing.push(index);
        }
    }
    assert!(
        missing.is_empty(),
        "acknowledged rows unreadable after rotation: {} missing, first at {:?}",
        missing.len(),
        missing.first()
    );
}

/// #2541 regression: cache mode drains frozen memtables inline at commit
/// time, so sustained writes survive arbitrarily many rotations.
///
/// Before the fix nothing drained the frozen list: with the default-shaped
/// budget (frozen pool = 20%), the second rotation's projection refused
/// commits with `resource_exhausted` after ~128MB written; at larger budgets
/// rotation stalled silently at `max_frozen_tables` and the active memtable
/// grew unbounded. With inline drain, each rotation's sealed memtable becomes
/// an in-memory L0 table and the frozen backlog stays at zero.
#[test]
fn cache_sustained_writes_survive_many_rotations() {
    let budget = StorageMemoryBudget::new(400 * 1024 * 1024).expect("valid budget");
    let runtime = StorageRuntime::open(StorageOpenOptions::cache().with_memory_budget(budget))
        .expect("cache open")
        .into_runtime();

    // ~100MB raw crosses the 32MB rotation threshold three times.
    sustained_write_read_cycle(&runtime, 400, 256 * 1024, "drain");
}

/// #2541 companion: a small-budget cache database survives rotations too.
/// The rotation threshold derives from the pools (min(active, frozen/2,
/// 64MB)), so a 32MB-budget database rotates at ~2.5MB instead of refusing
/// its first rotation outright — cache mode works at every budget size.
#[test]
fn cache_small_budget_survives_rotations() {
    let budget = StorageMemoryBudget::new(32 * 1024 * 1024).expect("valid budget");
    let runtime = StorageRuntime::open(StorageOpenOptions::cache().with_memory_budget(budget))
        .expect("cache open")
        .into_runtime();
    // ~9.4MB of 8KiB rows: several rotations at the ~2.5MB threshold.
    sustained_write_read_cycle(&runtime, 1_200, 8 * 1024, "small");
}

fn sustained_write_read_cycle(
    runtime: &StorageRuntime<'_>,
    total_rows: usize,
    value_bytes: usize,
    prefix: &str,
) {
    let branch = StorageRuntime::default_branch_id_for_test();
    let space = StorageSpaceId::new(vec![0x20]).expect("engine storage space");
    let value = vec![0x2au8; value_bytes];
    for index in 0..total_rows {
        let key = StorageKey::new(format!("{prefix}-{index:06}").into_bytes()).expect("key");
        let batch = CommitBatch::new(
            branch,
            vec![CommitMutation::Put {
                storage_space: space.clone(),
                key,
                value: StorageValue::new(value.clone()),
                ttl: None,
            }],
            CommitOptions::default(),
        )
        .expect("valid batch");
        runtime
            .commit(&batch)
            .unwrap_or_else(|error| panic!("commit {index} acknowledged: {error:?}"));
    }

    let mut missing = Vec::new();
    for index in 0..total_rows {
        let key = StorageKey::new(format!("{prefix}-{index:06}").into_bytes()).expect("key");
        let outcome = runtime
            .read_point(&PointReadRequest::new(
                branch,
                space.clone(),
                key,
                ReadBound::Latest,
            ))
            .expect("read succeeds");
        if outcome.row().is_none() {
            missing.push(index);
        }
    }
    assert!(
        missing.is_empty(),
        "rows unreadable after sustained rotations: {} missing, first at {:?}",
        missing.len(),
        missing.first()
    );
}
