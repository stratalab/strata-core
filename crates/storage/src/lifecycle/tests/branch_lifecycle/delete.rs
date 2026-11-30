use super::*;

#[test]
fn pinned_view_survives_snapshot_state_replacement() {
    let branch = branch_id(5);
    let key = physical_key(branch, b"snapshot-replace-pin");
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                branch,
                &[put_row(branch, 2, b"snapshot-replace-pin", b"old")],
            ),
        )
        .expect("seed old state");
    let pinned = catalog.capture_read_view(branch).expect("pinned view");

    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                branch,
                &[put_row(branch, 3, b"snapshot-replace-pin", b"new")],
            ),
        )
        .expect("replace state");

    assert_eq!(
        pinned
            .latest(&key)
            .expect("pinned read")
            .expect("old row")
            .row()
            .value(),
        b"old"
    );
    assert_eq!(
        catalog
            .capture_read_view(branch)
            .expect("current view")
            .latest(&key)
            .expect("current read")
            .expect("new row")
            .row()
            .value(),
        b"new"
    );
}

#[test]
fn delete_branch_marks_deleted_and_recreate_requires_greater_generation() {
    let branch = branch_id(5);
    let mut catalog = catalog_with_branch(branch, generation(7));

    let delete = catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(7)),
            Some(CommitVersion::new(9)),
        )
        .expect("delete");

    assert_eq!(delete.descriptor().status(), LifecycleBranchStatus::Deleted);
    assert_eq!(delete.descriptor().state_revision(), 1);
    assert_eq!(
        delete.descriptor().deleted_at(),
        Some(CommitVersion::new(9))
    );
    assert_eq!(delete.release_plan().released_branch_id(), branch);
    assert_eq!(
        catalog.branch_state(branch).expect_err("deleted branch"),
        LifecycleError::BranchNotWritable {
            branch_id: branch,
            state: "deleted",
        }
    );
    assert_eq!(
        catalog.create_branch(branch, generation(7), None),
        Err(LifecycleError::BranchGenerationMismatch {
            branch_id: branch,
            expected: 8,
            actual: 7,
        })
    );
    let recreate = catalog
        .create_branch(branch, generation(8), Some(CommitVersion::new(10)))
        .expect("recreate");
    assert_eq!(recreate.descriptor().generation(), generation(8));
    assert!(catalog.branch_state(branch).expect("new state").is_empty());
}

#[test]
fn delete_branch_missing_branch_rejects() {
    let missing = branch_id(58);
    let mut catalog = LifecycleBranchCatalog::new(BranchRuntimeConfig::default()).expect("catalog");

    assert_eq!(
        catalog.delete_branch(
            missing,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(1)),
        ),
        Err(LifecycleError::BranchNotFound { branch_id: missing })
    );
}

#[test]
fn delete_branch_already_deleted_is_typed() {
    let branch = branch_id(59);
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(1)),
        )
        .expect("delete");

    assert_eq!(
        catalog.delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(2)),
        ),
        Err(LifecycleError::BranchNotWritable {
            branch_id: branch,
            state: "deleted",
        })
    );
}

#[test]
fn delete_branch_commit_rejects_after_deleted() {
    let branch = branch_id(60);
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(1)),
        )
        .expect("delete");

    assert_eq!(
        catalog.branch_state_mut(branch, CommitBranchGenerationGuard::exact(generation(1))),
        Err(LifecycleError::BranchNotWritable {
            branch_id: branch,
            state: "deleted",
        })
    );
}

#[test]
fn delete_branch_new_read_rejects_after_deleted() {
    let branch = branch_id(93);
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(1)),
        )
        .expect("delete");

    assert_eq!(
        catalog.capture_read_view(branch),
        Err(LifecycleError::BranchNotWritable {
            branch_id: branch,
            state: "deleted",
        })
    );
}

#[test]
fn pinned_reachability_protects_removed_tables_from_release() {
    let branch = branch_id(18);
    let key = physical_key(branch, b"pinned-release");
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                branch,
                &[put_row(branch, 2, b"pinned-release", b"protected")],
            ),
        )
        .expect("replace source");
    let view = catalog.capture_read_view(branch).expect("read view");
    let pinned = catalog.pin_reachability(branch).expect("pin");

    let outcome = catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");

    assert_eq!(pinned.table_refs().len(), 1);
    assert!(outcome.release_plan().releasable_tables().is_empty());
    assert_eq!(outcome.release_plan().protected_tables().len(), 1);
    assert_eq!(
        view.latest(&key)
            .expect("pinned read")
            .expect("protected row")
            .row()
            .value(),
        b"protected"
    );
}

#[test]
fn pinned_view_survives_recreate_same_branch_id_new_generation() {
    let branch = branch_id(61);
    let key = physical_key(branch, b"pin-recreate");
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .branch_state_mut(branch, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("state")
        .append_committed_row(put_row(branch, 2, b"pin-recreate", b"old"))
        .expect("append");
    let old_view = catalog.capture_read_view(branch).expect("old view");
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");
    catalog
        .create_branch(branch, generation(2), Some(CommitVersion::new(4)))
        .expect("recreate");

    assert_eq!(
        old_view
            .latest(&key)
            .expect("old read")
            .expect("old row")
            .row()
            .value(),
        b"old"
    );
    assert!(catalog
        .capture_read_view(branch)
        .expect("new view")
        .latest(&key)
        .expect("new read")
        .is_none());
}

#[test]
fn pinned_view_release_unblocks_retention_candidate() {
    let branch = branch_id(41);
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(branch, &[put_row(branch, 2, b"release-pin", b"value")]),
        )
        .expect("replace source");
    let pin = catalog
        .pin_reachability(branch)
        .expect("pinned reachability");
    let protected = catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");
    assert_eq!(protected.release_plan().protected_tables().len(), 1);

    assert!(catalog.release_pinned_reachability(&pin));
    // The recreated branch holds the same rows, so the same table: a pin
    // that was not released would still protect it.
    catalog
        .create_branch(branch, generation(2), Some(CommitVersion::new(4)))
        .expect("recreate");
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(2)),
            owned_state(branch, &[put_row(branch, 2, b"release-pin", b"value")]),
        )
        .expect("replace new state");
    let unprotected = catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(2)),
            Some(CommitVersion::new(6)),
        )
        .expect("delete without pin");
    assert_eq!(unprotected.release_plan().releasable_tables().len(), 1);
}

#[test]
fn pinned_reachability_release_is_handle_scoped_across_generations() {
    let branch = branch_id(98);
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(branch, &[put_row(branch, 2, b"old-pin", b"value")]),
        )
        .expect("old state");
    let old_pin = catalog.pin_reachability(branch).expect("old pin");
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");
    catalog
        .create_branch(branch, generation(2), Some(CommitVersion::new(4)))
        .expect("recreate");
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(2)),
            owned_state(branch, &[put_row(branch, 5, b"new-pin", b"value")]),
        )
        .expect("new state");
    let new_pin = catalog.pin_reachability(branch).expect("new pin");

    assert!(catalog.release_pinned_reachability(&new_pin));
    assert_eq!(old_pin.descriptor().generation(), generation(1));
    assert_eq!(new_pin.descriptor().generation(), generation(2));
    assert!(catalog.release_pinned_reachability(&old_pin));
    assert!(!catalog.release_pinned_reachability(&new_pin));
}

#[test]
fn repeated_pinned_reachability_for_same_branch_is_deduped() {
    let branch = branch_id(19);
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(branch, &[put_row(branch, 2, b"repeat-pin", b"value")]),
        )
        .expect("replace source");
    catalog.pin_reachability(branch).expect("first pin");
    catalog.pin_reachability(branch).expect("second pin");

    let outcome = catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");

    assert!(outcome.release_plan().releasable_tables().is_empty());
    assert_eq!(outcome.release_plan().protected_tables().len(), 1);
}

#[test]
fn delete_branch_pinned_view_can_still_read_old_rows() {
    let branch = branch_id(46);
    let key = physical_key(branch, b"delete-pin");
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .branch_state_mut(branch, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("state")
        .append_committed_row(put_row(branch, 2, b"delete-pin", b"value"))
        .expect("append");
    let view = catalog.capture_read_view(branch).expect("view");
    let delete = catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");

    assert_eq!(delete.release_plan().protected_tables().len(), 0);
    assert_eq!(
        view.latest(&key).expect("read").expect("row").row().value(),
        b"value"
    );
    assert_eq!(
        catalog.capture_read_view(branch).expect_err("deleted"),
        LifecycleError::BranchNotWritable {
            branch_id: branch,
            state: "deleted",
        }
    );
}

#[test]
fn delete_branch_with_shared_parent_table_keeps_parent_readable() {
    let parent = branch_id(47);
    let child = branch_id(48);
    let parent_key = physical_key(parent, b"shared-parent");
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(parent, &[put_row(parent, 2, b"shared-parent", b"value")]),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, child, generation(1), None)
        .expect("fork");
    let delete = catalog
        .delete_branch(
            child,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete child");

    assert_eq!(delete.release_plan().protected_tables().len(), 1);
    assert_eq!(
        catalog
            .capture_read_view(parent)
            .expect("parent view")
            .latest(&parent_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"value"
    );
}

#[test]
fn recreate_deleted_branch_rejects_generation_exhaustion() {
    let branch = branch_id(49);
    let mut catalog = catalog_with_branch(branch, generation(u64::MAX));
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(u64::MAX)),
            Some(CommitVersion::new(1)),
        )
        .expect("delete");

    assert_eq!(
        catalog.create_branch(branch, generation(u64::MAX), None),
        Err(LifecycleError::BranchGenerationExhausted {
            branch_id: branch,
            generation: u64::MAX,
        })
    );
}

#[test]
fn recreate_deleted_branch_rejects_same_generation() {
    let branch = branch_id(62);
    let mut catalog = catalog_with_branch(branch, generation(9));
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(9)),
            Some(CommitVersion::new(1)),
        )
        .expect("delete");

    assert_eq!(
        catalog.create_branch(branch, generation(9), None),
        Err(LifecycleError::BranchGenerationMismatch {
            branch_id: branch,
            expected: 10,
            actual: 9,
        })
    );
}

#[test]
fn recreate_deleted_branch_rejects_lower_generation() {
    let branch = branch_id(63);
    let mut catalog = catalog_with_branch(branch, generation(9));
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(9)),
            Some(CommitVersion::new(1)),
        )
        .expect("delete");

    assert_eq!(
        catalog.create_branch(branch, generation(8), None),
        Err(LifecycleError::BranchGenerationMismatch {
            branch_id: branch,
            expected: 10,
            actual: 8,
        })
    );
}

#[test]
fn stale_commit_generation_rejects_after_recreate() {
    let branch = branch_id(96);
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(2)),
        )
        .expect("delete");
    catalog
        .create_branch(branch, generation(2), Some(CommitVersion::new(3)))
        .expect("recreate");

    assert_eq!(
        catalog.branch_state_mut(branch, CommitBranchGenerationGuard::exact(generation(1))),
        Err(LifecycleError::BranchGenerationMismatch {
            branch_id: branch,
            expected: 2,
            actual: 1,
        })
    );
}

#[test]
fn stale_flush_task_generation_rejects_after_recreate() {
    stale_rewrite_generation_rejects_after_recreate(b"stale-flush-generation");
}

#[test]
fn stale_compaction_task_generation_rejects_after_recreate() {
    stale_rewrite_generation_rejects_after_recreate(b"stale-compaction-generation");
}

#[test]
fn stale_materialization_task_generation_rejects_after_recreate() {
    stale_rewrite_generation_rejects_after_recreate(b"stale-materialization-generation");
}

fn stale_rewrite_generation_rejects_after_recreate(key: &'static [u8]) {
    let branch = branch_id(97);
    let mut catalog = catalog_with_branch(branch, generation(1));
    let old_state = owned_state(branch, &[put_row(branch, 2, key, b"old")]);
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            old_state.clone(),
        )
        .expect("replace");
    let old_descriptor = catalog.lookup(branch).expect("old descriptor");
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");
    catalog
        .create_branch(branch, generation(2), Some(CommitVersion::new(4)))
        .expect("recreate");

    assert_eq!(
        catalog.replace_active_branch_state_with_descriptor(old_descriptor, old_state),
        Err(LifecycleError::BranchNotWritable {
            branch_id: branch,
            state: "stale branch descriptor",
        })
    );
}

#[test]
fn stale_descriptor_rejects_after_intervening_branch_mutation() {
    let branch = branch_id(99);
    let mut catalog = catalog_with_branch(branch, generation(1));
    let old_state = owned_state(branch, &[put_row(branch, 2, b"descriptor-cas", b"old")]);
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            old_state.clone(),
        )
        .expect("old state");
    let old_descriptor = catalog.lookup(branch).expect("old descriptor");
    catalog
        .branch_state_mut(branch, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("state")
        .append_committed_row(put_row(branch, 3, b"descriptor-cas", b"new"))
        .expect("append newer row");

    assert_eq!(
        catalog.replace_active_branch_state_with_descriptor(old_descriptor, old_state),
        Err(LifecycleError::BranchNotWritable {
            branch_id: branch,
            state: "stale branch descriptor",
        })
    );
}

#[test]
fn new_generation_does_not_see_old_rows() {
    let branch = branch_id(50);
    let key = physical_key(branch, b"new-generation");
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .branch_state_mut(branch, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("state")
        .append_committed_row(put_row(branch, 2, b"new-generation", b"old"))
        .expect("append");
    let old_view = catalog.capture_read_view(branch).expect("old view");
    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");
    catalog
        .create_branch(branch, generation(2), Some(CommitVersion::new(4)))
        .expect("recreate");

    assert!(catalog
        .capture_read_view(branch)
        .expect("new view")
        .latest(&key)
        .expect("new read")
        .is_none());
    assert_eq!(
        old_view
            .latest(&key)
            .expect("old read")
            .expect("old row")
            .row()
            .value(),
        b"old"
    );
}

#[test]
fn pinned_view_records_generation_at_capture() {
    let branch = branch_id(110);
    let mut catalog = catalog_with_branch(branch, generation(7));
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(7)),
            owned_state(branch, &[put_row(branch, 2, b"pin-gen-capture", b"value")]),
        )
        .expect("replace");
    let pin = catalog.pin_reachability(branch).expect("pin");

    assert_eq!(pin.descriptor().generation(), generation(7));
    assert_eq!(pin.descriptor().branch_id(), branch);
}

#[test]
fn pinned_view_inherited_layer_rows_remain_readable() {
    let parent = branch_id(111);
    let child = branch_id(112);
    let child_key = physical_key(child, b"inherited-pin");
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(parent, &[put_row(parent, 3, b"inherited-pin", b"parent")]),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, child, generation(1), None)
        .expect("fork child");
    let view = catalog.capture_read_view(child).expect("child view");
    // Verify reads through inherited layer survive after capture.
    catalog
        .delete_branch(
            child,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(4)),
        )
        .expect("delete child");

    assert_eq!(
        view.latest(&child_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"parent"
    );
}

#[test]
fn pinned_view_materialized_rows_remain_readable() {
    let parent = branch_id(113);
    let child = branch_id(114);
    let child_key = physical_key(child, b"materialized-pin");
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                parent,
                &[put_row(parent, 3, b"materialized-pin", b"parent")],
            ),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, child, generation(1), None)
        .expect("fork child");
    // Materialize the inherited layer into the child's own state.
    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .materialize_inherited_layer(
            &BranchMaterializationRequest::new(child, 0, "branch-lifecycle-mat-pin")
                .expect("materialization request"),
        )
        .expect("materialize");
    let view = catalog.capture_read_view(child).expect("child view");
    // Now delete; the pinned view must still see the materialized rows.
    catalog
        .delete_branch(
            child,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(4)),
        )
        .expect("delete child");

    assert_eq!(
        view.latest(&child_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"parent"
    );
}

#[test]
fn delete_branch_release_facts_name_inherited_tables() {
    let parent = branch_id(150);
    let child = branch_id(151);
    let mut catalog = catalog_with_branch(parent, generation(1));
    // Parent gets an owned table.
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(parent, &[put_row(parent, 2, b"release-owned", b"parent")]),
        )
        .expect("seed parent");
    // The child inherits the parent's table as a layer.
    catalog
        .fork_current(parent, child, generation(1), None)
        .expect("fork");

    let outcome = catalog
        .delete_branch(
            child,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete child");

    // Delete must surface the child's removed refs, the inherited layer
    // among them.
    let removed_kinds: std::collections::BTreeSet<&'static str> = outcome
        .release_plan()
        .removed_refs()
        .iter()
        .map(|r| match r.reference_kind() {
            crate::branch::facts::BranchTableReferenceKind::Owned => "owned",
            crate::branch::facts::BranchTableReferenceKind::Inherited { .. } => "inherited",
            crate::branch::facts::BranchTableReferenceKind::Replacement { .. } => "replacement",
            crate::branch::facts::BranchTableReferenceKind::MaterializingSource { .. } => {
                "materializing"
            }
        })
        .collect();
    assert!(removed_kinds.contains("inherited"));
}

#[test]
fn delete_branch_release_facts_feed_retention() {
    // Catalog-level: a delete on a branch with owned tables produces a
    // release plan whose `removed_refs` is non-empty and references the
    // deleted branch_id. This is the contract the durable runtime's
    // `pending_releases` buffer relies on.
    let branch = branch_id(152);
    let mut catalog = catalog_with_branch(branch, generation(1));
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(branch, &[put_row(branch, 2, b"retention-feed", b"value")]),
        )
        .expect("seed");

    let outcome = catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");

    assert_eq!(outcome.release_plan().released_branch_id(), branch);
    assert!(!outcome.release_plan().removed_refs().is_empty());
    assert!(!outcome.release_plan().releasable_tables().is_empty());
}

#[test]
fn shared_table_delete_candidate_is_blocked_by_other_branch() {
    // A shared table (parent + forked child both reference it). Deleting
    // the child must NOT release the shared table — parent still
    // references it, so the table appears in `protected_tables`, not
    // `releasable_tables`.
    let parent = branch_id(153);
    let child = branch_id(154);
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(parent, &[put_row(parent, 2, b"shared-table", b"value")]),
        )
        .expect("seed parent");
    catalog
        .fork_current(parent, child, generation(1), None)
        .expect("fork child");

    let outcome = catalog
        .delete_branch(
            child,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete child");

    assert_eq!(outcome.release_plan().released_branch_id(), child);
    // The inherited table identity is still referenced by parent, so it
    // must be in protected_tables and not in releasable_tables.
    assert!(outcome.release_plan().releasable_tables().is_empty());
    assert!(!outcome.release_plan().protected_tables().is_empty());
}

/// Truth table for `branch_is_deleted` — the predicate behind the maintenance
/// enqueue/delete race cancels: only a surviving descriptor with status Deleted
/// answers true; live and absent branches answer false (their errors keep their
/// own semantics at whichever accessor hits them).
#[test]
fn branch_is_deleted_answers_only_for_surviving_deleted_descriptors() {
    let branch = branch_id(6);
    let absent = branch_id(7);
    let mut catalog = catalog_with_branch(branch, generation(1));

    assert!(
        !catalog.branch_is_deleted(branch),
        "a live branch is not deleted",
    );
    assert!(
        !catalog.branch_is_deleted(absent),
        "an absent branch is not deleted",
    );

    catalog
        .delete_branch(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete");

    assert!(
        catalog.branch_is_deleted(branch),
        "a surviving Deleted descriptor answers true",
    );
    assert!(
        !catalog.branch_is_deleted(absent),
        "absence stays false after unrelated deletes",
    );
}
