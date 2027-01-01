use super::*;

#[test]
fn fork_current_missing_source_rejects_before_destination_mutation() {
    let source = branch_id(26);
    let child = branch_id(27);
    let mut catalog = LifecycleBranchCatalog::new(BranchRuntimeConfig::default()).expect("catalog");

    assert_eq!(
        catalog.fork_current(source, child, generation(1), None),
        Err(LifecycleError::BranchNotFound { branch_id: source })
    );
    assert_eq!(
        catalog.lookup(child),
        Err(LifecycleError::BranchNotFound { branch_id: child })
    );
}

#[test]
fn fork_current_existing_destination_rejects() {
    let source = branch_id(28);
    let child = branch_id(29);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .create_branch(child, generation(1), None)
        .expect("create child");

    assert_eq!(
        catalog.fork_current(source, child, generation(1), None),
        Err(LifecycleError::BranchAlreadyExists { branch_id: child })
    );
}

// The catalog API does not expose a "registered-but-empty" destination state:
// `create_branch` immediately registers the descriptor, and any subsequent fork
// attempt against that branch_id hits the "already exists" guard regardless of
// whether the destination has rows. This test exercises that the existing
// destination's rows are preserved when fork rejects — proving the rejection
// is non-destructive.
#[test]
fn fork_current_existing_destination_with_rows_rejects_without_overwrite() {
    let source = branch_id(64);
    let child = branch_id(65);
    let child_key = physical_key(child, b"nonempty-destination");
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .create_branch(child, generation(1), None)
        .expect("create child");
    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .append_committed_row(put_row(child, 2, b"nonempty-destination", b"row"))
        .expect("append");

    assert_eq!(
        catalog.fork_current(source, child, generation(1), None),
        Err(LifecycleError::BranchAlreadyExists { branch_id: child })
    );
    assert_eq!(
        catalog
            .capture_read_view(child)
            .expect("child view")
            .latest(&child_key)
            .expect("child read")
            .expect("row preserved")
            .row()
            .value(),
        b"row"
    );
}

#[test]
fn fork_current_inherits_owned_tables_without_copying_objects() {
    let source = branch_id(6);
    let child = branch_id(7);
    let mut catalog = catalog_with_branch(source, generation(1));
    let source_state = owned_state(source, &[put_row(source, 4, b"fork-key", b"parent")]);
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            source_state,
        )
        .expect("replace source");

    let outcome = catalog
        .fork_current(source, child, generation(1), None)
        .expect("fork current");

    assert_eq!(outcome.source_branch_id(), source);
    assert_eq!(outcome.descriptor().branch_id(), child);
    assert_eq!(outcome.inherited_layer_count(), 1);
    assert_eq!(outcome.inherited_table_count(), 1);
    assert_eq!(
        outcome
            .descriptor()
            .parent()
            .expect("parent")
            .source_branch_id(),
        source
    );
    assert_eq!(
        outcome
            .descriptor()
            .parent()
            .expect("parent")
            .fork_version(),
        CommitVersion::new(4)
    );
    let child_key = physical_key(child, b"fork-key");
    assert_eq!(
        catalog
            .capture_read_view(child)
            .expect("child view")
            .latest(&child_key)
            .expect("child read")
            .expect("inherited row")
            .row()
            .value(),
        b"parent"
    );
}

#[test]
fn fork_current_inherited_rows_are_visible_in_child() {
    let source = branch_id(81);
    let child = branch_id(82);
    let child_key = physical_key(child, b"inherited-visible");
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                source,
                &[put_row(source, 4, b"inherited-visible", b"source")],
            ),
        )
        .expect("replace source");

    catalog
        .fork_current(source, child, generation(1), None)
        .expect("fork");

    assert_eq!(
        catalog
            .capture_read_view(child)
            .expect("child view")
            .latest(&child_key)
            .expect("child read")
            .expect("inherited row")
            .row()
            .value(),
        b"source"
    );
}

#[test]
fn fork_current_records_source_branch_and_fork_version() {
    let source = branch_id(83);
    let child = branch_id(84);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 11, b"fork-version", b"source")]),
        )
        .expect("replace source");

    let outcome = catalog
        .fork_current(source, child, generation(1), None)
        .expect("fork");

    assert_eq!(outcome.source_branch_id(), source);
    assert_eq!(outcome.fork_version(), CommitVersion::new(11));
    assert_eq!(
        outcome
            .descriptor()
            .parent()
            .expect("parent")
            .source_branch_id(),
        source
    );
    assert_eq!(
        outcome
            .descriptor()
            .parent()
            .expect("parent")
            .fork_version(),
        CommitVersion::new(11)
    );
}

#[test]
fn fork_current_reachability_facts_include_shared_tables() {
    let source = branch_id(66);
    let child = branch_id(67);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 4, b"shared-reach", b"parent")]),
        )
        .expect("replace source");
    catalog
        .fork_current(source, child, generation(1), None)
        .expect("fork");

    let child_snapshot = catalog
        .branch_state(child)
        .expect("child state")
        .reachability_snapshot()
        .expect("reachability");

    assert_eq!(child_snapshot.table_refs().len(), 1);
    let table_ref = &child_snapshot.table_refs()[0];
    assert_eq!(table_ref.owner_branch_id(), child);
    assert_eq!(table_ref.table_branch_id(), source);
    assert_eq!(
        table_ref.reference_kind(),
        BranchTableReferenceKind::Inherited {
            source_branch_id: source,
            fork_version: CommitVersion::new(4),
            layer_index: 0,
        }
    );
}

#[test]
fn fork_current_works_from_materialized_replacement_tables() {
    let source = branch_id(85);
    let child = branch_id(86);
    let grandchild = branch_id(87);
    let grandchild_key = physical_key(grandchild, b"materialized-source");
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                source,
                &[put_row(source, 4, b"materialized-source", b"source")],
            ),
        )
        .expect("replace source");
    catalog
        .fork_current(source, child, generation(1), None)
        .expect("fork child");
    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .materialize_inherited_layer(
            &BranchMaterializationRequest::new(child, 0, "branch-lifecycle-materialized-source")
                .expect("materialization request"),
        )
        .expect("materialize");

    let outcome = catalog
        .fork_current(child, grandchild, generation(1), None)
        .expect("fork grandchild");

    assert_eq!(outcome.source_branch_id(), child);
    assert_eq!(outcome.inherited_layer_count(), 1);
    assert_eq!(
        catalog
            .capture_read_view(grandchild)
            .expect("grandchild view")
            .latest(&grandchild_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"source"
    );
}

#[test]
fn fork_current_preserves_inherited_chain_order() {
    let parent = branch_id(88);
    let child = branch_id(89);
    let grandchild = branch_id(90);
    let grandchild_key = physical_key(grandchild, b"chain-order");
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(parent, &[put_row(parent, 4, b"chain-order", b"parent")]),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, child, generation(1), None)
        .expect("fork child");
    catalog
        .fork_current(child, grandchild, generation(1), None)
        .expect("fork grandchild");

    let snapshot = catalog
        .branch_state(grandchild)
        .expect("grandchild state")
        .reachability_snapshot()
        .expect("reachability");
    assert_eq!(snapshot.table_refs().len(), 1);
    assert_eq!(
        catalog
            .capture_read_view(grandchild)
            .expect("view")
            .latest(&grandchild_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"parent"
    );
}

#[test]
fn fork_current_source_with_active_rows_is_rejected_explicitly() {
    let source = branch_id(8);
    let child = branch_id(9);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .branch_state_mut(source, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("state")
        .append_committed_row(put_row(source, 1, b"active", b"row"))
        .expect("append");

    assert_eq!(
        catalog.fork_current(source, child, generation(1), None),
        Err(LifecycleError::SourceHasUnflushedRows { branch_id: source })
    );
    assert_eq!(
        catalog.lookup(child),
        Err(LifecycleError::BranchNotFound { branch_id: child })
    );
}

#[test]
fn fork_current_child_local_row_shadows_inherited_row() {
    let source = branch_id(30);
    let child = branch_id(31);
    let key = physical_key(child, b"shadow");
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 4, b"shadow", b"parent")]),
        )
        .expect("replace source");
    catalog
        .fork_current(source, child, generation(1), None)
        .expect("fork");
    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .append_committed_row(put_row(child, 5, b"shadow", b"child"))
        .expect("append child");

    assert_eq!(
        catalog
            .capture_read_view(child)
            .expect("child view")
            .latest(&key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"child"
    );
}

#[test]
fn fork_current_source_later_write_does_not_change_child_view() {
    let source = branch_id(32);
    let child = branch_id(33);
    let child_key = physical_key(child, b"stable-child");
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 4, b"stable-child", b"parent")]),
        )
        .expect("replace source");
    catalog
        .fork_current(source, child, generation(1), None)
        .expect("fork");
    catalog
        .branch_state_mut(source, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("source state")
        .append_committed_row(put_row(source, 5, b"stable-child", b"later"))
        .expect("append source");

    assert_eq!(
        catalog
            .capture_read_view(child)
            .expect("child view")
            .latest(&child_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"parent"
    );
}

#[test]
fn fork_at_history_child_excludes_rows_after_requested_version() {
    let source = branch_id(10);
    let child = branch_id(11);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                source,
                &[
                    put_row(source, 2, b"history-key", b"old"),
                    put_row(source, 5, b"history-key", b"new"),
                ],
            ),
        )
        .expect("replace source");

    let outcome = catalog
        .fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(2),
            CommitVersion::new(1),
            None,
        )
        .expect("fork at retained version");

    assert_eq!(outcome.fork_version(), CommitVersion::new(2));
    // fork-cow.2: the source's rows are sealed in owned tables and V (= 2) is fully durable, so this
    // fork is copy-on-write — the child references the source's owned tables through one inherited layer
    // instead of materializing the `<= V` rows into its own tables.
    assert_eq!(outcome.inherited_layer_count(), 1);
    assert!(outcome.inherited_table_count() >= 1);
    assert_eq!(
        catalog
            .branch_state(child)
            .expect("child state")
            .owned_table_count(),
        0,
        "a copy-on-write fork child materializes no tables of its own",
    );
    let child_key = physical_key(child, b"history-key");
    let child_view = catalog.capture_read_view(child).expect("child view");
    assert_eq!(
        child_view
            .latest(&child_key)
            .expect("child read")
            .expect("old visible")
            .row()
            .value(),
        b"old"
    );
    let child_history = child_view
        .history(&child_key, BranchHistoryOptions::all())
        .expect("child history");
    assert_eq!(child_history.len(), 1);
    assert_eq!(
        child_history[0].row().commit_version(),
        CommitVersion::new(2)
    );
}

#[test]
fn fork_at_history_falls_back_to_materialization_for_unsealed_in_fork_rows() {
    // Gate: when a `<= V` row is still in the source's active memtable (not yet sealed into an owned
    // table), an inherited layer cannot reference it — so the fork must materialize instead of COW.
    let source = branch_id(12);
    let child = branch_id(13);
    let mut catalog = catalog_with_branch(source, generation(1));
    {
        let src = catalog
            .branch_state_mut(source, CommitBranchGenerationGuard::exact(generation(1)))
            .expect("source state");
        src.append_committed_row(put_row(source, 2, b"history-key", b"old"))
            .expect("append v2");
        src.append_committed_row(put_row(source, 5, b"history-key", b"new"))
            .expect("append v5");
    }

    let outcome = catalog
        .fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(2),
            CommitVersion::new(1),
            None,
        )
        .expect("fork at retained version");

    // The in-fork row (v2) is unsealed, so the fork materializes: no inherited layer, and the child
    // owns its own tables.
    assert_eq!(outcome.inherited_layer_count(), 0);
    assert_eq!(outcome.inherited_table_count(), 0);
    assert!(
        catalog
            .branch_state(child)
            .expect("child state")
            .owned_table_count()
            > 0,
        "the materialization fallback gives the child its own tables",
    );
    // Read equivalence still holds on the fallback path: the child sees v2, not v5.
    let child_key = physical_key(child, b"history-key");
    let child_view = catalog.capture_read_view(child).expect("child view");
    assert_eq!(
        child_view
            .latest(&child_key)
            .expect("child read")
            .expect("old visible")
            .row()
            .value(),
        b"old"
    );
    let child_history = child_view
        .history(&child_key, BranchHistoryOptions::all())
        .expect("child history");
    assert_eq!(child_history.len(), 1);
    assert_eq!(
        child_history[0].row().commit_version(),
        CommitVersion::new(2)
    );
}

// Fork-timeline inheritance contract. The inherited-layer read path uses
// `BranchEffectiveReadBound::for_inherited_layer`, which caps
// `AtTimestamp(T)` reads at `(fork_version, T)`. Per-row commit_timestamp
// drives timestamp matching. The three tests below pin the contract:
// - reads at T < fork return the parent's row through the inherited layer,
// - reads at T inside the child's own commits return the child's row,
// - parent post-fork commits are invisible to the child.

#[test]
fn forked_branch_at_timestamp_before_fork_returns_parent_row() {
    let source = branch_id(120);
    let child = branch_id(121);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state_with_timestamp_coverage(
                source,
                &[
                    put_row(source, 1, b"history-key", b"v1"),
                    put_row(source, 5, b"history-key", b"v5"),
                ],
                BranchTimestampCoverage::complete(),
            ),
        )
        .expect("replace source");

    // Fork at version 5 so the child inherits both v1 and v5 in the
    // parent's inherited layer.
    catalog
        .fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(5),
            CommitVersion::new(1),
            None,
        )
        .expect("fork at retained version");

    // Give the child the same timestamp coverage as the parent so
    // `AtTimestamp` reads can resolve without an
    // InsufficientTimestampHistory error.
    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .set_timestamp_coverage(BranchTimestampCoverage::complete());

    let child_key = physical_key(child, b"history-key");
    let child_view = catalog.capture_read_view(child).expect("child view");
    // Pre-fork timestamp 300 micros sits between v1 (100) and v5 (500);
    // the inherited-layer read returns the v1 row.
    let row = child_view
        .read_point(
            &child_key,
            BranchReadBound::at_timestamp(Timestamp::from_micros(300)),
        )
        .expect("read")
        .expect("inherited v1 row");
    assert_eq!(row.row().commit_version(), CommitVersion::new(1));
    assert_eq!(row.row().value(), b"v1");
}

#[test]
fn forked_branch_at_timestamp_after_fork_returns_child_row() {
    let source = branch_id(122);
    let child = branch_id(123);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state_with_timestamp_coverage(
                source,
                &[put_row(source, 5, b"history-key", b"parent-v5")],
                BranchTimestampCoverage::complete(),
            ),
        )
        .expect("replace source");

    catalog
        .fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(5),
            CommitVersion::new(1),
            None,
        )
        .expect("fork at retained version");

    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .set_timestamp_coverage(BranchTimestampCoverage::complete());
    // Child commits its own row at version 12 (timestamp 1200 micros).
    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .append_committed_row(put_row(child, 12, b"history-key", b"child-v12"))
        .expect("append child");

    let child_key = physical_key(child, b"history-key");
    let child_view = catalog.capture_read_view(child).expect("child view");
    // At timestamp 1300 micros (post-child-commit), the child's own v12
    // row is the latest visible.
    let row = child_view
        .read_point(
            &child_key,
            BranchReadBound::at_timestamp(Timestamp::from_micros(1300)),
        )
        .expect("read")
        .expect("child v12 row");
    assert_eq!(row.row().commit_version(), CommitVersion::new(12));
    assert_eq!(row.row().value(), b"child-v12");
}

#[test]
fn forked_branch_isolated_from_parent_post_fork_commits() {
    let source = branch_id(124);
    let child = branch_id(125);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state_with_timestamp_coverage(
                source,
                &[put_row(source, 5, b"history-key", b"parent-v5")],
                BranchTimestampCoverage::complete(),
            ),
        )
        .expect("replace source");

    catalog
        .fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(5),
            CommitVersion::new(1),
            None,
        )
        .expect("fork at retained version");

    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .set_timestamp_coverage(BranchTimestampCoverage::complete());
    catalog
        .branch_state_mut(child, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("child state")
        .append_committed_row(put_row(child, 12, b"history-key", b"child-v12"))
        .expect("append child");

    // Parent commits a NEW row at version 15 (timestamp 1500 micros) AFTER
    // the fork. The fork_version (5) caps the child's view of the parent's
    // inherited layer; the parent's v15 row is post-fork and invisible.
    catalog
        .branch_state_mut(source, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("source state")
        .append_committed_row(put_row(source, 15, b"history-key", b"parent-v15"))
        .expect("append source");

    let child_key = physical_key(child, b"history-key");
    let child_view = catalog.capture_read_view(child).expect("child view");
    // Timestamp 1600 micros is post-parent-v15. The child's read still
    // returns the child's own v12 row because the parent's post-fork
    // commit cannot enter the child's view (the inherited-layer read is
    // capped at fork_version=5; the parent's v15 exceeds the cap).
    let row = child_view
        .read_point(
            &child_key,
            BranchReadBound::at_timestamp(Timestamp::from_micros(1600)),
        )
        .expect("read")
        .expect("child v12 row stays visible");
    assert_eq!(row.row().commit_version(), CommitVersion::new(12));
    assert_eq!(row.row().value(), b"child-v12");
}

#[test]
fn fork_at_history_child_includes_rows_at_requested_version() {
    let source = branch_id(91);
    let child = branch_id(92);
    let child_key = physical_key(child, b"boundary-include");
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                source,
                &[
                    put_row(source, 2, b"boundary-include", b"old"),
                    put_row(source, 5, b"boundary-include", b"boundary"),
                    put_row(source, 8, b"boundary-include", b"new"),
                ],
            ),
        )
        .expect("replace source");

    catalog
        .fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(5),
            CommitVersion::new(1),
            None,
        )
        .expect("fork at boundary");

    assert_eq!(
        catalog
            .capture_read_view(child)
            .expect("child view")
            .latest(&child_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"boundary"
    );
}

#[test]
fn fork_at_history_retained_version_succeeds() {
    let source = branch_id(68);
    let child = branch_id(69);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 7, b"retained", b"value")]),
        )
        .expect("replace source");

    let outcome = catalog
        .fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(7),
            CommitVersion::new(7),
            None,
        )
        .expect("fork at retained floor");

    assert_eq!(outcome.fork_version(), CommitVersion::new(7));
}

#[test]
fn fork_at_history_visible_latest_matches_current_fork() {
    let source = branch_id(70);
    let current_child = branch_id(71);
    let history_child = branch_id(72);
    let current_key = physical_key(current_child, b"latest-match");
    let history_key = physical_key(history_child, b"latest-match");
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 7, b"latest-match", b"value")]),
        )
        .expect("replace source");
    catalog
        .fork_current(source, current_child, generation(1), None)
        .expect("current fork");
    catalog
        .fork_at_retained_version(
            source,
            history_child,
            generation(1),
            CommitVersion::new(7),
            CommitVersion::new(1),
            None,
        )
        .expect("history fork");

    let current_value = catalog
        .capture_read_view(current_child)
        .expect("current view")
        .latest(&current_key)
        .expect("current read")
        .expect("current row")
        .row()
        .value()
        .to_vec();
    let history_value = catalog
        .capture_read_view(history_child)
        .expect("history view")
        .latest(&history_key)
        .expect("history read")
        .expect("history row")
        .row()
        .value()
        .to_vec();

    assert_eq!(current_value, history_value);
}

#[test]
fn fork_at_history_after_visible_version_rejects() {
    let source = branch_id(34);
    let child = branch_id(35);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 2, b"after-visible", b"value")]),
        )
        .expect("replace source");

    assert_eq!(
        catalog.fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(3),
            CommitVersion::new(1),
            None
        ),
        Err(LifecycleError::BranchHistoryUnavailable {
            branch_id: source,
            reason: "requested fork version is newer than visible branch version",
        })
    );
}

#[test]
fn fork_at_history_source_deleted_before_capture_rejects() {
    let source = branch_id(73);
    let child = branch_id(74);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .delete_branch(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(1)),
        )
        .expect("delete source");

    assert_eq!(
        catalog.fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(1),
            CommitVersion::new(1),
            None
        ),
        Err(LifecycleError::BranchNotWritable {
            branch_id: source,
            state: "deleted",
        })
    );
}

#[test]
fn fork_at_history_destination_generation_guard_is_enforced() {
    let source = branch_id(75);
    let child = branch_id(76);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 2, b"dest-generation", b"value")]),
        )
        .expect("replace source");
    catalog
        .create_branch(child, generation(1), None)
        .expect("create destination");
    catalog
        .delete_branch(
            child,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(3)),
        )
        .expect("delete destination");

    assert_eq!(
        catalog.fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(2),
            CommitVersion::new(1),
            None
        ),
        Err(LifecycleError::BranchGenerationMismatch {
            branch_id: child,
            expected: 2,
            actual: 1,
        })
    );
}

#[test]
fn fork_at_history_from_inherited_source_includes_visible_parent_row() {
    let parent = branch_id(36);
    let child = branch_id(37);
    let grandchild = branch_id(38);
    let grandchild_key = physical_key(grandchild, b"inherited-history");
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                parent,
                &[
                    put_row(parent, 2, b"inherited-history", b"old"),
                    put_row(parent, 5, b"inherited-history", b"new"),
                ],
            ),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, child, generation(1), None)
        .expect("fork child");

    catalog
        .fork_at_retained_version(
            child,
            grandchild,
            generation(1),
            CommitVersion::new(2),
            CommitVersion::new(1),
            None,
        )
        .expect("fork grandchild");

    let view = catalog.capture_read_view(grandchild).expect("view");
    assert_eq!(
        view.latest(&grandchild_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"old"
    );
    assert_eq!(
        view.history(&grandchild_key, BranchHistoryOptions::all())
            .expect("history")
            .len(),
        1
    );
}

#[test]
fn fork_at_history_tombstone_at_boundary_is_preserved() {
    let source = branch_id(39);
    let child = branch_id(40);
    let child_key = physical_key(child, b"tombstone-history");
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                source,
                &[
                    put_row(source, 2, b"tombstone-history", b"value"),
                    tombstone_row(source, 4, b"tombstone-history"),
                    put_row(source, 6, b"tombstone-history", b"newer"),
                ],
            ),
        )
        .expect("replace source");

    catalog
        .fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(4),
            CommitVersion::new(1),
            None,
        )
        .expect("fork");

    let view = catalog.capture_read_view(child).expect("view");
    assert!(view.latest(&child_key).expect("read").is_none());
    let history = view
        .history(&child_key, BranchHistoryOptions::all())
        .expect("history");
    assert_eq!(history.len(), 2);
    assert!(history[0].row().is_tombstone());
}

#[test]
fn fork_at_history_below_retained_floor_rejects() {
    let source = branch_id(12);
    let child = branch_id(13);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 2, b"history-floor", b"value")]),
        )
        .expect("replace source");

    assert_eq!(
        catalog.fork_at_retained_version(
            source,
            child,
            generation(1),
            CommitVersion::new(1),
            CommitVersion::new(2),
            None
        ),
        Err(LifecycleError::BranchHistoryUnavailable {
            branch_id: source,
            reason: "requested fork version is below retained history",
        })
    );
    assert_eq!(
        catalog.lookup(child),
        Err(LifecycleError::BranchNotFound { branch_id: child })
    );
}

#[test]
fn fork_at_history_missing_timestamp_coverage_rejects() {
    let source = branch_id(100);
    let child = branch_id(101);
    let mut catalog = catalog_with_branch(source, generation(1));
    // Default state from owned_state has BranchTimestampCoverage::Unknown.
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 5, b"ts-missing", b"value")]),
        )
        .expect("replace source");

    assert_eq!(
        catalog.fork_at_retained_timestamp(
            source,
            child,
            generation(1),
            Timestamp::from_micros(500),
            CommitVersion::new(1),
            None
        ),
        Err(LifecycleError::InsufficientTimestampHistory {
            branch_id: source,
            reason: "branch has no retained timestamp coverage",
        })
    );
    assert_eq!(
        catalog.lookup(child),
        Err(LifecycleError::BranchNotFound { branch_id: child })
    );
}

#[test]
fn fork_at_history_below_timestamp_coverage_rejects() {
    let source = branch_id(102);
    let child = branch_id(103);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state_with_timestamp_coverage(
                source,
                &[put_row(source, 5, b"ts-floor", b"value")],
                BranchTimestampCoverage::complete_since(Timestamp::from_micros(400)),
            ),
        )
        .expect("replace source");

    assert_eq!(
        catalog.fork_at_retained_timestamp(
            source,
            child,
            generation(1),
            Timestamp::from_micros(200),
            CommitVersion::new(1),
            None
        ),
        Err(LifecycleError::InsufficientTimestampHistory {
            branch_id: source,
            reason: "requested timestamp is below retained timestamp coverage",
        })
    );
}

#[test]
fn fork_at_history_timestamp_lookup_uses_timeline_tiebreaker() {
    let source = branch_id(104);
    let child = branch_id(105);
    let child_key = physical_key(child, b"timeline-tiebreaker");
    let mut catalog = catalog_with_branch(source, generation(1));
    // Two commits share commit_timestamp by design (storage allows
    // colocated timestamps; commit version is the timeline tiebreaker).
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state_with_timestamp_coverage(
                source,
                &[
                    StorageRow::put(
                        physical_key(source, b"timeline-tiebreaker"),
                        CommitVersion::new(3),
                        Timestamp::from_micros(300),
                        Timestamp::EPOCH,
                        b"older".to_vec(),
                    ),
                    StorageRow::put(
                        physical_key(source, b"timeline-tiebreaker"),
                        CommitVersion::new(5),
                        Timestamp::from_micros(300),
                        Timestamp::EPOCH,
                        b"newer".to_vec(),
                    ),
                    // Row past the fork timestamp must not appear.
                    put_row(source, 9, b"timeline-tiebreaker", b"future"),
                ],
                BranchTimestampCoverage::complete(),
            ),
        )
        .expect("replace source");

    let outcome = catalog
        .fork_at_retained_timestamp(
            source,
            child,
            generation(1),
            Timestamp::from_micros(300),
            CommitVersion::new(1),
            None,
        )
        .expect("fork at timestamp");

    // Resolved fork version is the highest commit at or before the timestamp.
    assert_eq!(outcome.fork_version(), CommitVersion::new(5));
    assert_eq!(
        catalog
            .capture_read_view(child)
            .expect("child view")
            .latest(&child_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"newer"
    );
}

#[test]
fn fork_at_history_no_rows_at_or_before_timestamp_rejects() {
    let source = branch_id(106);
    let child = branch_id(107);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state_with_timestamp_coverage(
                source,
                &[StorageRow::put(
                    physical_key(source, b"future"),
                    CommitVersion::new(5),
                    Timestamp::from_micros(1_000),
                    Timestamp::EPOCH,
                    b"value".to_vec(),
                )],
                BranchTimestampCoverage::complete(),
            ),
        )
        .expect("replace source");

    assert_eq!(
        catalog.fork_at_retained_timestamp(
            source,
            child,
            generation(1),
            Timestamp::from_micros(500),
            CommitVersion::new(1),
            None
        ),
        Err(LifecycleError::InsufficientTimestampHistory {
            branch_id: source,
            reason: "branch has no rows at or before requested timestamp",
        })
    );
}

#[test]
fn pinned_view_survives_source_branch_delete_after_fork() {
    let parent = branch_id(108);
    let child = branch_id(109);
    let child_key = physical_key(child, b"survives-source-delete");
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                parent,
                &[put_row(parent, 3, b"survives-source-delete", b"parent")],
            ),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, child, generation(1), None)
        .expect("fork child");
    let view = catalog.capture_read_view(child).expect("child view");
    // Delete the source (parent) branch — child's pinned view must keep
    // serving inherited rows because the inherited layer is retained via
    // child reachability, not parent reachability.
    catalog
        .delete_branch(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(4)),
        )
        .expect("delete parent");

    assert_eq!(
        view.latest(&child_key)
            .expect("read")
            .expect("row")
            .row()
            .value(),
        b"parent"
    );
}

fn retained_index(
    catalog: &LifecycleBranchCatalog,
    branch: BranchId,
) -> std::sync::Arc<crate::timeline_index::RetainedCommitTimeline> {
    std::sync::Arc::clone(
        catalog
            .branch_state(branch)
            .expect("branch state")
            .retained_timeline(),
    )
}

/// The timeline entry of a commit `put_row` wrote at `version`.
fn retained_entry(version: u64) -> crate::timeline_index::RetainedTimelineEntry {
    crate::timeline_index::RetainedTimelineEntry::new(
        CommitVersion::new(version),
        Timestamp::from_micros(version * 100),
    )
}

/// Folds every inherited layer of `branch` into its own tables: a layer-less
/// child that owns its pre-fork rows, the shape a materialized fork child (and
/// a 1.2.8 durable copy) recovers with. #3913: a fork of a fork no longer
/// copies, so this is how a test gets one.
fn materialize_every_layer(catalog: &mut LifecycleBranchCatalog, branch: BranchId) {
    let state = catalog
        .branch_state_mut(branch, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("branch state");
    // Each pass retires one layer, so the chain's depth bounds the passes.
    let depth = state.inherited_layer_count();
    for pass in 0..depth {
        state
            .materialize_inherited_layer(
                &BranchMaterializationRequest::new(
                    branch,
                    0,
                    format!("branch-lifecycle-materialize-{pass}"),
                )
                .expect("materialization request"),
            )
            .expect("materialize");
    }
    assert_eq!(
        state.inherited_layer_count(),
        0,
        "each materialization retires one layer"
    );
}

fn create_with_row(catalog: &mut LifecycleBranchCatalog, branch: BranchId, version: u64) {
    catalog
        .create_branch(branch, generation(1), None)
        .expect("create branch");
    catalog
        .replace_active_branch_state(
            branch,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(branch, &[put_row(branch, version, b"k", b"v")]),
        )
        .expect("replace branch state");
}

/// #3766: recovery's post-replay pass checks every fork child's timeline
/// against its parent's, including one a checkpoint group already completed.
/// A group saved while the child lacked its inherited history takes that
/// history in, and the child then proves it. A grandchild listed before its
/// parent settles after it, from the repaired chain.
#[test]
fn test_recovery_checks_each_fork_child_against_its_parent() {
    use crate::timeline_index::TimelineProvenance;
    let source = branch_id(91);
    let grandchild = branch_id(93);
    let child = branch_id(95);
    let mut catalog = catalog_with_branch(source, generation(1));
    catalog
        .replace_active_branch_state(
            source,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(source, &[put_row(source, 4, b"fork-key", b"parent")]),
        )
        .expect("replace source");
    catalog
        .fork_current(source, child, generation(1), None)
        .expect("fork child");
    catalog
        .fork_current(child, grandchild, generation(1), None)
        .expect("fork grandchild");

    // Checkpoint groups completed the source and the child before the pass.
    // The child's was saved while it lacked its inherited history.
    let inherited = retained_entry(4);
    let own = retained_entry(6);
    retained_index(&catalog, source).seed_from_scan(
        &[inherited],
        TimelineProvenance::CheckpointGroup {
            through: CommitVersion::new(4),
        },
    );
    retained_index(&catalog, child).seed_from_scan(
        &[own],
        TimelineProvenance::CheckpointGroup {
            through: CommitVersion::new(6),
        },
    );

    crate::lifecycle::durable::complete_branch_timelines_after_replay(&catalog)
        .expect("post-replay pass");
    for (branch, expected) in [(child, vec![inherited, own]), (grandchild, vec![inherited])] {
        let index = retained_index(&catalog, branch);
        assert_eq!(
            index.provenance(),
            Some(TimelineProvenance::ParentChain),
            "{branch:?}"
        );
        assert_eq!(
            index.materialized_entries(None),
            Some(expected),
            "{branch:?}"
        );
    }
}

/// #3790: a fork child whose parent was deleted has no parent chain to check
/// against, so it completes from its rows, its own and those its inherited
/// layers serve, and proves its history. It settles in the same passes as its
/// siblings, so its own children settle on that proven chain: one reopened
/// before its parent chain seeded it, and a layer-less (eager) one. A child
/// whose parentless parent recovery completed from its rows in the same pass
/// seeds from that chain.
#[test]
fn test_recovery_completes_the_children_of_a_deleted_parent_from_their_rows() {
    use crate::timeline_index::TimelineProvenance;
    let lost = branch_id(97);
    let orphan = branch_id(98);
    let orphan_child = branch_id(99);
    let eager = branch_id(102);
    let rows_root = branch_id(103);
    let rows_child = branch_id(104);
    let mut catalog = catalog_with_branch(branch_id(96), generation(1));
    create_with_row(&mut catalog, lost, 5);
    retained_index(&catalog, lost)
        .seed_from_scan(&[retained_entry(5)], TimelineProvenance::OwnRows);
    catalog
        .fork_current(lost, orphan, generation(1), None)
        .expect("fork orphan");
    catalog
        .fork_current(orphan, orphan_child, generation(1), None)
        .expect("fork orphan child");
    // A fork of a fork, its layers then materialized: no inherited layers.
    catalog
        .fork_at_retained_version(
            orphan,
            eager,
            generation(1),
            CommitVersion::new(5),
            CommitVersion::ZERO,
            None,
        )
        .expect("fork eager");
    materialize_every_layer(&mut catalog, eager);
    assert_eq!(
        catalog
            .branch_state(eager)
            .expect("eager state")
            .inherited_layer_count(),
        0
    );
    for branch in [orphan_child, eager] {
        assert_eq!(
            retained_index(&catalog, branch).provenance(),
            Some(TimelineProvenance::ParentChain),
            "{branch:?} forked in process from a proven chain"
        );
    }
    catalog
        .delete_branch(
            lost,
            CommitBranchGenerationGuard::exact(generation(1)),
            None,
        )
        .expect("delete lost parent");
    // Reopened before its parent chain could seed it.
    retained_index(&catalog, orphan_child).reset_for_test();
    create_with_row(&mut catalog, rows_root, 7);
    catalog
        .fork_current(rows_root, rows_child, generation(1), None)
        .expect("fork rows child");

    crate::lifecycle::durable::complete_branch_timelines_after_replay(&catalog)
        .expect("post-replay pass");
    for (branch, provenance, entries) in [
        (orphan, TimelineProvenance::OwnRows, vec![retained_entry(5)]),
        (
            orphan_child,
            TimelineProvenance::ParentChain,
            vec![retained_entry(5)],
        ),
        (
            eager,
            TimelineProvenance::ParentChain,
            vec![retained_entry(5)],
        ),
        (
            rows_child,
            TimelineProvenance::ParentChain,
            vec![retained_entry(7)],
        ),
    ] {
        let index = retained_index(&catalog, branch);
        assert_eq!(index.provenance(), Some(provenance), "{branch:?}");
        assert_eq!(
            index.materialized_entries(None),
            Some(entries),
            "{branch:?}"
        );
    }
}

/// #3766: a layer-less (eager) child whose parent was deleted keeps the
/// entries its index held but proves nothing: proving them would mean reading
/// all its tables at every open. #3790: a copy-on-write child of that one has
/// no chain that proves its history either, so it completes from its own rows
/// and those its inherited layers serve, and proves it.
#[test]
fn test_recovery_completes_a_copy_on_write_child_of_an_unverified_parent_from_its_rows() {
    use crate::timeline_index::TimelineProvenance;
    let root = branch_id(107);
    let lost = branch_id(108);
    let eager = branch_id(109);
    let cow = branch_id(118);
    let mut catalog = catalog_with_branch(branch_id(96), generation(1));
    create_with_row(&mut catalog, root, 7);
    retained_index(&catalog, root)
        .seed_from_scan(&[retained_entry(7)], TimelineProvenance::OwnRows);
    catalog
        .fork_current(root, lost, generation(1), None)
        .expect("fork lost");
    // A fork of a fork, its layers then materialized: no inherited layers.
    catalog
        .fork_at_retained_version(
            lost,
            eager,
            generation(1),
            CommitVersion::new(7),
            CommitVersion::ZERO,
            None,
        )
        .expect("fork eager");
    materialize_every_layer(&mut catalog, eager);
    catalog
        .fork_at_retained_version(
            eager,
            cow,
            generation(1),
            CommitVersion::new(7),
            CommitVersion::ZERO,
            None,
        )
        .expect("fork copy-on-write");
    let layers = |branch| {
        catalog
            .branch_state(branch)
            .expect("branch state")
            .inherited_layer_count()
    };
    assert_eq!((layers(eager), layers(cow) > 0), (0, true));
    catalog
        .delete_branch(
            lost,
            CommitBranchGenerationGuard::exact(generation(1)),
            None,
        )
        .expect("delete eager's parent");

    crate::lifecycle::durable::complete_branch_timelines_after_replay(&catalog)
        .expect("post-replay pass");
    for (branch, provenance) in [
        (eager, TimelineProvenance::UnverifiedFork),
        (cow, TimelineProvenance::OwnRows),
    ] {
        let index = retained_index(&catalog, branch);
        assert_eq!(index.provenance(), Some(provenance), "{branch:?}");
        assert_eq!(
            index.materialized_entries(None),
            Some(vec![retained_entry(7)]),
            "{branch:?}"
        );
    }
}

/// #3790: a parent whose rows contradict a replayed stamp is left unproven, so
/// its children have no parent chain. A child with inherited layers completes
/// from its rows, and those rows are authoritative: a child that copied the
/// refuted stamp is left unproven too, so its reads resolve from the rows. A
/// child of that one, and a sibling, complete from their own and inherited
/// rows. A layer-less (eager) child of a sibling seeds from the sibling's
/// completed chain.
#[test]
fn test_recovery_completes_the_children_of_an_unproven_parent_from_their_rows() {
    use crate::timeline_index::TimelineProvenance;
    let contradicted = branch_id(100);
    let middle = branch_id(101);
    let leaf = branch_id(102);
    let unseeded = branch_id(105);
    let eager = branch_id(106);
    let mut catalog = catalog_with_branch(branch_id(96), generation(1));
    create_with_row(&mut catalog, contradicted, 4);
    catalog
        .fork_current(contradicted, middle, generation(1), None)
        .expect("fork middle");
    catalog
        .fork_current(middle, leaf, generation(1), None)
        .expect("fork leaf");
    catalog
        .fork_current(contradicted, unseeded, generation(1), None)
        .expect("fork unseeded");
    // A fork of a fork, its layers then materialized: no inherited layers.
    catalog
        .fork_at_retained_version(
            unseeded,
            eager,
            generation(1),
            CommitVersion::new(4),
            CommitVersion::ZERO,
            None,
        )
        .expect("fork eager");
    materialize_every_layer(&mut catalog, eager);
    assert_eq!(
        catalog
            .branch_state(eager)
            .expect("eager state")
            .inherited_layer_count(),
        0
    );
    // Replay observed a stamp the row contradicts, and the middle's group
    // copied it.
    let refuted = crate::timeline_index::RetainedTimelineEntry::new(
        CommitVersion::new(4),
        Timestamp::from_micros(999),
    );
    let contradicted_index = retained_index(&catalog, contradicted);
    contradicted_index.seed_from_scan(
        &[],
        TimelineProvenance::CheckpointGroup {
            through: CommitVersion::new(3),
        },
    );
    contradicted_index.observe(refuted.commit_version(), refuted.commit_timestamp());
    retained_index(&catalog, middle).seed_from_scan(
        &[refuted],
        TimelineProvenance::CheckpointGroup {
            through: CommitVersion::new(4),
        },
    );

    crate::lifecycle::durable::complete_branch_timelines_after_replay(&catalog)
        .expect("post-replay pass");
    for branch in [contradicted, middle] {
        assert!(
            !retained_index(&catalog, branch).is_complete(),
            "{branch:?}"
        );
    }
    for (branch, provenance) in [
        (leaf, TimelineProvenance::OwnRows),
        (unseeded, TimelineProvenance::OwnRows),
        (eager, TimelineProvenance::ParentChain),
    ] {
        let index = retained_index(&catalog, branch);
        assert_eq!(index.provenance(), Some(provenance), "{branch:?}");
        assert_eq!(
            index.materialized_entries(None),
            Some(vec![retained_entry(4)]),
            "{branch:?} takes the row's stamp"
        );
    }
}

/// #3766: settling relabels a forked parent, but its checkpoint group still
/// proves it dense through the group's watermark. A grandchild forked before
/// the parent pruned (its floor below the parent's) seeds from that chain as
/// it did before the parent was relabelled.
#[test]
fn test_recovery_seeds_a_child_from_a_pruned_parent_its_group_still_proves() {
    use crate::timeline_index::TimelineProvenance;
    let root = branch_id(110);
    let middle = branch_id(111);
    let grandchild = branch_id(112);
    let mut catalog = catalog_with_branch(root, generation(1));
    catalog
        .replace_active_branch_state(
            root,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                root,
                &[
                    put_row(root, 2, b"a", b"old"),
                    put_row(root, 4, b"b", b"new"),
                ],
            ),
        )
        .expect("replace root");
    catalog
        .fork_current(root, middle, generation(1), None)
        .expect("fork middle");
    catalog
        .fork_current(middle, grandchild, generation(1), None)
        .expect("fork grandchild");
    // The middle pruned after the grandchild forked.
    catalog
        .branch_state_mut(middle, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("middle state")
        .set_retained_history_floor(Some(CommitVersion::new(3)));
    let through = CommitVersion::new(4);
    for branch in [root, middle] {
        retained_index(&catalog, branch).seed_from_scan(
            &[retained_entry(2), retained_entry(4)],
            TimelineProvenance::CheckpointGroup { through },
        );
    }

    crate::lifecycle::durable::complete_branch_timelines_after_replay(&catalog)
        .expect("post-replay pass");
    for branch in [middle, grandchild] {
        let index = retained_index(&catalog, branch);
        assert_eq!(
            index.provenance(),
            Some(TimelineProvenance::ParentChain),
            "{branch:?}"
        );
        assert_eq!(
            index.materialized_entries(None),
            Some(vec![retained_entry(2), retained_entry(4)]),
            "{branch:?}"
        );
    }
}

/// #3766: a fork's parent link names a branch id, not a generation. A parent
/// deleted and re-created after the fork is not the child's source, so its
/// history never enters the child's timeline: the child completes from its own
/// rows and those its inherited layers serve (#3790). A child forked from the
/// new generation seeds from it.
#[test]
fn test_recovery_checks_a_fork_child_only_against_its_source_generation() {
    use crate::timeline_index::TimelineProvenance;
    let parent = branch_id(113);
    let child = branch_id(114);
    let sibling = branch_id(115);
    let mut catalog = catalog_with_branch(branch_id(96), generation(1));
    catalog
        .create_branch(parent, generation(1), Some(CommitVersion::new(1)))
        .expect("create parent");
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(parent, &[put_row(parent, 3, b"k", b"v")]),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, child, generation(1), Some(CommitVersion::new(4)))
        .expect("fork child");
    catalog
        .delete_branch(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            Some(CommitVersion::new(6)),
        )
        .expect("delete parent");
    catalog
        .create_branch(parent, generation(2), Some(CommitVersion::new(7)))
        .expect("re-create parent");
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(2)),
            owned_state(
                parent,
                &[
                    put_row(parent, 2, b"j", b"w"),
                    put_row(parent, 3, b"k", b"w"),
                ],
            ),
        )
        .expect("replace re-created parent");
    catalog
        .fork_current(parent, sibling, generation(1), Some(CommitVersion::new(8)))
        .expect("fork sibling");
    retained_index(&catalog, child).seed_from_scan(
        &[retained_entry(3), retained_entry(6)],
        TimelineProvenance::CheckpointGroup {
            through: CommitVersion::new(6),
        },
    );

    crate::lifecycle::durable::complete_branch_timelines_after_replay(&catalog)
        .expect("post-replay pass");
    let index = retained_index(&catalog, child);
    assert_eq!(index.provenance(), Some(TimelineProvenance::OwnRows));
    assert_eq!(
        index.materialized_entries(None),
        Some(vec![retained_entry(3), retained_entry(6)]),
        "the re-created parent's history stays out"
    );
    let index = retained_index(&catalog, sibling);
    assert_eq!(index.provenance(), Some(TimelineProvenance::ParentChain));
    assert_eq!(
        index.materialized_entries(None),
        Some(vec![retained_entry(2), retained_entry(3)])
    );
}

/// #3766: a fork at version zero inherits no history, so with its parent
/// deleted its timeline still proves where it began.
#[test]
fn test_recovery_keeps_an_empty_fork_of_a_deleted_parent_proven() {
    use crate::timeline_index::TimelineProvenance;
    let empty = branch_id(116);
    let fork = branch_id(117);
    let mut catalog = catalog_with_branch(branch_id(96), generation(1));
    catalog
        .create_branch(empty, generation(1), None)
        .expect("create empty parent");
    catalog
        .fork_at_retained_version(
            empty,
            fork,
            generation(1),
            CommitVersion::ZERO,
            CommitVersion::ZERO,
            None,
        )
        .expect("empty fork");
    catalog
        .delete_branch(
            empty,
            CommitBranchGenerationGuard::exact(generation(1)),
            None,
        )
        .expect("delete empty parent");
    retained_index(&catalog, fork).seed_from_scan(
        &[retained_entry(5)],
        TimelineProvenance::CheckpointGroup {
            through: CommitVersion::new(5),
        },
    );

    crate::lifecycle::durable::complete_branch_timelines_after_replay(&catalog)
        .expect("post-replay pass");
    let index = retained_index(&catalog, fork);
    assert!(crate::timeline_index::provenance_proves_history(
        index.provenance()
    ));
    assert_eq!(
        index.materialized_entries(None),
        Some(vec![retained_entry(5)])
    );
}

/// A row of `key` at `version`, stamped as `put_row` stamps them.
fn keyed_put_row(branch: BranchId, version: u64, key: Vec<u8>) -> StorageRow {
    StorageRow::put(
        PhysicalKey::new(
            branch,
            "branch-lifecycle",
            StorageSpaceId::engine(0x79).expect("storage space"),
            key,
        )
        .expect("physical key"),
        CommitVersion::new(version),
        Timestamp::from_micros(version * 100),
        Timestamp::EPOCH,
        b"v".to_vec(),
    )
}

/// The table a test fork builder hands back: the rows as one in-memory L0
/// table, standing in for the durable runtime's published object.
fn fork_table_for_test(
    child: BranchId,
    identity: &str,
    rows: &[StorageRow],
) -> crate::branch::read::BranchOwnedTable {
    let identity = crate::table::TableIdentity::new(identity.to_owned()).expect("identity");
    let artifact =
        crate::table::ImmutableTableBuilder::new(crate::table::TableBuilderConfig::default())
            .expect("builder")
            .build_from_storage_rows(identity.clone(), rows)
            .expect("built table");
    let reader = crate::table::ImmutableTableReader::open_bytes(
        identity.clone(),
        artifact.into_bytes(),
        crate::table::TableReaderConfig::default(),
    )
    .expect("reader");
    let descriptor = crate::branch::facts::BranchTableDescriptor::new(
        identity,
        reader.facts().clone(),
        crate::branch::facts::BranchLevel::ZERO,
    )
    .expect("descriptor");
    let extras =
        crate::table::TableSummaryExtras::from_rows(reader.rows()).expect("table summary extras");
    crate::branch::read::BranchOwnedTable::new(child, descriptor, reader, extras)
        .expect("owned table")
}

/// A source holding `count` unsealed rows, one key each, at versions 1..=count:
/// with nothing sealed, a fork of it is eager.
fn catalog_with_unsealed_source(source: BranchId, count: u64) -> LifecycleBranchCatalog {
    let mut catalog = catalog_with_branch(source, generation(1));
    let state = catalog
        .branch_state_mut(source, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("source state");
    for version in 1..=count {
        state
            .append_committed_row(keyed_put_row(
                source,
                version,
                format!("key-{version:05}").into_bytes(),
            ))
            .expect("append");
    }
    state.set_retained_history_floor(Some(CommitVersion::new(1)));
    catalog
}

/// #3795: an eager fork with a durable-table builder writes the source's
/// `<= V` rows through it, in chunks the size snapshot install uses, and the
/// child holds exactly those tables, so its copy is durable from the fork. It
/// reads the forked state and inherits the source's floor.
#[test]
fn test_an_eager_fork_writes_its_rows_through_the_table_builder() {
    let source = branch_id(120);
    let child = branch_id(121);
    let chunk = crate::branch::state::snapshot::SNAPSHOT_INSTALL_ROWS_PER_OUTPUT_TABLE as u64;
    let fork_version = CommitVersion::new(chunk + 1);
    let mut catalog = catalog_with_unsealed_source(source, chunk + 2);
    let mut written = Vec::new();
    let mut builder = |branch: BranchId, _: CommitVersion, rows: Vec<StorageRow>| {
        let identity = format!("test-fork-{}", written.len());
        written.push((identity.clone(), rows.len()));
        Ok(Some(fork_table_for_test(branch, &identity, &rows)))
    };
    let outcome = catalog
        .fork_at_retained_version_with_unsealed_builder(
            source,
            child,
            generation(1),
            fork_version,
            CommitVersion::new(1),
            None,
            Some(&mut builder),
            None,
        )
        .expect("eager fork");
    assert_eq!(outcome.inherited_layer_count(), 0);
    assert_eq!(
        written.iter().map(|(_, rows)| *rows).collect::<Vec<_>>(),
        vec![usize::try_from(chunk).expect("chunk"), 1],
        "the fork-visible rows, in chunks"
    );
    let state = catalog.branch_state(child).expect("child state");
    let mut held = state
        .owned_levels()
        .iter()
        .flatten()
        .map(|table| table.descriptor().identity().as_str().to_owned())
        .collect::<Vec<_>>();
    held.sort();
    assert_eq!(
        held,
        written
            .iter()
            .map(|(identity, _)| identity.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(state.retained_history_floor(), Some(CommitVersion::new(1)));
    let view = catalog.capture_read_view(child).expect("child view");
    for (version, present) in [(1, true), (chunk + 1, true), (chunk + 2, false)] {
        let key = PhysicalKey::new(
            child,
            "branch-lifecycle",
            StorageSpaceId::engine(0x79).expect("storage space"),
            format!("key-{version:05}").into_bytes(),
        )
        .expect("physical key");
        assert_eq!(
            view.latest(&key).expect("child read").is_some(),
            present,
            "v{version}"
        );
    }
}

/// #3795: when the builder cannot write a chunk, the fork keeps its volatile
/// copy instead of failing: the child still holds and reads the forked rows,
/// and none of the tables the builder handed back.
#[test]
fn test_an_eager_fork_keeps_its_volatile_copy_when_a_table_cannot_be_written() {
    let source = branch_id(122);
    let child = branch_id(123);
    for refuse in [false, true] {
        let mut catalog = catalog_with_unsealed_source(source, 3);
        let mut builder = |branch: BranchId, _: CommitVersion, _rows: Vec<StorageRow>| {
            if refuse {
                return Err(LifecycleError::BranchHistoryUnavailable {
                    branch_id: branch,
                    reason: "test builder refuses",
                });
            }
            Ok(None)
        };
        catalog
            .fork_at_retained_version_with_unsealed_builder(
                source,
                child,
                generation(1),
                CommitVersion::new(3),
                CommitVersion::new(1),
                None,
                Some(&mut builder),
                None,
            )
            .expect("the fork still succeeds");
        let state = catalog.branch_state(child).expect("child state");
        assert!(state.owned_table_count() > 0, "refuse={refuse}");
        assert!(
            state.owned_levels().iter().flatten().all(|table| !table
                .descriptor()
                .identity()
                .as_str()
                .starts_with("test-fork")),
            "refuse={refuse}"
        );
        let key = PhysicalKey::new(
            child,
            "branch-lifecycle",
            StorageSpaceId::engine(0x79).expect("storage space"),
            b"key-00003".to_vec(),
        )
        .expect("physical key");
        assert!(
            catalog
                .capture_read_view(child)
                .expect("child view")
                .latest(&key)
                .expect("child read")
                .is_some(),
            "refuse={refuse}"
        );
    }
}

/// Gives `branch` (a fork child) an owned L0 table holding `rows`, below its
/// inherited layers' precedence and above them in recency.
fn install_owned_rows(catalog: &mut LifecycleBranchCatalog, branch: BranchId, rows: &[StorageRow]) {
    let table = owned_state(branch, rows).owned_levels()[0][0].clone();
    catalog
        .branch_state_mut(branch, CommitBranchGenerationGuard::exact(generation(1)))
        .expect("branch state")
        .install_l0_table(table)
        .expect("install owned table");
}

fn latest_value(
    catalog: &mut LifecycleBranchCatalog,
    branch: BranchId,
    key: &'static [u8],
) -> Option<Vec<u8>> {
    catalog
        .capture_read_view(branch)
        .expect("view")
        .latest(&physical_key(branch, key))
        .expect("read")
        .map(|row| row.row().value().to_vec())
}

/// The values a prefix scan of `branch` returns, in key order: a scan rewrites
/// each inherited row's key to the child's, unlike a point read.
fn scan_values(
    catalog: &mut LifecycleBranchCatalog,
    branch: BranchId,
    prefix: &'static [u8],
) -> Vec<Vec<u8>> {
    catalog
        .capture_read_view(branch)
        .expect("view")
        .scan_prefix(
            &BranchScanBounds::prefix(&physical_key(branch, prefix)),
            BranchReadBound::latest(),
        )
        .expect("scan")
        .iter()
        .map(|row| {
            assert_eq!(row.row().physical_key().branch_id(), branch);
            row.row().value().to_vec()
        })
        .collect()
}

/// (source, fork version, table count) of each inherited layer, nearest-first.
fn chain_shape(catalog: &LifecycleBranchCatalog, branch: BranchId) -> Vec<(BranchId, u64, usize)> {
    catalog
        .branch_state(branch)
        .expect("branch state")
        .inherited_layers()
        .iter()
        .map(|layer| {
            (
                layer.source_branch_id(),
                layer.fork_version().as_u64(),
                layer.table_count(),
            )
        })
        .collect()
}

/// #3913: a fork of a fork references its source's whole chain: the source's
/// own tables at the fork version, then each of the source's layers capped at
/// the earlier of the two fork versions. Nothing is copied.
#[test]
fn test_a_fork_of_a_fork_references_its_sources_chain() {
    let parent = branch_id(120);
    let middle = branch_id(121);
    let head = branch_id(122);
    let historical = branch_id(123);
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                parent,
                &[
                    put_row(parent, 4, b"k", b"parent"),
                    put_row(parent, 4, b"j", b"parent-only"),
                ],
            ),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, middle, generation(1), None)
        .expect("fork middle");
    install_owned_rows(&mut catalog, middle, &[put_row(middle, 6, b"k", b"middle")]);

    let outcome = catalog
        .fork_at_retained_version(
            middle,
            head,
            generation(1),
            CommitVersion::new(6),
            CommitVersion::ZERO,
            None,
        )
        .expect("fork of a fork at the head");
    assert_eq!(outcome.inherited_layer_count(), 2);
    assert_eq!(outcome.inherited_table_count(), 2);
    assert_eq!(
        chain_shape(&catalog, head),
        vec![(middle, 6, 1), (parent, 4, 1)]
    );
    assert_eq!(
        latest_value(&mut catalog, head, b"k"),
        Some(b"middle".to_vec())
    );
    assert_eq!(
        latest_value(&mut catalog, head, b"j"),
        Some(b"parent-only".to_vec())
    );

    // Below the middle's own rows only the capped parent layer remains.
    let outcome = catalog
        .fork_at_retained_version(
            middle,
            historical,
            generation(1),
            CommitVersion::new(5),
            CommitVersion::ZERO,
            None,
        )
        .expect("fork of a fork below the source's own rows");
    assert_eq!(outcome.inherited_layer_count(), 1);
    assert_eq!(chain_shape(&catalog, historical), vec![(parent, 4, 1)]);
    assert_eq!(
        latest_value(&mut catalog, historical, b"k"),
        Some(b"parent".to_vec())
    );
    assert_eq!(
        catalog
            .branch_state(historical)
            .expect("historical state")
            .owned_table_count(),
        0,
        "the fork copied nothing"
    );
}

/// #3913: a source layer forked BELOW its fork version is capped at the new
/// fork version, so the child sees the parent's state as of that version.
#[test]
fn test_a_fork_below_the_sources_fork_point_caps_the_inherited_layer() {
    let parent = branch_id(124);
    let middle = branch_id(125);
    let early = branch_id(126);
    let mut catalog = catalog_with_branch(parent, generation(1));
    catalog
        .replace_active_branch_state(
            parent,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                parent,
                &[
                    put_row(parent, 3, b"k", b"parent-3"),
                    put_row(parent, 5, b"k", b"parent-5"),
                ],
            ),
        )
        .expect("replace parent");
    catalog
        .fork_current(parent, middle, generation(1), None)
        .expect("fork middle at 5");
    catalog
        .fork_at_retained_version(
            middle,
            early,
            generation(1),
            CommitVersion::new(3),
            CommitVersion::ZERO,
            None,
        )
        .expect("fork the middle as of 3");
    assert_eq!(chain_shape(&catalog, early), vec![(parent, 3, 1)]);
    assert_eq!(
        latest_value(&mut catalog, early, b"k"),
        Some(b"parent-3".to_vec())
    );
}

/// #3913: a name deleted and re-created as a fork of its own descendant gets a
/// chain that names its branch id twice (the earlier generation's layer). Each
/// layer keeps its own tables and cap, so reads, materialization and a further
/// fork all see the right rows.
#[test]
#[allow(clippy::too_many_lines)]
fn test_a_name_recreated_as_a_fork_of_its_descendant_references_the_chain() {
    let name = branch_id(127);
    let descendant = branch_id(128);
    let grandchild = branch_id(129);
    let mut catalog = catalog_with_branch(branch_id(96), generation(1));
    catalog
        .create_branch(name, generation(1), None)
        .expect("create name");
    catalog
        .replace_active_branch_state(
            name,
            CommitBranchGenerationGuard::exact(generation(1)),
            owned_state(
                name,
                &[
                    put_row(name, 4, b"k", b"first-generation"),
                    put_row(name, 4, b"j", b"first-only"),
                ],
            ),
        )
        .expect("replace name");
    catalog
        .fork_current(name, descendant, generation(1), None)
        .expect("fork descendant");
    install_owned_rows(
        &mut catalog,
        descendant,
        &[put_row(descendant, 6, b"k", b"descendant")],
    );
    catalog
        .delete_branch(
            name,
            CommitBranchGenerationGuard::exact(generation(1)),
            None,
        )
        .expect("delete name");

    let outcome = catalog
        .fork_at_retained_version(
            descendant,
            name,
            generation(2),
            CommitVersion::new(6),
            CommitVersion::ZERO,
            None,
        )
        .expect("re-create the name as a fork of its descendant");
    assert_eq!(outcome.inherited_layer_count(), 2);
    assert_eq!(
        chain_shape(&catalog, name),
        vec![(descendant, 6, 1), (name, 4, 1)]
    );
    assert_eq!(
        latest_value(&mut catalog, name, b"k"),
        Some(b"descendant".to_vec())
    );
    assert_eq!(
        latest_value(&mut catalog, name, b"j"),
        Some(b"first-only".to_vec())
    );
    assert_eq!(
        scan_values(&mut catalog, name, b"k"),
        vec![b"descendant".to_vec()]
    );
    assert_eq!(
        scan_values(&mut catalog, name, b"j"),
        vec![b"first-only".to_vec()]
    );

    // A fork of the re-created name references the same chain.
    catalog
        .fork_at_retained_version(
            name,
            grandchild,
            generation(1),
            CommitVersion::new(6),
            CommitVersion::ZERO,
            None,
        )
        .expect("fork the re-created name");
    assert_eq!(
        chain_shape(&catalog, grandchild),
        vec![(descendant, 6, 1), (name, 4, 1)]
    );
    assert_eq!(
        latest_value(&mut catalog, grandchild, b"j"),
        Some(b"first-only".to_vec())
    );
    assert_eq!(
        scan_values(&mut catalog, grandchild, b"j"),
        vec![b"first-only".to_vec()]
    );

    // Materializing the earlier generation's layer copies its rows, k@4
    // included, into the re-created name's own tables (only internal keys the
    // name already holds are skipped); the descendant's newer k@6 still wins.
    catalog
        .branch_state_mut(name, CommitBranchGenerationGuard::exact(generation(2)))
        .expect("name state")
        .materialize_inherited_layer(
            &BranchMaterializationRequest::new(name, 1, "branch-lifecycle-recreated-name")
                .expect("materialization request"),
        )
        .expect("materialize the earlier generation's layer");
    assert_eq!(chain_shape(&catalog, name), vec![(descendant, 6, 1)]);
    // With that layer gone from the chain, k@4 can only be the name's own copy.
    let k_versions: Vec<u64> = catalog
        .capture_read_view(name)
        .expect("view")
        .history(&physical_key(name, b"k"), BranchHistoryOptions::all())
        .expect("history")
        .iter()
        .map(|row| row.row().commit_version().as_u64())
        .collect();
    assert_eq!(k_versions, vec![6, 4]);
    assert_eq!(
        latest_value(&mut catalog, name, b"k"),
        Some(b"descendant".to_vec())
    );
    assert_eq!(
        latest_value(&mut catalog, name, b"j"),
        Some(b"first-only".to_vec())
    );
    assert_eq!(
        scan_values(&mut catalog, name, b"k"),
        vec![b"descendant".to_vec()]
    );
    assert_eq!(
        scan_values(&mut catalog, name, b"j"),
        vec![b"first-only".to_vec()]
    );
}
