use super::*;

fn open_runtime() -> StorageRuntime<'static> {
    StorageRuntime::open_ephemeral()
        .expect("open ephemeral runtime")
        .into_runtime()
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

fn put_at(
    runtime: &mut StorageRuntime<'_>,
    branch_id: BranchId,
    key: &[u8],
    value: &[u8],
    timestamp: u64,
) -> CommitSummary {
    runtime
        .commit_for_test(
            &put_batch_for(branch_id, key, value),
            Timestamp::from_micros(timestamp),
        )
        .expect("commit")
}

fn branch_request(branch_id: BranchId, action: BranchAction) -> BranchRequest {
    BranchRequest::new(branch_id, action, Some(BranchGeneration::new(1)))
}

fn create_request(branch_id: BranchId) -> BranchRequest {
    branch_request(branch_id, BranchAction::Create)
}

fn describe_request(branch_id: BranchId) -> BranchRequest {
    BranchRequest::new(branch_id, BranchAction::Describe, None)
}

fn list_request() -> BranchRequest {
    BranchRequest::new(branch(), BranchAction::List, None)
}

fn read_value(runtime: &StorageRuntime<'_>, branch_id: BranchId, key: &[u8]) -> Option<Vec<u8>> {
    runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            api_key(key),
            ReadBound::Latest,
        ))
        .expect("read")
        .row()
        .and_then(|row| row.value().map(|value| value.as_bytes().to_vec()))
}

#[test]
fn branch_create_returns_generation() {
    let runtime = open_runtime();
    let new_branch = branch_with(0x20);

    let outcome = runtime
        .branch(&create_request(new_branch))
        .expect("create branch");
    let summary = outcome.branch().expect("created branch");

    assert_eq!(outcome.operation(), BranchOperation::Created);
    assert_eq!(summary.branch_id(), new_branch);
    assert_eq!(summary.status(), BranchStatus::Active);
    assert_eq!(summary.generation(), BranchGeneration::new(1));
    assert_eq!(outcome.generation_after(), Some(BranchGeneration::new(1)));
}

#[test]
fn branch_create_duplicate_rejects() {
    let runtime = open_runtime();

    let error = runtime
        .branch(&create_request(branch()))
        .expect_err("duplicate branch rejected");

    assert_eq!(error.class(), StorageApiErrorClass::AlreadyExists);
}

#[test]
fn branch_create_invalid_identifier_rejects() {
    let runtime = open_runtime();
    let zero = BranchId::from_bytes([0; BranchId::BYTE_LEN]);

    let error = runtime
        .branch(&create_request(zero))
        .expect_err("zero branch rejected");

    assert_eq!(error.class(), StorageApiErrorClass::InvalidArgument);
    assert_eq!(error.code(), "invalid_argument.storage_api.argument");
}

#[test]
fn branch_list_is_deterministic() {
    let runtime = open_runtime();
    runtime
        .branch(&create_request(branch_with(0x33)))
        .expect("create third");
    runtime
        .branch(&create_request(branch_with(0x22)))
        .expect("create second");

    let outcome = runtime.branch(&list_request()).expect("list branches");
    let ids = outcome
        .branches()
        .iter()
        .map(|branch| branch.branch_id())
        .collect::<Vec<_>>();

    assert_eq!(outcome.operation(), BranchOperation::Listed);
    assert_eq!(ids, vec![branch(), branch_with(0x22), branch_with(0x33)]);
}

#[test]
fn branch_describe_reports_generation() {
    let runtime = open_runtime();

    let outcome = runtime
        .branch(&describe_request(branch()))
        .expect("describe branch");
    let summary = outcome.branch().expect("branch");

    assert_eq!(outcome.operation(), BranchOperation::Described);
    assert_eq!(summary.branch_id(), branch());
    assert_eq!(summary.generation(), BranchGeneration::new(1));
    assert_eq!(summary.status(), BranchStatus::Active);
}

#[test]
fn branch_describe_unknown_rejects() {
    let runtime = open_runtime();

    let error = runtime
        .branch(&describe_request(branch_with(0x41)))
        .expect_err("unknown branch rejected");

    assert_eq!(error.class(), StorageApiErrorClass::NotFound);
}

#[test]
fn branch_fork_current_copies_visible_frontier() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"key", b"old", 10);
    put_at(&mut runtime, branch(), b"key", b"new", 20);
    let child = branch_with(0x42);

    let outcome = runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork current");

    assert_eq!(outcome.operation(), BranchOperation::Forked);
    assert_eq!(outcome.source_branch_id(), Some(branch()));
    assert_eq!(outcome.fork_version(), Some(CommitVersion::new(2)));
    assert_eq!(read_value(&runtime, child, b"key"), Some(b"new".to_vec()));
}

#[test]
fn branch_fork_current_preserves_inherited_visibility() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"shared", b"parent", 10);
    let child = branch_with(0x43);

    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork");
    put_at(&mut runtime, child, b"child-only", b"child", 20);

    assert_eq!(
        read_value(&runtime, child, b"shared"),
        Some(b"parent".to_vec())
    );
    assert_eq!(
        read_value(&runtime, child, b"child-only"),
        Some(b"child".to_vec())
    );
    assert_eq!(read_value(&runtime, branch(), b"child-only"), None);
}

#[test]
fn branch_fork_at_retained_version_succeeds() {
    let mut runtime = open_runtime();
    let first = put_at(&mut runtime, branch(), b"history", b"one", 10);
    put_at(&mut runtime, branch(), b"history", b"two", 20);
    let child = branch_with(0x44);

    let outcome = runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkAtVersion {
                source: branch(),
                version: first.commit_version(),
            },
        ))
        .expect("fork at retained version");

    assert_eq!(outcome.fork_version(), Some(first.commit_version()));
    assert_eq!(
        read_value(&runtime, child, b"history"),
        Some(b"one".to_vec())
    );
}

#[test]
fn branch_fork_at_retained_watermark_between_commits_succeeds() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"history-gap", b"one", 10);
    let other = branch_with(0x55);
    runtime
        .branch(&create_request(other))
        .expect("create other");
    put_at(&mut runtime, other, b"other", b"two", 20);
    put_at(&mut runtime, branch(), b"history-gap", b"three", 30);
    let child = branch_with(0x56);

    let outcome = runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkAtVersion {
                source: branch(),
                version: CommitVersion::new(2),
            },
        ))
        .expect("fork at retained watermark");

    assert_eq!(outcome.fork_version(), Some(CommitVersion::new(2)));
    assert_eq!(
        read_value(&runtime, child, b"history-gap"),
        Some(b"one".to_vec())
    );
}

fn fork_at_version_of(
    runtime: &StorageRuntime<'_>,
    source: BranchId,
    version: CommitVersion,
) -> StorageApiResult<BranchOutcome> {
    runtime.branch(&branch_request(
        branch_with(0x45),
        BranchAction::ForkAtVersion { source, version },
    ))
}

fn read_at_version_of(
    runtime: &StorageRuntime<'_>,
    branch_id: BranchId,
    key: &[u8],
    version: CommitVersion,
) -> StorageApiResult<Option<Vec<u8>>> {
    runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            api_key(key),
            ReadBound::AtVersion(version),
        ))
        .map(|outcome| {
            outcome
                .row()
                .and_then(|row| row.value().map(|value| value.as_bytes().to_vec()))
        })
}

fn assert_version_edge(error: &StorageApiError, expected: CommitTimelineEdge, what: &str) {
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("{what}: expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(*edge, expected, "{what}");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
}

fn assert_retention_refusal(error: &StorageApiError, what: &str) {
    assert!(
        matches!(error, StorageApiError::RetainedHistoryUnavailable { .. }),
        "{what}: expected the retention refusal, got {error:?}"
    );
}

/// #3767: with nothing pruned, a fork version outside the source's commit
/// timeline names the edge it fell off, as a fork timestamp does (#3588).
/// Under a retained-history floor the before edge keeps the retention
/// refusal, because pruning may have shed the earliest commits; the after edge
/// does not depend on pruning.
#[test]
fn test_fork_at_a_version_outside_the_timeline_names_the_edge() {
    let mut runtime = open_runtime();
    let first = put_at(&mut runtime, branch(), b"history", b"one", 10);
    let past_latest = CommitVersion::new(first.commit_version().as_u64() + 1);

    for (version, expected) in [
        (CommitVersion::ZERO, CommitTimelineEdge::BeforeFirstCommit),
        (past_latest, CommitTimelineEdge::AfterLatestCommit),
        (CommitVersion::MAX, CommitTimelineEdge::AfterLatestCommit),
    ] {
        let error =
            fork_at_version_of(&runtime, branch(), version).expect_err("outside the timeline");
        assert_version_edge(&error, expected, &format!("{version:?}"));
    }

    runtime
        .set_retained_history_floor_for_test(branch(), first.commit_version())
        .expect("set retained history floor");
    let error =
        fork_at_version_of(&runtime, branch(), CommitVersion::ZERO).expect_err("below the floor");
    assert_retention_refusal(&error, "below the floor");
    let error = fork_at_version_of(&runtime, branch(), past_latest).expect_err("past the latest");
    assert_version_edge(
        &error,
        CommitTimelineEdge::AfterLatestCommit,
        "under a floor",
    );

    // The refusals created nothing: the latest commit forks under the name.
    fork_at_version_of(&runtime, branch(), first.commit_version())
        .expect("a fork at the latest commit succeeds");
}

/// #3767 direction controls: the version clock is shared by every branch, so a
/// version between a branch's commits can be another branch's commit. It is
/// neither before the first commit nor after the latest, so a read there keeps
/// the retention refusal (#3878). A fork there is legal and still forks. A
/// source with no commits names no edge for a fork either (#3765).
#[test]
fn test_a_version_between_a_branchs_commits_names_no_edge() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"gap", b"one", 10);
    let other = branch_with(0x57);
    runtime
        .branch(&create_request(other))
        .expect("create other");
    let between = put_at(&mut runtime, other, b"other", b"two", 20).commit_version();
    put_at(&mut runtime, branch(), b"gap", b"three", 30);

    let error = read_at_version_of(&runtime, branch(), b"gap", between)
        .expect_err("no commit of this branch at that version");
    assert_retention_refusal(&error, "between commits");
    fork_at_version_of(&runtime, branch(), between).expect("a fork between commits succeeds");

    let empty = branch_with(0x58);
    runtime
        .branch(&create_request(empty))
        .expect("create empty");
    for version in [CommitVersion::ZERO, between, CommitVersion::MAX] {
        let error = fork_at_version_of(&runtime, empty, version).expect_err("no commits to fork");
        assert_retention_refusal(&error, &format!("empty source at {version:?}"));
    }
}

/// #3767 direction control: a fork child whose index holds only its own
/// commits, labelled as leaving out the history it inherited (#3766), cannot
/// prove where the child began. A version before that index keeps the
/// retention refusal for a read, a history read and a fork, while the source,
/// whose timeline proves its birth, names the edge.
#[cfg(feature = "localfs")]
#[test]
fn test_a_version_before_an_unproven_timeline_keeps_the_retention_refusal() {
    let mut runtime = open_runtime();
    let inherited = put_at(&mut runtime, branch(), b"timed", b"one", 10).commit_version();
    runtime
        .flush_default_branch_for_test()
        .expect("flush so the child inherits a table");
    let child = branch_with(0x59);
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork");
    put_at(&mut runtime, child, b"timed", b"two", 20);
    runtime
        .rebuild_retained_timeline_from_own_rows_for_test(child)
        .expect("drop the child's inherited history");

    for version in [CommitVersion::ZERO, inherited] {
        let error = read_at_version_of(&runtime, child, b"timed", version)
            .expect_err("before the child's index");
        assert_retention_refusal(&error, &format!("read at {version:?}"));
        let error = runtime
            .read_history(
                &HistoryReadRequest::new(child, engine_space(), api_key(b"timed"))
                    .before_version(version),
            )
            .expect_err("before the child's index");
        assert_retention_refusal(&error, &format!("history before {version:?}"));
        let error =
            fork_at_version_of(&runtime, child, version).expect_err("before the child's index");
        assert_retention_refusal(&error, &format!("fork at {version:?}"));
    }
    let error = read_at_version_of(&runtime, branch(), b"timed", CommitVersion::ZERO)
        .expect_err("before the source's history");
    assert_version_edge(&error, CommitTimelineEdge::BeforeFirstCommit, "source");
}

/// #3767 direction control: a version above the index's tip may be a commit
/// whose mapping was legally shed while its rows survive (#2853), so the tip
/// does not prove a version past it is after the latest commit. A fork there
/// keeps the retention refusal; a fork past the branch's rows names the edge.
#[cfg(feature = "localfs")]
#[test]
fn test_a_fork_past_a_timeline_its_rows_outlive_keeps_the_retention_refusal() {
    let mut runtime = open_runtime();
    let covered = put_at(&mut runtime, branch(), b"timed", b"one", 10).commit_version();
    let shed = put_at(&mut runtime, branch(), b"timed", b"two", 20).commit_version();
    runtime
        .truncate_retained_timeline_for_test(branch(), covered)
        .expect("shed the latest mapping");

    let error =
        fork_at_version_of(&runtime, branch(), shed).expect_err("the timeline does not cover it");
    assert_retention_refusal(&error, "inside the rows");
    let error = fork_at_version_of(&runtime, branch(), CommitVersion::new(shed.as_u64() + 1))
        .expect_err("past the rows");
    assert_version_edge(
        &error,
        CommitTimelineEdge::AfterLatestCommit,
        "past the rows",
    );
}

#[test]
fn branch_fork_from_empty_source_creates_empty_parented_child() {
    // #2521: forking a history-less source is the legitimate empty-fork case
    // — an empty child at version zero with parent linkage intact. The old
    // rejection forced the engine into a silent `create_branch` fallback
    // that produced an UNPARENTED child (the silent-data-loss half of the
    // fork-of-a-fork regression).
    let runtime = open_runtime();

    let outcome = runtime
        .branch(&branch_request(
            branch_with(0x5a),
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("empty source forks at version zero");
    let child = outcome.branches().first().expect("forked child");
    let parent = child.parent().expect("parent linkage survives");
    assert_eq!(parent.source_branch_id(), branch());
    assert_eq!(parent.fork_version(), CommitVersion::ZERO);
}

#[test]
fn branch_fork_invalid_source_identifier_rejects() {
    let runtime = open_runtime();
    let zero = BranchId::from_bytes([0; BranchId::BYTE_LEN]);

    let error = runtime
        .branch(&branch_request(
            branch_with(0x57),
            BranchAction::ForkCurrent { source: zero },
        ))
        .expect_err("zero source branch rejected");

    assert_eq!(error.class(), StorageApiErrorClass::InvalidArgument);
    assert_eq!(error.code(), "invalid_argument.storage_api.argument");
}

#[test]
fn branch_fork_at_timestamp_resolves_timeline() {
    let mut runtime = open_runtime();
    let first = put_at(&mut runtime, branch(), b"timed", b"one", 10);
    put_at(&mut runtime, branch(), b"timed", b"two", 30);
    let child = branch_with(0x46);

    let outcome = runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkAtTimestamp {
                source: branch(),
                timestamp: Timestamp::from_micros(20),
            },
        ))
        .expect("fork at timestamp");

    assert_eq!(outcome.fork_version(), Some(first.commit_version()));
    assert_eq!(outcome.fork_timestamp(), Some(Timestamp::from_micros(20)));
    assert_eq!(read_value(&runtime, child, b"timed"), Some(b"one".to_vec()));
}

fn fork_at_micros(
    runtime: &mut StorageRuntime<'_>,
    micros: u64,
) -> StorageApiResult<BranchOutcome> {
    runtime.branch(&branch_request(
        branch_with(0x47),
        BranchAction::ForkAtTimestamp {
            source: branch(),
            timestamp: Timestamp::from_micros(micros),
        },
    ))
}

/// #3588: with nothing pruned, a fork timestamp outside the source's commit
/// timeline names the edge it fell off; under a retained-history floor the
/// before edge keeps the retention refusal, because pruned commits take their
/// stamps with them.
#[test]
fn branch_fork_at_a_timestamp_outside_the_timeline_names_the_edge() {
    let mut runtime = open_runtime();
    let first = put_at(&mut runtime, branch(), b"timed", b"one", 10);

    for (micros, expected) in [
        (5, CommitTimelineEdge::BeforeFirstCommit),
        (11, CommitTimelineEdge::AfterLatestCommit),
    ] {
        let error = fork_at_micros(&mut runtime, micros).expect_err("outside the timeline");
        let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
            panic!("{micros}: expected OutsideCommitTimeline, got {error:?}");
        };
        assert_eq!(edge, expected, "{micros}");
    }

    runtime
        .set_retained_history_floor_for_test(branch(), first.commit_version())
        .expect("set retained history floor");
    let error = fork_at_micros(&mut runtime, 5).expect_err("before the timeline");
    assert!(
        matches!(error, StorageApiError::TimestampHistoryUnavailable { .. }),
        "a floor keeps the retention refusal: {error:?}"
    );
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
}

#[cfg(feature = "localfs")]
fn read_timed_at(
    runtime: &StorageRuntime<'_>,
    branch_id: BranchId,
    micros: u64,
) -> StorageApiResult<Option<Vec<u8>>> {
    runtime
        .read_point(&PointReadRequest::new(
            branch_id,
            engine_space(),
            api_key(b"timed"),
            ReadBound::AtTimestamp(Timestamp::from_micros(micros)),
        ))
        .map(|outcome| {
            outcome
                .row()
                .and_then(|row| row.value().map(|value| value.as_bytes().to_vec()))
        })
}

/// #3588: a fork child's proven timeline carries the history it inherited, so
/// a timestamp before the parent's first commit is before the child's too,
/// and a pre-fork timestamp reads the parent's value. With the child's index
/// unproven, a timestamp lookup answers from the child's rows, own and those
/// its inherited layers serve (#3790), which hold the same history and prove
/// the same edge. A branch with no inherited layers is its own whole history,
/// so its own rows still prove where it began.
#[cfg(feature = "localfs")]
#[test]
fn a_fork_child_names_its_first_commit_only_from_a_timeline_that_covers_its_birth() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"timed", b"one", 10);
    put_at(&mut runtime, branch(), b"timed", b"two", 20);
    runtime
        .flush_default_branch_for_test()
        .expect("flush so the child inherits a table");
    let child = branch_with(0x49);
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork");

    let error = read_timed_at(&runtime, child, 5).expect_err("before the parent's history");
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(edge, CommitTimelineEdge::BeforeFirstCommit);
    assert_eq!(
        read_timed_at(&runtime, child, 15).expect("pre-fork history reads"),
        Some(b"one".to_vec())
    );

    runtime
        .mark_retained_timeline_incomplete_for_test(child)
        .expect("mark the child's index unproven");
    assert_eq!(
        read_timed_at(&runtime, child, 15).expect("the child's rows hold its history"),
        Some(b"one".to_vec())
    );
    runtime
        .mark_retained_timeline_incomplete_for_test(child)
        .expect("mark the child's index unproven again");
    let error = read_timed_at(&runtime, child, 5).expect_err("before the parent's history");
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(edge, CommitTimelineEdge::BeforeFirstCommit);

    runtime
        .mark_retained_timeline_incomplete_for_test(branch())
        .expect("mark the source's index unproven");
    // The first read answers from the rebuild; the second from the index the
    // rebuild seeded, which still proves the branch's birth.
    for attempt in 0..2 {
        let error = read_timed_at(&runtime, branch(), 5).expect_err("before the source's history");
        let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
            panic!("attempt {attempt}: expected OutsideCommitTimeline, got {error:?}");
        };
        assert_eq!(
            edge,
            CommitTimelineEdge::BeforeFirstCommit,
            "attempt {attempt}"
        );
    }
}

/// #3790: a fork child whose index is rebuilt from its rows takes in the rows
/// its inherited layers serve, each capped at its fork, so it reads its
/// pre-fork history by time on every retry and names its first commit. A
/// branch forked from it seeds from that proven timeline.
#[cfg(feature = "localfs")]
#[test]
fn test_a_fork_child_rebuilt_from_its_rows_reads_its_inherited_history() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"timed", b"one", 10);
    put_at(&mut runtime, branch(), b"timed", b"two", 20);
    runtime
        .flush_default_branch_for_test()
        .expect("flush so the child inherits a table");
    let child = branch_with(0x4A);
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork");
    put_at(&mut runtime, child, b"timed", b"three", 30);

    runtime
        .reset_retained_timeline_for_test(child)
        .expect("drop the child's index");
    for attempt in 0..2 {
        assert_eq!(
            read_timed_at(&runtime, child, 15).expect("pre-fork history reads"),
            Some(b"one".to_vec()),
            "attempt {attempt}"
        );
    }
    assert_eq!(
        read_timed_at(&runtime, child, 30).expect("the child's own commit reads"),
        Some(b"three".to_vec())
    );
    let grandchild = branch_with(0x4B);
    runtime
        .branch(&branch_request(
            grandchild,
            BranchAction::ForkCurrent { source: child },
        ))
        .expect("fork the grandchild");
    assert_eq!(
        read_timed_at(&runtime, grandchild, 15).expect("the grandchild reads it too"),
        Some(b"one".to_vec())
    );
    for branch_id in [child, grandchild, branch()] {
        let error = read_timed_at(&runtime, branch_id, 5).expect_err("before every commit");
        let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
            panic!("{branch_id:?}: expected OutsideCommitTimeline, got {error:?}");
        };
        assert_eq!(edge, CommitTimelineEdge::BeforeFirstCommit, "{branch_id:?}");
    }
}

/// #3766: a fork child whose index holds only its own commits, labelled as
/// not holding its inherited history (an index an older binary built), never
/// names its first commit: a pre-fork timestamp keeps the retryable retention
/// refusal, and so does one before the parent's whole history. A branch forked
/// from it inherits the gap, while the source still proves where it began.
#[cfg(feature = "localfs")]
#[test]
fn test_a_fork_child_missing_its_inherited_history_never_names_its_first_commit() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"timed", b"one", 10);
    put_at(&mut runtime, branch(), b"timed", b"two", 20);
    runtime
        .flush_default_branch_for_test()
        .expect("flush so the child inherits a table");
    let child = branch_with(0x4C);
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork");
    put_at(&mut runtime, child, b"timed", b"three", 30);

    runtime
        .rebuild_retained_timeline_from_own_rows_for_test(child)
        .expect("drop the child's inherited history");
    for micros in [15, 5] {
        let error = read_timed_at(&runtime, child, micros)
            .expect_err("the child's timeline leaves its inherited history out");
        assert!(
            matches!(error, StorageApiError::TimestampHistoryUnavailable { .. }),
            "at {micros}: the miss keeps the retention refusal: {error:?}"
        );
    }
    assert_eq!(
        read_timed_at(&runtime, child, 30).expect("the child's own commit reads"),
        Some(b"three".to_vec())
    );
    let grandchild = branch_with(0x4D);
    runtime
        .branch(&branch_request(
            grandchild,
            BranchAction::ForkCurrent { source: child },
        ))
        .expect("fork the grandchild");
    let error =
        read_timed_at(&runtime, grandchild, 5).expect_err("the grandchild inherits the gap");
    assert!(
        matches!(error, StorageApiError::TimestampHistoryUnavailable { .. }),
        "a fork of such a child keeps the retention refusal: {error:?}"
    );
    let error = read_timed_at(&runtime, branch(), 5).expect_err("before the source's history");
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(edge, CommitTimelineEdge::BeforeFirstCommit);
}

/// #3766: a fork child's index built from its own rows alone (as an older
/// binary built it) leaves out the history it inherited, and materializing
/// that history into the child's own tables does not put it back on the index.
/// A checkpoint then saves the index as it is. Recovery checks the restored timeline against its parent's
/// and takes in what it lacks, so after a reopen the child reads its pre-fork
/// history by time and names its first commit again.
#[cfg(feature = "localfs")]
#[test]
fn test_recovery_restores_inherited_history_a_checkpoint_saved_without_it() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("fork-child-checkpointed-without-inherited-history");
    let backend = StorageBackend::local_fs(root);
    let open = || {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::DeterministicInline,
                ),
            &backend,
        )
        .map(StorageOpenOutcome::into_runtime)
    };
    let run = |runtime: &mut StorageRuntime<'_>, task, scope| {
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(task, scope))
            .expect("enqueue maintenance");
        runtime.drain_maintenance().expect("drain maintenance");
    };
    let parent = branch_with(0x8A);
    let child = branch_with(0x8B);
    {
        let mut runtime = open().expect("durable open");
        runtime
            .branch(&create_request(parent))
            .expect("create parent");
        put_at(&mut runtime, parent, b"timed", b"one", 10);
        put_at(&mut runtime, parent, b"timed", b"two", 20);
        run(
            &mut runtime,
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(parent),
        );
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: parent },
            ))
            .expect("fork the flushed parent");
        put_at(&mut runtime, child, b"timed", b"three", 30);
        runtime
            .rebuild_retained_timeline_from_own_rows_for_test(child)
            .expect("drop the child's inherited history");
        // A copy-on-write child defers checkpoints until it owns its rows.
        run(
            &mut runtime,
            MaintenanceTask::Materialize,
            MaintenanceScope::Branch(child),
        );
        let error = read_timed_at(&runtime, child, 15)
            .expect_err("the rebuilt index still leaves the inherited history out");
        assert!(
            matches!(error, StorageApiError::TimestampHistoryUnavailable { .. }),
            "the miss keeps the retention refusal: {error:?}"
        );
        run(
            &mut runtime,
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Global,
        );
        // Dropped without a close: a crash after the checkpoint.
    }

    let runtime = reopen_after_drop(open).expect("reopen");
    assert_eq!(
        read_timed_at(&runtime, child, 15).expect("pre-fork history reads"),
        Some(b"one".to_vec())
    );
    let error = read_timed_at(&runtime, child, 5).expect_err("before the parent's history");
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(edge, CommitTimelineEdge::BeforeFirstCommit);
}

#[test]
fn branch_fork_generation_mismatch_rejects() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"history", b"one", 10);
    let child = branch_with(0x48);
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("initial fork");
    runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect("delete destination");

    let error = runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkCurrent { source: branch() },
            Some(BranchGeneration::new(1)),
        ))
        .expect_err("destination generation mismatch rejected");

    assert_eq!(
        error.code(),
        "failed_precondition.storage_api.branch_generation"
    );
}

#[test]
fn branch_fork_after_close_rejects() {
    let mut runtime = open_runtime();
    runtime.close().expect("close");

    let error = runtime
        .branch(&branch_request(
            branch_with(0x49),
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect_err("closed runtime rejected");

    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
}

#[test]
fn branch_delete_removes_from_list() {
    let runtime = open_runtime();
    let child = branch_with(0x4a);
    runtime.branch(&create_request(child)).expect("create");

    runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect("delete");
    let branches = runtime.branch(&list_request()).expect("list");

    assert!(!branches
        .branches()
        .iter()
        .any(|summary| summary.branch_id() == child));
}

#[test]
fn branch_delete_generation_mismatch_rejects() {
    let runtime = open_runtime();
    let child = branch_with(0x4b);
    runtime.branch(&create_request(child)).expect("create");

    let error = runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::Delete,
            Some(BranchGeneration::new(2)),
        ))
        .expect_err("generation mismatch rejected");

    assert_eq!(
        error.code(),
        "failed_precondition.storage_api.branch_generation"
    );
}

#[test]
fn branch_delete_with_pinned_view_reports_protected_release() {
    let mut runtime = open_runtime();
    put_at(&mut runtime, branch(), b"pinned-delete", b"value", 10);
    runtime
        .flush_default_branch_for_test()
        .expect("flush table");
    runtime
        .pin_branch_reachability_for_test(branch())
        .expect("pin reachability");
    runtime
        .branch(&create_request(branch_with(0x4c)))
        .expect("create remaining active branch");

    let outcome = runtime
        .branch(&branch_request(branch(), BranchAction::Delete))
        .expect("delete with pinned reachability");
    let cleanup = outcome.cleanup().expect("cleanup");

    assert_eq!(outcome.operation(), BranchOperation::Deleted);
    assert_eq!(cleanup.releasable_tables(), 0);
    assert!(
        cleanup.protected_tables() > 0,
        "pinned reachability must block table release"
    );
}

#[test]
fn branch_recreate_deleted_reports_generation_transition() {
    let runtime = open_runtime();
    let child = branch_with(0x58);
    runtime.branch(&create_request(child)).expect("create");
    runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect("delete");

    let outcome = runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::Create,
            Some(BranchGeneration::new(2)),
        ))
        .expect("recreate deleted branch");
    let summary = outcome.branch().expect("branch summary");

    assert_eq!(outcome.operation(), BranchOperation::Created);
    assert_eq!(outcome.generation_before(), Some(BranchGeneration::new(1)));
    assert_eq!(outcome.generation_after(), Some(BranchGeneration::new(2)));
    assert_eq!(summary.status(), BranchStatus::Active);
    assert_eq!(summary.generation(), BranchGeneration::new(2));
}

#[cfg(feature = "localfs")]
#[test]
fn durable_branch_catalog_round_trips_after_reopen() {
    let root = temp_dir_for_api_test("branch-durable-roundtrip");
    let backend = StorageBackend::local_fs(root.clone());
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable open")
    .into_runtime();
    put_at(&mut runtime, branch(), b"durable-branch", b"parent", 10);
    let child = branch_with(0x59);
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork durable branch");
    runtime.close().expect("close durable runtime");
    drop(runtime);

    let backend = StorageBackend::local_fs(root);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable reopen")
    .into_runtime();
    let described = runtime
        .branch(&describe_request(child))
        .expect("describe recovered branch")
        .branch()
        .expect("branch summary");

    assert_eq!(described.status(), BranchStatus::Active);
    assert_eq!(
        described
            .parent()
            .map(BranchParentSummary::source_branch_id),
        Some(branch())
    );
    assert_eq!(
        read_value(&runtime, child, b"durable-branch"),
        Some(b"parent".to_vec())
    );
}

/// Fork-manifest fix: a `ForkCurrent` child of a FLUSHED parent is a COW fork (inherited layers,
/// no row copies), and the fork now publishes the child's table manifest at fork time — so after
/// reopen the child reads the parent's rows through manifest-recovered layers, not through the
/// O(parent dataset) `rebuild_fork_snapshot_rows` fallback. Complements the unflushed variant
/// above (whose eager child still recovers through the gated fallback).
#[cfg(feature = "localfs")]
#[test]
fn durable_flushed_parent_cow_fork_round_trips_after_reopen() {
    let root = temp_dir_for_api_test("branch-durable-cow-fork-roundtrip");
    let child = branch_with(0x5a);
    {
        let backend = StorageBackend::local_fs(root.clone());
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"cow-fork", b"parent", 10);
        runtime
            .flush_default_branch_for_test()
            .expect("flush the parent so the fork is COW");
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork the flushed parent");
        runtime.close().expect("close durable runtime");
    }

    let backend = StorageBackend::local_fs(root);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable reopen")
    .into_runtime();
    let described = runtime
        .branch(&describe_request(child))
        .expect("describe recovered branch")
        .branch()
        .expect("branch summary");
    assert_eq!(described.status(), BranchStatus::Active);
    assert_eq!(
        described
            .parent()
            .map(BranchParentSummary::source_branch_id),
        Some(branch())
    );
    assert_eq!(
        read_value(&runtime, child, b"cow-fork"),
        Some(b"parent".to_vec()),
        "the child must read the parent's row through its manifest-recovered inherited layer",
    );
}

/// Fork-manifest fix enabler: fork-time child manifests interleave manifest sequences across
/// branches (parent seq → child seq → parent seq), while recovery applies manifests in branch-id
/// order — `record_recovered_manifest` must tolerate the reordering (the strict runtime
/// regression check would fail recovery here).
#[cfg(feature = "localfs")]
#[test]
fn durable_interleaved_branch_manifest_sequences_recover() {
    let root = temp_dir_for_api_test("branch-durable-interleaved-manifests");
    let child = branch_with(0x5c);
    {
        let backend = StorageBackend::local_fs(root.clone());
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        // Parent manifest (seq A) → child manifest at fork (seq B > A) → parent manifest again
        // (seq C > B). Recovery loads them in branch-id order, so a strict sequence check would
        // see C then B and refuse.
        put_at(&mut runtime, branch(), b"interleaved-a", b"first", 10);
        runtime
            .flush_default_branch_for_test()
            .expect("first parent flush publishes the parent manifest");
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork publishes the child manifest");
        put_at(&mut runtime, branch(), b"interleaved-b", b"second", 20);
        runtime
            .flush_default_branch_for_test()
            .expect("second parent flush republishes the parent manifest");
        runtime.close().expect("close durable runtime");
    }

    let backend = StorageBackend::local_fs(root);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable reopen with interleaved manifest sequences")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, branch(), b"interleaved-b"),
        Some(b"second".to_vec())
    );
    assert_eq!(
        read_value(&runtime, child, b"interleaved-a"),
        Some(b"first".to_vec()),
        "the child sees pre-fork parent rows, not post-fork ones",
    );
    assert_eq!(
        read_value(&runtime, child, b"interleaved-b"),
        None,
        "post-fork parent writes must not leak into the child",
    );
}

/// Fork-manifest fix crash window: the fork's catalog publish landed but its child-manifest
/// publish did not (simulated by deleting the child's manifest object). Reopen must still succeed
/// and the child must read the parent's rows — via the narrowly-kept `rebuild_fork_snapshot_rows`
/// fallback for layer-less children.
#[cfg(feature = "localfs")]
#[test]
fn durable_fork_child_manifest_crash_window_recovers_via_rebuild() {
    let root = temp_dir_for_api_test("branch-durable-fork-crash-window");
    let child = branch_with(0x5d);
    {
        let backend = StorageBackend::local_fs(root.clone());
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"crash-window", b"parent", 10);
        runtime
            .flush_default_branch_for_test()
            .expect("flush the parent so the fork is COW");
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork the flushed parent");
        runtime.close().expect("close durable runtime");
    }

    // Simulate the crash window: the child's fork-time table manifest never became durable.
    // (`.object@` is the localfs backend's on-disk object-file suffix.)
    let child_manifest = root
        .join("tables")
        .join(child.to_string())
        .join("manifest.object@");
    assert!(
        child_manifest.is_file(),
        "the fork must have published the child's table manifest at {}",
        child_manifest.display()
    );
    std::fs::remove_file(&child_manifest).expect("delete the child's table manifest");

    let backend = StorageBackend::local_fs(root);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable reopen without the child manifest")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, child, b"crash-window"),
        Some(b"parent".to_vec()),
        "a layer-less child must recover its fork view through the rebuild fallback",
    );
}

/// A layer-less fork child's reopen rebuild runs on EVERY reopen, but its inherited rows can
/// already be durable in the child's OWNED tables — a previous reopen's rebuild followed by a
/// flush seals them. Re-materializing those rows again puts a second copy into the memtable; the
/// next flush seals a second durable copy of the same internal key, and the next compaction of
/// the child's tables fails loudly with `DuplicateInternalKey`. The rebuild must elide rows that
/// are already present anywhere in the child's recovered state, not just in its active memtable.
#[cfg(feature = "localfs")]
#[test]
fn durable_layerless_fork_rebuild_elides_rows_already_flushed_durable() {
    use crate::api::{
        MaintenanceRequest, MaintenanceScope, MaintenanceSummaryStatus, MaintenanceTask,
    };

    let root = temp_dir_for_api_test("branch-durable-rebuild-elision");
    let child = branch_with(0x5e);
    {
        let backend = StorageBackend::local_fs(root.clone());
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"rebuild-a", b"parent-a", 10);
        put_at(&mut runtime, branch(), b"rebuild-b", b"parent-b", 20);
        // No parent flush: the volatile source makes the fork eager, so the child stays
        // layer-less and recovers through the rebuild fallback on every reopen.
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork the unflushed parent");
        // The child's own commit makes the first flush's content differ from the second
        // reopen's re-materialized slice — without it, the redundant re-flush would collapse
        // into the first table's content-derived identity and hide the duplicate.
        put_at(&mut runtime, child, b"rebuild-own", b"child", 30);
        runtime.close().expect("close durable runtime");
    }
    {
        // Reopen #1: the rebuild re-materializes the parent's rows into the child's memtable.
        // Flushing the child seals that inherited content into a durable owned table.
        let backend = StorageBackend::local_fs(root.clone());
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("first durable reopen")
        .into_runtime();
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(child),
            ))
            .expect("enqueue child flush");
        runtime
            .drain_maintenance()
            .expect("flush the child's rebuilt rows into a durable owned table");
        runtime.close().expect("close after child flush");
    }

    // Reopen #2: the child is still layer-less (owned tables, no inherited layers), so the
    // rebuild runs again — it must elide the rows the first flush already made durable.
    let backend = StorageBackend::local_fs(root);
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("second durable reopen")
    .into_runtime();
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(child),
        ))
        .expect("enqueue second child flush");
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Compact,
            MaintenanceScope::Branch(child),
        ))
        .expect("enqueue child compaction");
    let drain = runtime
        .drain_maintenance()
        .expect("maintenance drain must run to completion");
    for outcome in drain.outcomes() {
        assert_ne!(
            outcome.status(),
            MaintenanceSummaryStatus::Failed,
            "maintenance must not fail after fork-rebuild reopen cycles: task {:?} reported {:?}",
            outcome.task(),
            outcome.source_error_code(),
        );
    }
    // The best-effort chained compaction reports through the failure ring, not the drain
    // outcomes — the ring must stay silent (the whole-DB sim's maintenance oracle).
    let status = runtime.maintenance_status().expect("maintenance status");
    assert!(
        status.recent_failures().is_empty(),
        "the maintenance failure ring must stay silent after fork-rebuild reopen cycles: {:?}",
        status.recent_failures(),
    );
    assert_eq!(
        read_value(&runtime, child, b"rebuild-a"),
        Some(b"parent-a".to_vec()),
        "the child keeps its inherited rows across reopen/flush/compact cycles",
    );
    assert_eq!(
        read_value(&runtime, child, b"rebuild-b"),
        Some(b"parent-b".to_vec()),
        "the child keeps its inherited rows across reopen/flush/compact cycles",
    );
    assert_eq!(
        read_value(&runtime, child, b"rebuild-own"),
        Some(b"child".to_vec()),
        "the child keeps its own post-fork row across reopen/flush/compact cycles",
    );
}

/// A checkpoint over a snapshot-recovered base must stay self-contained. Reopening from a
/// checkpoint with no table manifest puts the snapshot's rows in the active memtable
/// (#3903; they used to become an owned table with no durable catalog entry). A later
/// checkpoint must carry those rows, since their only durable home is the snapshot it
/// supersedes; leaving them out and truncating the WAL durably loses them. #2863's rule
/// for an owned table with no catalog entry is pinned directly by
/// `test_checkpoint_collection_captures_volatile_table_rows_and_skips_durable_ones`.
#[cfg(feature = "localfs")]
#[test]
fn checkpoint_over_a_snapshot_recovered_base_stays_self_contained() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-durable-checkpoint-volatile-base");
    {
        let backend = StorageBackend::local_fs(root.clone());
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"ckpt-a", b"one", 10);
        put_at(&mut runtime, branch(), b"ckpt-b", b"two", 20);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue first checkpoint");
        runtime.drain_maintenance().expect("first checkpoint");
        runtime.close().expect("first close");
    }
    {
        // Reopen #1: no table manifest exists, so the snapshot's rows go to the
        // memtable. Commit one more row and checkpoint again — the new snapshot
        // must carry ALL three rows' content.
        let backend = StorageBackend::local_fs(root.clone());
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("first durable reopen")
        .into_runtime();
        put_at(&mut runtime, branch(), b"ckpt-c", b"three", 30);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue second checkpoint");
        runtime
            .drain_maintenance()
            .expect("second checkpoint + reclaim");
        runtime.close().expect("second close");
    }

    let backend = StorageBackend::local_fs(root);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("second durable reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, branch(), b"ckpt-a"),
        Some(b"one".to_vec()),
        "snapshot-recovered rows must survive the next checkpoint cycle",
    );
    assert_eq!(
        read_value(&runtime, branch(), b"ckpt-b"),
        Some(b"two".to_vec()),
        "snapshot-recovered rows must survive the next checkpoint cycle",
    );
    assert_eq!(
        read_value(&runtime, branch(), b"ckpt-c"),
        Some(b"three".to_vec()),
        "the delta row must survive alongside the recovered base",
    );
}

/// Open `backend` as a durable local store, Standard durability. Maintenance
/// runs only when the test drains it, on the test's thread, so a drained
/// flush has published its manifest by the time `drain_maintenance` returns.
#[cfg(feature = "localfs")]
fn open_durable_at(backend: &StorageBackend) -> StorageRuntime<'_> {
    StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
        backend,
    )
    .expect("durable open")
    .into_runtime()
}

/// Flush `branch_id` through the maintenance queue and drain it.
#[cfg(feature = "localfs")]
fn flush_branch(runtime: &mut StorageRuntime<'_>, branch_id: BranchId) {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch_id),
        ))
        .expect("enqueue flush");
    runtime.drain_maintenance().expect("drain flush");
}

/// A session that writes too little for the close to flush leaves a branch
/// with no table manifest: its rows live only in the close checkpoint's
/// snapshot. The next session's flush must still publish the branch's table
/// manifest. When recovery installed the snapshot's rows as an owned table
/// with no durable catalog entry, every later manifest publish for the branch
/// refused, so the flushed rows never became durable tables and every open
/// decoded them from the snapshot again.
#[cfg(feature = "localfs")]
#[test]
fn test_a_branch_recovered_from_its_snapshot_alone_publishes_its_next_flush() {
    let root = temp_dir_for_api_test("snapshot-only-branch-publishes-next-flush");
    let backend = StorageBackend::local_fs(root.clone());
    {
        let mut runtime = open_durable_at(&backend);
        put_at(&mut runtime, branch(), b"first", b"1", 10);
        runtime.close().expect("first close");
    }
    assert!(
        !table_manifest_path(&root, branch()).exists(),
        "precondition: a session this small closes without a flush, so no table manifest exists",
    );
    {
        let mut runtime = open_durable_at(&backend);
        put_at(&mut runtime, branch(), b"second", b"2", 20);
        flush_branch(&mut runtime, branch());
        assert!(
            table_manifest_path(&root, branch()).exists(),
            "the flush must publish the branch's table manifest",
        );
        runtime.close().expect("second close");
    }
    let runtime = open_durable_at(&backend);
    assert_eq!(
        read_value(&runtime, branch(), b"first"),
        Some(b"1".to_vec())
    );
    assert_eq!(
        read_value(&runtime, branch(), b"second"),
        Some(b"2".to_vec())
    );
}

/// The same for a branch other than the one the store opens with: its
/// snapshot rows take the non-seeded install path at recovery.
#[cfg(feature = "localfs")]
#[test]
fn test_a_created_branch_recovered_from_its_snapshot_alone_publishes_its_next_flush() {
    let root = temp_dir_for_api_test("snapshot-only-created-branch-publishes-next-flush");
    let backend = StorageBackend::local_fs(root.clone());
    let created = branch_with(0x91);
    {
        let mut runtime = open_durable_at(&backend);
        runtime
            .branch(&create_request(created))
            .expect("create branch");
        put_at(&mut runtime, created, b"first", b"1", 10);
        runtime.close().expect("first close");
    }
    assert!(
        !table_manifest_path(&root, created).exists(),
        "precondition: a session this small closes without a flush, so no table manifest exists",
    );
    {
        let mut runtime = open_durable_at(&backend);
        put_at(&mut runtime, created, b"second", b"2", 20);
        flush_branch(&mut runtime, created);
        assert!(
            table_manifest_path(&root, created).exists(),
            "the flush must publish the created branch's table manifest",
        );
        runtime.close().expect("second close");
    }
    let runtime = open_durable_at(&backend);
    assert_eq!(read_value(&runtime, created, b"first"), Some(b"1".to_vec()));
    assert_eq!(
        read_value(&runtime, created, b"second"),
        Some(b"2".to_vec())
    );
}

/// The new-user path end to end, through the close's own flush: one small
/// session, then a session large enough for the close to flush, then a fork.
/// The fork must share the source's tables. When the source still held its
/// snapshot rows in an owned table with no durable catalog entry, the fork
/// copied every row instead, and every later open rebuilt that copy from the
/// source.
#[cfg(feature = "localfs")]
#[test]
fn test_a_fork_after_a_small_first_session_shares_the_source_tables() {
    let root = temp_dir_for_api_test("fork-after-small-first-session-shares-tables");
    let backend = StorageBackend::local_fs(root.clone());
    let child = branch_with(0x92);
    {
        let mut runtime = open_durable_at(&backend);
        put_at(&mut runtime, branch(), b"first", b"1", 10);
        runtime.close().expect("first close");
    }
    {
        let mut runtime = open_durable_at(&backend);
        // Past the close's flush threshold (CLOSE_FLUSH_MIN_DELTA_BYTES), so
        // the close flushes the branch before its checkpoint.
        let value = vec![b'v'; 1024];
        for index in 0..128_u64 {
            let key = format!("bulk-{index:04}");
            put_at(&mut runtime, branch(), key.as_bytes(), &value, 20 + index);
        }
        runtime.close().expect("second close");
    }
    assert!(
        table_manifest_path(&root, branch()).exists(),
        "the close's flush must publish the branch's table manifest",
    );
    {
        let mut runtime = open_durable_at(&backend);
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork");
        let layout = runtime
            .branch_source_layout_for_test(child)
            .expect("child layout");
        assert!(
            layout.inherited_layers() > 0,
            "the fork must share the source's durable tables, not copy its rows: {layout:?}",
        );
        runtime.close().expect("fork close");
    }
    let runtime = open_durable_at(&backend);
    assert_eq!(read_value(&runtime, child, b"first"), Some(b"1".to_vec()));
    assert_eq!(
        read_value(&runtime, child, b"bulk-0127"),
        Some(vec![b'v'; 1024]),
    );
}

/// Every open rebuilds a layer-less fork child from its source
/// (`rebuild_fork_snapshot_rows`) and skips each row the child already holds.
/// A durable eager child holds them all, in owned tables. The check must
/// decode each of those tables' data blocks once, not once per row: a probe
/// per row cost 3.9 s per command on a 90k-row child.
#[cfg(all(feature = "localfs", feature = "perf-trace"))]
#[test]
fn test_reopening_an_eager_fork_child_does_not_decode_a_block_per_row() {
    const ROWS: u64 = 500;
    let root = temp_dir_for_api_test("eager-fork-child-reopen-block-decodes");
    let backend = StorageBackend::local_fs(root);
    let child = branch_with(0x93);
    {
        let mut runtime = open_durable_at(&backend);
        // Under the close's flush threshold, so the source stays unflushed and
        // the fork copies its rows instead of sharing tables.
        for index in 0..ROWS {
            let key = format!("fork-row-{index:04}");
            put_at(&mut runtime, branch(), key.as_bytes(), b"v", 10 + index);
        }
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork");
        runtime.close().expect("fork close");
    }
    {
        // Seal whatever the first reopen's rebuild put in the child's
        // memtable, so the next open finds every row in an owned table.
        let mut runtime = open_durable_at(&backend);
        flush_branch(&mut runtime, child);
        runtime.close().expect("flush close");
    }

    let capture = crate::observability::perf_trace::begin_test_capture();
    let runtime = open_durable_at(&backend);
    let decodes = crate::observability::perf_trace::snapshot().table_data_block_decodes();
    drop(capture);

    let layout = runtime
        .branch_source_layout_for_test(child)
        .expect("child layout");
    assert_eq!(
        layout.inherited_layers(),
        0,
        "the child must be a layer-less copy, so the open rebuilds it: {layout:?}",
    );
    // The rest of the open decodes a few blocks per table (65 in all here,
    // against 560 with a probe per row), so half a decode per row separates
    // the two with room on both sides.
    assert!(
        decodes < ROWS / 2,
        "the open decoded {decodes} data blocks for a {ROWS}-row child: the rebuild must not \
         decode a block per row",
    );
    assert_eq!(
        read_value(&runtime, child, b"fork-row-0000"),
        Some(b"v".to_vec())
    );
    assert_eq!(
        read_value(&runtime, child, b"fork-row-0499"),
        Some(b"v".to_vec())
    );
}

/// A cache fork shares its source's sealed tables, as a durable fork does,
/// and copies only the rows the source has not sealed yet. Copying every row
/// cost a cache fork of a 900k-row source 24 s. Current and timestamp
/// forks: the timestamp lands between two unsealed commits, so the child's
/// table must hold only the unsealed rows at or below the fork point.
#[test]
fn test_a_cache_fork_shares_the_source_tables_and_copies_only_unsealed_rows() {
    for at_timestamp in [false, true] {
        let mut runtime = open_runtime();
        let child = branch_with(0x94);
        put_at(&mut runtime, branch(), b"sealed", b"s", 10);
        put_at(&mut runtime, branch(), b"shadowed", b"old", 11);
        runtime
            .flush_branch_for_test(branch())
            .expect("seal the source's first rows");
        put_at(&mut runtime, branch(), b"unsealed", b"u", 20);
        put_at(&mut runtime, branch(), b"shadowed", b"new", 21);
        put_at(&mut runtime, branch(), b"past-the-point", b"p", 30);

        let action = if at_timestamp {
            BranchAction::ForkAtTimestamp {
                source: branch(),
                timestamp: Timestamp::from_micros(25),
            }
        } else {
            BranchAction::ForkCurrent { source: branch() }
        };
        runtime
            .branch(&branch_request(child, action))
            .expect("fork");
        let layout = runtime
            .branch_source_layout_for_test(child)
            .expect("child layout");
        assert_eq!(
            layout.inherited_layers(),
            1,
            "at_timestamp={at_timestamp}: the fork must share the source's sealed table: {layout:?}",
        );
        assert_eq!(
            layout.owned_total_tables(),
            1,
            "at_timestamp={at_timestamp}: the unsealed rows must ride one child table: {layout:?}",
        );

        put_at(&mut runtime, branch(), b"late", b"source", 40);
        put_at(&mut runtime, child, b"own", b"child", 41);
        let past_the_point = (!at_timestamp).then_some(&b"p"[..]);
        for (key, value) in [
            (&b"sealed"[..], Some(&b"s"[..])),
            (b"unsealed", Some(b"u")),
            (b"shadowed", Some(b"new")),
            (b"past-the-point", past_the_point),
            (b"own", Some(b"child")),
            (b"late", None),
        ] {
            assert_eq!(
                read_value(&runtime, child, key),
                value.map(<[u8]>::to_vec),
                "at_timestamp={at_timestamp}: child read of {key:?}",
            );
        }
        assert_eq!(read_value(&runtime, branch(), b"own"), None);
        assert_eq!(
            read_value(&runtime, branch(), b"late"),
            Some(b"source".to_vec())
        );
    }
}

/// A fork of a fork copies its source's rows: a source with inherited layers
/// is not eligible for copy-on-write, in either runtime. Now that a cache fork
/// shares, its own fork is the one that copies; a cache fork that copied used
/// to leave a child the next fork could share.
#[test]
fn test_a_cache_fork_of_a_fork_copies_its_rows() {
    let mut runtime = open_runtime();
    let child = branch_with(0x95);
    let grandchild = branch_with(0x96);
    put_at(&mut runtime, branch(), b"sealed", b"s", 10);
    runtime
        .flush_branch_for_test(branch())
        .expect("seal the source's rows");
    put_at(&mut runtime, branch(), b"unsealed", b"u", 20);
    for (target, source) in [(child, branch()), (grandchild, child)] {
        runtime
            .branch(&branch_request(
                target,
                BranchAction::ForkCurrent { source },
            ))
            .expect("fork");
    }
    put_at(&mut runtime, child, b"after", b"child", 30);

    let layout = runtime
        .branch_source_layout_for_test(grandchild)
        .expect("grandchild layout");
    assert_eq!(layout.inherited_layers(), 0, "{layout:?}");
    assert_eq!(
        read_value(&runtime, grandchild, b"sealed"),
        Some(b"s".to_vec())
    );
    assert_eq!(
        read_value(&runtime, grandchild, b"unsealed"),
        Some(b"u".to_vec())
    );
    assert_eq!(read_value(&runtime, grandchild, b"after"), None);
}

/// What one drain round observed about the maintenance queue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DrainRound {
    /// The queue is empty: the fixed point.
    Drained,
    /// A task is in flight. It holds its lane, and while it does
    /// `next_startable_task_index` filters out every queued task sharing that
    /// lane — so `drain_maintenance` returns having started nothing (#2953).
    /// Only the in-flight task finishing can change that, so the caller must
    /// WAIT for it, bounded by time, not re-drain (#3652).
    InFlight,
    /// The queue shrank with nothing in flight: progress, drain again.
    Shrinking,
    /// Neither shrinking nor waiting on anything: the churn the drain test
    /// exists to catch.
    Stalled,
}

/// Classify one drain round from the queue length, the previous round's queue
/// length, and the in-flight task. Pure so it can be truth-tabled directly;
/// `drain_to_fixed_point` acts on its verdict.
const fn classify_drain_round(
    pending: usize,
    previous: usize,
    active_task: Option<u64>,
) -> DrainRound {
    if pending == 0 {
        DrainRound::Drained
    } else if active_task.is_some() {
        DrainRound::InFlight
    } else if pending < previous {
        DrainRound::Shrinking
    } else {
        DrainRound::Stalled
    }
}

#[test]
fn a_drain_round_is_classified_drained_in_flight_shrinking_or_stalled() {
    // An empty queue is the fixed point, whatever is still active.
    assert_eq!(classify_drain_round(0, 1, None), DrainRound::Drained);
    assert_eq!(classify_drain_round(0, 0, Some(7)), DrainRound::Drained);

    // #2953: not shrinking is NOT churn while a task is in flight — it holds
    // its lane, so every queued task sharing that lane is unstartable. An
    // in-flight task outranks shrinking: the caller must wait for it either way.
    assert_eq!(classify_drain_round(1, 1, Some(7)), DrainRound::InFlight);
    assert_eq!(classify_drain_round(2, 1, Some(7)), DrainRound::InFlight);
    assert_eq!(classify_drain_round(1, 2, Some(7)), DrainRound::InFlight);

    // Shrinking with nothing in flight is progress the next drain continues.
    assert_eq!(classify_drain_round(1, 2, None), DrainRound::Shrinking);
    assert_eq!(
        classify_drain_round(1, usize::MAX, None),
        DrainRound::Shrinking
    );

    // Neither shrinking nor waiting on anything: this is the churn the drain
    // test exists to catch, and it must still be caught.
    assert_eq!(classify_drain_round(1, 1, None), DrainRound::Stalled);
    assert_eq!(classify_drain_round(2, 1, None), DrainRound::Stalled);
}

/// Why `drain_to_fixed_point` gave up, with the queue it gave up on.
#[cfg(feature = "localfs")]
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "the fields are the diagnosis, read through Debug in the panic message"
)]
enum DrainFixedPointFailure {
    /// The queue stopped shrinking with nothing in flight for
    /// `STALLED_ROUNDS_BEFORE_CHURN` consecutive rounds: churn.
    Churning {
        rounds: usize,
        status: Box<crate::api::MaintenanceQueueSummary>,
        pending_kinds: Vec<crate::lifecycle::MaintenanceTaskKind>,
    },
    /// Work was still in flight when the deadline passed: a task that never
    /// releases its lane is stuck, not slow.
    NotDrainedByDeadline {
        rounds: usize,
        status: Box<crate::api::MaintenanceQueueSummary>,
        pending_kinds: Vec<crate::lifecycle::MaintenanceTaskKind>,
    },
}

/// Consecutive stalled rounds (nothing shrinking, nothing in flight) that are
/// judged churn. More than one because a background drain that finished
/// between two reads may have queued a follow-up the next drain consumes.
#[cfg(feature = "localfs")]
const STALLED_ROUNDS_BEFORE_CHURN: usize = 3;

/// Drain the maintenance queue to an actual fixed point: empty.
///
/// #3652: the loop this replaces bounded itself by a ROUND count (64) and
/// re-drained without waiting. A round where a background worker holds the
/// queued task's lane (`InFlight`) returns in microseconds, so under load the
/// 64 rounds elapsed while that worker was still legitimately mid-flush, and
/// the test reported "churn" with `active_task: Some(..)` and zero stalled
/// rounds. An in-flight round now waits for the background workers to go
/// idle, and the bound is a wall-clock deadline — a task that never releases
/// its lane still fails, as `NotDrainedByDeadline`, not as churn.
///
/// Every round still requires no `Failed` outcome and a silent failure ring.
#[cfg(feature = "localfs")]
fn drain_to_fixed_point(
    runtime: &mut StorageRuntime<'static>,
    deadline: std::time::Duration,
) -> Result<usize, DrainFixedPointFailure> {
    use crate::api::MaintenanceSummaryStatus;

    let started = std::time::Instant::now();
    let mut previous = usize::MAX;
    let mut stalled = 0;
    let mut rounds = 0;
    loop {
        rounds += 1;
        let drain = runtime
            .drain_maintenance()
            .expect("draining a stale branch-scoped task must not fail the drain");
        for outcome in drain.outcomes() {
            assert_ne!(
                outcome.status(),
                MaintenanceSummaryStatus::Failed,
                "a deleted task target is a legal race, not a maintenance failure: task {:?} reported {:?}",
                outcome.task(),
                outcome.source_error_code(),
            );
        }
        let status = runtime.maintenance_status().expect("maintenance status");
        assert!(
            status.recent_failures().is_empty(),
            "the failure ring must stay silent for the enqueue/delete race: {:?}",
            status.recent_failures(),
        );
        let pending = status.pending_tasks();
        match classify_drain_round(pending, previous, status.active_task()) {
            DrainRound::Drained => return Ok(rounds),
            DrainRound::Shrinking => stalled = 0,
            DrainRound::InFlight => {
                stalled = 0;
                if started.elapsed() >= deadline {
                    return Err(DrainFixedPointFailure::NotDrainedByDeadline {
                        rounds,
                        status: Box::new(status),
                        pending_kinds: runtime.pending_lifecycle_maintenance_kinds_for_test(),
                    });
                }
                // Wait on the actual condition — the worker holding the lane
                // finishing — instead of re-draining a queue that cannot move.
                // The short sleep yields even when the in-flight task is not a
                // background worker's (the pool is idle, so the wait returns
                // at once).
                // Rationale for discarding: the returned stats are only a
                // snapshot; the next round re-reads the executor status, which
                // is what the verdict judges.
                let _ = runtime
                    .wait_background_idle_until_for_test(std::time::Duration::from_millis(20));
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            DrainRound::Stalled => {
                stalled += 1;
                if stalled >= STALLED_ROUNDS_BEFORE_CHURN {
                    return Err(DrainFixedPointFailure::Churning {
                        rounds,
                        status: Box::new(status),
                        pending_kinds: runtime.pending_lifecycle_maintenance_kinds_for_test(),
                    });
                }
                // Let a background drain that raced this read land its
                // follow-up before the next round judges the queue again.
                // Rationale for discarding: as above, the next round re-reads
                // the executor status.
                let _ = runtime
                    .wait_background_idle_until_for_test(std::time::Duration::from_millis(20));
            }
        }
        previous = pending;
    }
}

/// #3652 at the call site: a queued task whose lane is held by an in-flight
/// task that never finishes. The old loop re-drained 64 times in a few
/// milliseconds and then declared churn; the drain must instead wait on the
/// held lane until its wall-clock deadline and report the task as not drained
/// by the deadline — never as churn, and never before the deadline.
#[cfg(feature = "localfs")]
#[test]
fn drain_to_fixed_point_waits_out_an_in_flight_lane_by_time_not_rounds() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};
    use crate::lifecycle::{
        MaintenanceTask as LifecycleTask, MaintenanceTaskKind, MaintenanceTaskPolicy,
        MaintenanceTaskPriority, MaintenanceTaskRequest, MaintenanceTaskScope,
    };

    let root = temp_dir_for_api_test("branch-drain-fixed-point-in-flight");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("durable open")
    .into_runtime();
    let held = branch_with(0x6a);
    runtime.branch(&create_request(held)).expect("create");
    put_at(&mut runtime, held, b"held-a", b"row", 10);

    // Hold the Flush lane as a worker mid-flush would, then queue a flush
    // behind it: pending-but-unstartable for as long as the lane is held.
    let in_flight = LifecycleTask::new_for_test(
        1_000_000,
        MaintenanceTaskRequest::new(
            MaintenanceTaskKind::Flush,
            MaintenanceTaskPriority::Normal,
            MaintenanceTaskScope::Branch(held),
            MaintenanceTaskPolicy::ordinary(),
        )
        .expect("in-flight flush request"),
    )
    .expect("in-flight flush");
    runtime.set_active_lifecycle_maintenance_for_test(in_flight);
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(held),
        ))
        .expect("enqueue the flush behind the held lane");

    let deadline = std::time::Duration::from_millis(300);
    let started = std::time::Instant::now();
    let failure = drain_to_fixed_point(&mut runtime, deadline)
        .expect_err("a lane that is never released cannot drain");
    let elapsed = started.elapsed();

    match failure {
        DrainFixedPointFailure::NotDrainedByDeadline {
            status,
            pending_kinds,
            ..
        } => {
            assert_eq!(status.pending_tasks(), 1);
            assert_eq!(status.active_task(), Some(1_000_000));
            assert_eq!(pending_kinds, vec![MaintenanceTaskKind::Flush]);
        }
        other @ DrainFixedPointFailure::Churning { .. } => {
            panic!("a held lane is in flight, not churn: {other:?}")
        }
    }
    assert!(
        elapsed >= deadline,
        "the drain must wait on the held lane until its deadline, not give up \
         after a round count: gave up after {elapsed:?} of {deadline:?}",
    );
}

/// A branch-scoped compaction task legally races a branch delete: enqueued while the
/// branch was live, drained after it was deleted. The stale task's target is gone —
/// the drain must consume it as Canceled, not fail the drain and not record a
/// maintenance failure: the branch's tables are reclaimed by delete cleanup, so the
/// task's work is vacuously complete. (A Deferred task would be wrong too: a re-created
/// name shares the branch id under a new generation, and the stale task must never run
/// against it.)
#[cfg(feature = "localfs")]
#[test]
fn drain_cancels_branch_scoped_compaction_enqueued_before_the_branch_was_deleted() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-drain-cancel-deleted-scope");
    let backend = crate::testkit::leak_static(StorageBackend::local_fs(root));
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        backend,
    )
    .expect("durable open")
    .into_runtime();
    let victim = branch_with(0x5f);
    runtime.branch(&create_request(victim)).expect("create");
    // Two flushed tables make the branch a genuine compaction candidate before the race.
    put_at(&mut runtime, victim, b"cancel-a", b"row", 10);
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(victim),
        ))
        .expect("enqueue first flush");
    runtime.drain_maintenance().expect("first flush");
    put_at(&mut runtime, victim, b"cancel-b", b"row", 20);
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(victim),
        ))
        .expect("enqueue second flush");
    runtime.drain_maintenance().expect("second flush");

    // Put an unflushed row in the memtable, then enqueue BOTH branch-scoped task kinds
    // the race can strand: a flush and a compaction. Both must cancel after the delete.
    put_at(&mut runtime, victim, b"cancel-c", b"row", 30);
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(victim),
        ))
        .expect("enqueue flush while the branch is live");
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Compact,
            MaintenanceScope::Branch(victim),
        ))
        .expect("enqueue compaction while the branch is live");
    runtime
        .branch(&branch_request(victim, BranchAction::Delete))
        .expect("delete the branch after the tasks were enqueued");

    // #2867: a drain's background rounds may chain follow-up enqueues (e.g. the
    // table-object retention that follows a completed task) that land after the
    // drain's queue snapshot — drain to a fixed point before judging the queue.
    // #3182 replaced a flat 5-round bound with drain-while-shrinking; #2953
    // taught it that an in-flight task holding the queued task's lane is
    // waiting, not churn. #3652: the loop still bounded itself by 64 ROUNDS and
    // never waited, so a background flush still mid-flight under load outlasted
    // the rounds. `drain_to_fixed_point` waits on the in-flight lane and bounds
    // the drain by wall-clock time — see its doc comment.
    if let Err(failure) = drain_to_fixed_point(&mut runtime, std::time::Duration::from_secs(60)) {
        panic!(
            "the queue must drain to a fixed point: the stale tasks are consumed, \
             not churning or stuck: {failure:?}"
        );
    }
}

#[cfg(feature = "localfs")]
#[test]
fn durable_branch_delete_allows_reopen_after_process_drop() {
    let root = temp_dir_for_api_test("branch-durable-delete-reopen");
    let backend = StorageBackend::local_fs(root.clone());
    let child = branch_with(0x5a);
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable open")
    .into_runtime();
    runtime
        .branch(&create_request(child))
        .expect("create branch");
    put_at(&mut runtime, child, b"deleted-branch-row", b"value", 10);
    runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect("delete branch");
    drop(runtime);

    let backend = StorageBackend::local_fs(root);
    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("durable reopen after branch delete")
    .into_runtime();
    let described = runtime
        .branch(&describe_request(child))
        .expect("describe deleted branch")
        .branch()
        .expect("branch summary");

    assert_eq!(described.status(), BranchStatus::Deleted);
}

#[cfg(feature = "localfs")]
#[test]
fn branch_delete_refused_while_layerless_fork_children_live() {
    // Durable: the refusal protects RECOVERY, so cache mode (no recovery)
    // deliberately keeps unrestricted deletes — the branch-DAG model pins
    // that. Replay is likewise exempt (a WAL'd delete already happened).
    let root = temp_dir_for_api_test("branch-layerless-parent-delete-refusal");
    let backend = StorageBackend::local_fs(root);
    let parent = branch_with(0x60);
    let child = branch_with(0x61);
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable open")
    .into_runtime();
    runtime
        .branch(&create_request(parent))
        .expect("create parent");
    let first = put_at(&mut runtime, parent, b"parent-row", b"one", 10);
    put_at(&mut runtime, parent, b"parent-row", b"two", 20);

    // A historical (eager) fork is layer-less: its materialized rows are not
    // WAL'd, so recovery re-materializes them from the parent's state.
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkAtVersion {
                source: parent,
                version: first.commit_version(),
            },
        ))
        .expect("historical fork");

    // Deleting the source while such a child lives would arm a permanent
    // recovery failure — it must refuse.
    let error = runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect_err("deleting the layer-less fork's source must refuse");
    assert_eq!(
        error.code(),
        "failed_precondition.storage_api.branch_dependent_children",
        "the refusal must name the dependency, not the generic state class (#3196)"
    );

    // Direction control: once the dependent child is gone, the parent
    // delete proceeds.
    runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect("delete child");
    runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect("delete parent after its children are gone");
}

#[cfg(feature = "localfs")]
#[test]
fn branch_delete_of_empty_fork_source_stays_allowed() {
    // A fork of a rowless parent re-materializes nothing at recovery: the
    // dependency check must consult the actual fork-visible rows (an
    // always-dependent fold would refuse here — the mutation the engine's
    // cache-mode DAG model cannot see).
    let root = temp_dir_for_api_test("branch-empty-fork-parent-delete");
    let backend = StorageBackend::local_fs(root);
    let parent = branch_with(0x66);
    let child = branch_with(0x67);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable open")
    .into_runtime();
    runtime
        .branch(&create_request(parent))
        .expect("create parent");
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: parent },
        ))
        .expect("fork empty parent");
    runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect("an empty fork keeps its parent deletable");
}

#[cfg(feature = "localfs")]
#[test]
fn branch_delete_of_layered_fork_source_stays_allowed() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    // Durable, with the parent's rows flushed to owned tables BEFORE the
    // fork: the hybrid fork child then carries durably published inherited
    // layers, its recovery never dereferences the parent, and the parent
    // stays deletable — the exact boundary of the #2820 refusal. (A fork
    // from an UNFLUSHED parent copies unsealed rows that are not WAL'd:
    // that child is layer-less and correctly blocks the delete.)
    let root = temp_dir_for_api_test("branch-layered-parent-delete");
    let backend = StorageBackend::local_fs(root);
    let parent = branch_with(0x64);
    let child = branch_with(0x65);
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
        &backend,
    )
    .expect("durable open")
    .into_runtime();
    runtime
        .branch(&create_request(parent))
        .expect("create parent");
    put_at(&mut runtime, parent, b"layered-row", b"one", 10);
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(parent),
        ))
        .expect("enqueue flush");
    runtime.drain_maintenance().expect("drain flush");

    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: parent },
        ))
        .expect("hybrid fork of a flushed parent");
    runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect("layered child keeps its parent deletable");
    assert_eq!(
        read_value(&runtime, child, b"layered-row"),
        Some(b"one".to_vec()),
        "the child keeps serving inherited rows after the parent delete"
    );
}

/// #3835: whether a fork child's fork-time table manifest publish succeeds.
#[cfg(all(unix, feature = "localfs"))]
#[derive(Clone, Copy)]
enum ChildManifest {
    Published,
    Failed,
}

/// #3835: a durable runtime with a flushed `parent` and a copy-on-write
/// `child` forked from it. With `ChildManifest::Failed` the child's fork-time
/// manifest publish fails, so only memory records its inherited layers.
#[cfg(all(unix, feature = "localfs"))]
fn fork_a_flushed_parent(
    backend: &StorageBackend,
    parent: BranchId,
    child: BranchId,
    manifest: ChildManifest,
) -> StorageRuntime<'_> {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let mut runtime = open_deterministic(backend);
    runtime
        .branch(&create_request(parent))
        .expect("create parent");
    put_at(&mut runtime, parent, b"inherited", b"one", 10);
    runtime
        .enqueue_maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(parent),
        ))
        .expect("enqueue flush");
    runtime.drain_maintenance().expect("drain flush");
    if matches!(manifest, ChildManifest::Failed) {
        backend.inject_manifest_publish_fault(child, true);
    }
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: parent },
        ))
        .expect("a failed child manifest publish does not fail the fork");
    runtime
}

#[cfg(all(unix, feature = "localfs"))]
fn open_deterministic(backend: &StorageBackend) -> StorageRuntime<'_> {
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

/// #3835: a copy-on-write child whose fork-time manifest publish failed holds
/// its inherited layers only in memory, so it would recover by rebuilding from
/// its source, which recovery skips once the source is deleted. Deleting the
/// source first publishes the child's manifest; the child then keeps what it
/// inherited across a clean close and across a crash.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_deleting_a_source_first_publishes_a_child_manifest_its_fork_could_not() {
    for crash in [false, true] {
        let root = temp_dir_for_api_test("branch-unpublished-child-source-delete");
        let backend = StorageBackend::local_fs(root.clone());
        let parent = branch_with(0x6a);
        let child = branch_with(0x6b);
        let mut runtime = fork_a_flushed_parent(&backend, parent, child, ChildManifest::Failed);
        assert!(
            !table_manifest_path(&root, child).exists(),
            "the child's layers are recorded nowhere durable"
        );
        runtime
            .branch(&branch_request(parent, BranchAction::Delete))
            .expect("the delete publishes the child's manifest, then proceeds");
        assert!(table_manifest_path(&root, child).exists());
        if crash {
            drop(runtime);
        } else {
            runtime.close().expect("close");
        }

        let reopened = reopen_after_drop(|| {
            StorageRuntime::open_with_backend(
                StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
                &backend,
            )
        })
        .expect("reopen")
        .into_runtime();
        assert_eq!(
            read_value(&reopened, child, b"inherited"),
            Some(b"one".to_vec()),
            "crash={crash}: the child keeps what it inherited across the reopen"
        );
    }
}

/// #3835: when the child's manifest still cannot be published, the source's
/// delete fails with the publish's own error, and the child keeps rebuilding
/// from its live source.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_source_delete_fails_while_a_child_manifest_still_cannot_publish() {
    let root = temp_dir_for_api_test("branch-unpublished-child-delete-refused");
    let backend = StorageBackend::local_fs(root.clone());
    let parent = branch_with(0x6c);
    let child = branch_with(0x6d);
    let mut runtime = fork_a_flushed_parent(&backend, parent, child, ChildManifest::Failed);
    backend.inject_manifest_publish_fault(child, true);
    let error = runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect_err("the child still depends on its source");
    assert_ne!(
        error.code(),
        "failed_precondition.storage_api.branch_dependent_children",
        "a failed publish is not a DAG constraint"
    );
    assert!(!table_manifest_path(&root, child).exists());
    runtime.close().expect("close");

    let reopened = open_deterministic(&backend);
    assert_eq!(
        read_value(&reopened, child, b"inherited"),
        Some(b"one".to_vec())
    );
}

/// #3835: a publish of the child in flight holds its slot, so the source's
/// delete refuses as a transient state; once the slot is free the delete
/// publishes the child's manifest and proceeds.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_source_delete_waits_out_a_child_manifest_publish_in_flight() {
    let root = temp_dir_for_api_test("branch-unpublished-child-slot-busy");
    let backend = StorageBackend::local_fs(root.clone());
    let parent = branch_with(0x72);
    let child = branch_with(0x73);
    let runtime = fork_a_flushed_parent(&backend, parent, child, ChildManifest::Failed);
    let held = runtime
        .hold_branch_publish_slot_for_test(child)
        .expect("the child's publish slot is free");
    let error = runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect_err("a publish of the child is in flight");
    assert_eq!(error.code(), "failed_precondition.storage_api.state");
    assert!(!table_manifest_path(&root, child).exists());

    drop(held);
    runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect("the slot is free again");
    assert!(table_manifest_path(&root, child).exists());
}

/// #3835: a re-fork under the id of a generation whose delete could not
/// finish (its tombstone publish failed) must not inherit that generation's
/// confirmed manifest. The fork removed the dead manifest, so the new child's
/// layers are recorded only once its own publish succeeds.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_refork_over_an_unfinished_delete_does_not_look_recorded() {
    let root = temp_dir_for_api_test("branch-refork-unfinished-delete");
    let backend = StorageBackend::local_fs(root.clone());
    let parent = branch_with(0x70);
    let child = branch_with(0x71);
    let mut runtime = fork_a_flushed_parent(&backend, parent, child, ChildManifest::Published);
    assert!(table_manifest_path(&root, child).exists());
    backend.inject_branch_catalog_publish_fault(true);
    runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect_err("the tombstone publish fails");
    backend.inject_manifest_publish_fault(child, true);
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkCurrent { source: parent },
            Some(BranchGeneration::new(2)),
        ))
        .expect("re-fork the name");
    assert!(!table_manifest_path(&root, child).exists());
    runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect("the delete publishes the new child's manifest first");
    assert!(table_manifest_path(&root, child).exists());
    runtime.close().expect("close");

    let reopened = open_deterministic(&backend);
    assert_eq!(
        read_value(&reopened, child, b"inherited"),
        Some(b"one".to_vec())
    );
}

/// #3835, the control: a child whose fork-time manifest published is not
/// published again, so even a publish that would fail now leaves its source
/// deletable, and the child's manifest is untouched.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_child_with_a_durable_manifest_never_blocks_its_source_delete() {
    let root = temp_dir_for_api_test("branch-published-child-source-delete");
    let backend = StorageBackend::local_fs(root.clone());
    let parent = branch_with(0x6e);
    let child = branch_with(0x6f);
    let mut runtime = fork_a_flushed_parent(&backend, parent, child, ChildManifest::Published);
    let manifest = std::fs::read(table_manifest_path(&root, child)).expect("the child's manifest");
    backend.inject_manifest_publish_fault(child, true);
    runtime
        .branch(&branch_request(parent, BranchAction::Delete))
        .expect("a durably recorded child keeps its source deletable");
    assert_eq!(
        std::fs::read(table_manifest_path(&root, child)).expect("the child's manifest"),
        manifest,
        "the delete did not publish the child's manifest again"
    );
    runtime.close().expect("close");

    let reopened = open_deterministic(&backend);
    assert_eq!(
        read_value(&reopened, child, b"inherited"),
        Some(b"one".to_vec())
    );
}

#[cfg(feature = "localfs")]
#[test]
fn fork_parent_deletion_cannot_brick_recovery() {
    let root = temp_dir_for_api_test("branch-fork-parent-delete-recovery");
    let backend = StorageBackend::local_fs(root.clone());
    let parent = branch_with(0x62);
    let child = branch_with(0x63);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        runtime
            .branch(&create_request(parent))
            .expect("create parent");
        let first = put_at(&mut runtime, parent, b"lineage", b"one", 10);
        put_at(&mut runtime, parent, b"lineage", b"two", 20);
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkAtVersion {
                    source: parent,
                    version: first.commit_version(),
                },
            ))
            .expect("historical fork");

        // The refusal is what makes the store recoverable: an accepted
        // delete here left the child's recovery re-materialization with no
        // source and permanently bricked the reopen.
        let error = runtime
            .branch(&branch_request(parent, BranchAction::Delete))
            .expect_err("deleting the historical fork's source must refuse");
        assert_eq!(
            error.code(),
            "failed_precondition.storage_api.branch_dependent_children",
            "the refusal must name the dependency, not the generic state class (#3196)"
        );
    }

    let backend = StorageBackend::local_fs(root);
    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen after refused parent delete")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, child, b"lineage"),
        Some(b"one".to_vec()),
        "the historical fork serves its fork-version state after reopen"
    );
}

#[test]
fn branch_delete_unknown_rejects() {
    let runtime = open_runtime();

    let error = runtime
        .branch(&branch_request(branch_with(0x4d), BranchAction::Delete))
        .expect_err("unknown branch rejected");

    assert_eq!(error.class(), StorageApiErrorClass::NotFound);
}

#[test]
fn branch_delete_already_deleted_rejects() {
    let runtime = open_runtime();
    let child = branch_with(0x5b);
    runtime.branch(&create_request(child)).expect("create");
    runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect("delete");

    let error = runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect_err("deleted branch rejected");

    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
    assert_eq!(error.code(), "failed_precondition.storage_api.state");
}

#[test]
fn branch_delete_reports_cleanup_facts() {
    let runtime = open_runtime();
    let child = branch_with(0x4e);
    runtime.branch(&create_request(child)).expect("create");

    let outcome = runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect("delete");
    let cleanup = outcome.cleanup().expect("cleanup facts");

    assert_eq!(outcome.operation(), BranchOperation::Deleted);
    assert_eq!(cleanup.removed_refs(), 0);
    assert_eq!(cleanup.releasable_tables(), 0);
    assert_eq!(cleanup.protected_tables(), 0);
}

#[test]
fn branch_delete_last_required_branch_rejects() {
    let runtime = open_runtime();

    let error = runtime
        .branch(&branch_request(branch(), BranchAction::Delete))
        .expect_err("last branch delete rejected");

    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
}

fn branch_api_source() -> String {
    [include_str!("../branch.rs"), super::RUNTIME_SOURCE]
        .join("\n")
        .to_ascii_lowercase()
}

#[test]
fn branch_api_has_no_merge_method() {
    let source = branch_api_source();

    assert!(!source.contains("merge"));
}

#[test]
fn branch_api_has_no_cherry_pick_method() {
    let source = branch_api_source();

    assert!(!source.contains("cherry"));
}

#[test]
fn branch_api_has_no_revert_method() {
    let source = branch_api_source();

    assert!(!source.contains("revert"));
}

#[test]
fn branch_api_has_no_restore_method() {
    let source = branch_api_source();

    assert!(!source.contains("restore"));
}

#[test]
fn branch_api_has_no_publish_review_method() {
    let source = branch_api_source();

    assert!(!source.contains("pub fn publish"));
    assert!(!source.contains("pub fn review"));
}

/// #2826: after delete + re-fork of the same branch id, recovery must not
/// resurrect the dead predecessor generation's rows into the new fork. The
/// ghost commit is deliberately the LAST global commit before the fork, so
/// the fence's `<=` boundary (record version == visible-at-fork) is exactly
/// what this test exercises; the fresh post-fork commit and the inherited
/// source row pin both legal directions.
#[cfg(feature = "localfs")]
#[test]
fn fork_onto_deleted_name_does_not_resurrect_predecessor_rows_after_reopen() {
    let root = temp_dir_for_api_test("branch-fork-generation-fence");
    let backend = StorageBackend::local_fs(root.clone());
    let source = branch_with(0x71);
    let victim = branch_with(0x70);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        runtime
            .branch(&create_request(source))
            .expect("create source");
        put_at(&mut runtime, source, b"base", b"inherited", 10);
        runtime
            .branch(&create_request(victim))
            .expect("create victim generation 1");
        put_at(&mut runtime, victim, b"ghost", b"dead", 20);
        runtime
            .branch(&branch_request(victim, BranchAction::Delete))
            .expect("delete victim generation 1");
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::ForkCurrent { source },
                Some(BranchGeneration::new(2)),
            ))
            .expect("re-fork the deleted name as generation 2");
        assert_eq!(
            read_value(&runtime, victim, b"ghost"),
            None,
            "live runtime already fences the dead generation"
        );
        put_at(&mut runtime, victim, b"fresh", b"alive", 30);
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, victim, b"ghost"),
        None,
        "recovery must not resurrect the deleted generation's row"
    );
    assert_eq!(
        read_value(&runtime, victim, b"base"),
        Some(b"inherited".to_vec()),
        "the fork keeps serving its inherited source row after reopen"
    );
    assert_eq!(
        read_value(&runtime, victim, b"fresh"),
        Some(b"alive".to_vec()),
        "the new generation's own commit survives reopen"
    );
}

/// #2826 (recreate direction): a fresh empty re-creation of a deleted name
/// must stay empty across reopen — the predecessor's WAL records belong to
/// a dead generation.
#[cfg(feature = "localfs")]
#[test]
fn recreate_after_delete_does_not_resurrect_predecessor_rows_after_reopen() {
    let root = temp_dir_for_api_test("branch-recreate-generation-fence");
    let backend = StorageBackend::local_fs(root.clone());
    let victim = branch_with(0x72);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        runtime
            .branch(&create_request(victim))
            .expect("create victim generation 1");
        // Two ghost commits: the earlier one sits STRICTLY below the
        // recreate point and the later one exactly AT it, so the fence's
        // `<` and `==` arms are both load-bearing here.
        put_at(&mut runtime, victim, b"ghost", b"dead", 10);
        put_at(&mut runtime, victim, b"ghost-two", b"dead-too", 15);
        runtime
            .branch(&branch_request(victim, BranchAction::Delete))
            .expect("delete victim generation 1");
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::Create,
                Some(BranchGeneration::new(2)),
            ))
            .expect("recreate the deleted name as generation 2");
        assert_eq!(
            read_value(&runtime, victim, b"ghost"),
            None,
            "live runtime already fences the dead generation"
        );
        put_at(&mut runtime, victim, b"fresh", b"alive", 20);
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, victim, b"ghost"),
        None,
        "recovery must not resurrect the deleted generation's earlier row"
    );
    assert_eq!(
        read_value(&runtime, victim, b"ghost-two"),
        None,
        "recovery must not resurrect the deleted generation's boundary row"
    );
    assert_eq!(
        read_value(&runtime, victim, b"fresh"),
        Some(b"alive".to_vec()),
        "the new generation's own commit survives reopen"
    );
}

/// #2830 (checkpoint door): a checkpoint captures generation 1's rows; the
/// name is deleted and re-created; recovery must not install the dead
/// generation's checkpoint rows into the fresh branch. Two ghost commits
/// put the fence's strictly-below and at-boundary arms on the line.
#[cfg(feature = "localfs")]
#[test]
fn recreate_after_checkpoint_does_not_resurrect_predecessor_rows() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-recreate-checkpoint-fence");
    let backend = StorageBackend::local_fs(root.clone());
    let victim = branch_with(0x73);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        runtime
            .branch(&create_request(victim))
            .expect("create victim generation 1");
        put_at(&mut runtime, victim, b"ghost", b"dead", 10);
        put_at(&mut runtime, victim, b"ghost-two", b"dead-too", 15);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        runtime
            .branch(&branch_request(victim, BranchAction::Delete))
            .expect("delete victim generation 1");
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::Create,
                Some(BranchGeneration::new(2)),
            ))
            .expect("recreate the deleted name as generation 2");
        put_at(&mut runtime, victim, b"fresh", b"alive", 20);
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, victim, b"ghost"),
        None,
        "checkpointed dead-generation row must not resurrect"
    );
    assert_eq!(
        read_value(&runtime, victim, b"ghost-two"),
        None,
        "checkpointed dead-generation boundary row must not resurrect"
    );
    assert_eq!(
        read_value(&runtime, victim, b"fresh"),
        Some(b"alive".to_vec()),
        "the new generation's own commit survives reopen"
    );
}

/// #2830 (table-manifest door): generation 1's rows are FLUSHED to owned
/// tables (durable table manifest) before the delete; the delete leaves the
/// stale manifest on disk (since #3834 only when its removal fails, which
/// `delete_leaving_the_manifest` stands in for); recovery must not attach the
/// dead generation's tables to the fresh branch, and the open removes the
/// manifest so the reclaim stops keeping them (#3834).
#[cfg(feature = "localfs")]
#[test]
fn recreate_after_flush_does_not_resurrect_predecessor_tables() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-recreate-manifest-fence");
    let backend = StorageBackend::local_fs(root.clone());
    let victim = branch_with(0x74);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        runtime
            .branch(&create_request(victim))
            .expect("create victim generation 1");
        put_at(&mut runtime, victim, b"ghost", b"dead", 10);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(victim),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        delete_leaving_the_manifest(&mut runtime, &root, victim);
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::Create,
                Some(BranchGeneration::new(2)),
            ))
            .expect("recreate the deleted name as generation 2");
        put_at(&mut runtime, victim, b"fresh", b"alive", 20);
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, victim, b"ghost"),
        None,
        "flushed dead-generation table row must not resurrect"
    );
    assert_eq!(
        read_value(&runtime, victim, b"fresh"),
        Some(b"alive".to_vec()),
        "the new generation's own commit survives reopen"
    );
    assert!(
        !table_manifest_path(&root, victim).exists(),
        "the open removes the dead generation's manifest (#3834)"
    );
}

/// #2830 direction control: a LEGITIMATE parentless branch (`created_at`
/// stamped, no delete/recreate anywhere) keeps its flushed tables across
/// reopen — the stale-manifest skip must not fire on a live generation.
/// Kills the `manifest_max_commit_version -> None / Some(default)` stub
/// mutants: either stub misclassifies this manifest as stale and the row
/// vanishes. The initial commit on another branch makes the victim's
/// `created_at` Some (visible > 0), which is what routes recovery through
/// the fence at all.
#[cfg(feature = "localfs")]
#[test]
fn legitimate_flushed_branch_survives_reopen_with_created_at_stamped() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-legit-manifest-not-fenced");
    let backend = StorageBackend::local_fs(root.clone());
    let keeper = branch_with(0x75);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"warm-up", b"one", 5);
        runtime
            .branch(&create_request(keeper))
            .expect("create keeper with created_at stamped");
        put_at(&mut runtime, keeper, b"kept", b"safe", 10);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(keeper),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        // Checkpoint AFTER the flush: replay starts above the row, so the
        // flushed table (via the manifest) is the row's sole recovery
        // source — a wrongly skipped manifest is a lost row, not a
        // WAL-replay-healed one.
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, keeper, b"kept"),
        Some(b"safe".to_vec()),
        "a live generation's flushed table must survive reopen"
    );
}

/// #2830: after delete + recreate + checkpoint + reopen, a timestamp from
/// the DEAD generation's era must stay unresolvable — stale timeline
/// entries seeded into the fresh branch would let fork-at-timestamp
/// resolve a version the generation never had. The fresh-era fork is the
/// in-test direction control. Kills the fence-inversion (`!` deletion)
/// mutant in the timeline seeding.
#[cfg(feature = "localfs")]
#[test]
fn recreated_branch_refuses_dead_generation_timestamps_after_reopen() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-recreate-timeline-fence");
    let backend = StorageBackend::local_fs(root.clone());
    let victim = branch_with(0x76);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        runtime
            .branch(&create_request(victim))
            .expect("create victim generation 1");
        put_at(&mut runtime, victim, b"ghost", b"dead", 10);
        runtime
            .branch(&branch_request(victim, BranchAction::Delete))
            .expect("delete victim generation 1");
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::Create,
                Some(BranchGeneration::new(2)),
            ))
            .expect("recreate as generation 2");
        put_at(&mut runtime, victim, b"fresh", b"alive", 30);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    let error = runtime
        .branch(&branch_request(
            branch_with(0x77),
            BranchAction::ForkAtTimestamp {
                source: victim,
                timestamp: Timestamp::from_micros(10),
            },
        ))
        .expect_err("dead-generation-era timestamp must stay unresolvable");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
    let outcome = runtime
        .branch(&branch_request(
            branch_with(0x78),
            BranchAction::ForkAtTimestamp {
                source: victim,
                timestamp: Timestamp::from_micros(30),
            },
        ))
        .expect("fresh-era timestamp resolves");
    assert_eq!(
        read_value(&runtime, branch_with(0x78), b"fresh"),
        Some(b"alive".to_vec()),
        "the fresh-era fork serves the new generation's row"
    );
    let _ = outcome;
}

/// #2830 direction control: a FORK child's checkpoint-covered timeline
/// keeps its inherited-era entries across reopen — the fence must never
/// filter fork children (their inherited history sits at or below
/// `created_at` by design). Kills the `&&`->`||` mutant in the timeline
/// seeding's parentless qualification.
#[cfg(feature = "localfs")]
#[test]
fn fork_child_keeps_inherited_era_timestamps_after_reopen() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-fork-timeline-not-fenced");
    let backend = StorageBackend::local_fs(root.clone());
    let source = branch_with(0x79);
    let child = branch_with(0x7a);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        runtime
            .branch(&create_request(source))
            .expect("create source");
        put_at(&mut runtime, source, b"lineage", b"one", 10);
        put_at(&mut runtime, source, b"lineage", b"two", 30);
        runtime
            .branch(&branch_request(child, BranchAction::ForkCurrent { source }))
            .expect("fork child");
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    let outcome = runtime
        .branch(&branch_request(
            branch_with(0x7b),
            BranchAction::ForkAtTimestamp {
                source: child,
                timestamp: Timestamp::from_micros(20),
            },
        ))
        .expect("inherited-era timestamp resolves on the fork child after reopen");
    assert_eq!(
        read_value(&runtime, branch_with(0x7b), b"lineage"),
        Some(b"one".to_vec()),
        "the inherited-era fork serves the pre-fork row"
    );
    let _ = outcome;
}

/// #2847: a checkpoint records a non-seeded branch's memtable rows while the
/// branch holds no durable base (the structural guard correctly passes);
/// a LATER flush publishes that branch's table manifest, durably violating
/// the "snapshot never coexists with a non-seeded durable base" invariant
/// from the flush side, where no guard exists. Reopen must COMBINE the
/// manifest base with the checkpoint's (byte-identical) rows — pre-fix it
/// refused with `InvalidSnapshotInstall` and the store was permanently
/// unopenable.
#[cfg(feature = "localfs")]
#[test]
fn checkpoint_then_flush_of_non_seeded_branch_survives_reopen() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-ckpt-then-flush-combine");
    let backend = StorageBackend::local_fs(root.clone());
    let victim = branch_with(0x7c);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"seeded-row", b"base", 5);
        runtime
            .branch(&create_request(victim))
            .expect("create victim");
        put_at(&mut runtime, victim, b"covered", b"both", 10);
        put_at(&mut runtime, victim, b"covered-two", b"both-too", 15);
        // Checkpoint FIRST: victim has no owned tables, so the structural
        // guard passes and the snapshot records victim's memtable rows.
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        // Flush AFTER: victim gains a durable table-manifest base covering
        // the same rows the live snapshot already carries.
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(victim),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        // A WAL-tail row above the flush: replay must still land it.
        put_at(&mut runtime, victim, b"tail", b"walled", 20);
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen must combine the checkpoint with the flushed base, not refuse")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, victim, b"covered"),
        Some(b"both".to_vec()),
        "manifest-and-checkpoint row survives the combine"
    );
    assert_eq!(
        read_value(&runtime, victim, b"covered-two"),
        Some(b"both-too".to_vec()),
        "second overlapping row survives the combine"
    );
    assert_eq!(
        read_value(&runtime, victim, b"tail"),
        Some(b"walled".to_vec()),
        "the WAL-tail row above the flush replays"
    );
    assert_eq!(
        read_value(&runtime, branch(), b"seeded-row"),
        Some(b"base".to_vec()),
        "the seeded branch is untouched"
    );
    // The combined state must be fork-visible: a fresh fork of the victim
    // sees every row the combine reassembled.
    let child = branch_with(0x7e);
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: victim },
        ))
        .expect("fork the combined branch");
    assert_eq!(
        read_value(&runtime, child, b"covered"),
        Some(b"both".to_vec()),
        "fork of the combined branch inherits the manifest-covered row"
    );
    assert_eq!(
        read_value(&runtime, child, b"tail"),
        Some(b"walled".to_vec()),
        "fork of the combined branch inherits the WAL-tail row"
    );
}

/// #2847, the DST seed-52 shape: the non-seeded branch is an eager
/// (fork-at-version) child whose materialized rows live in its memtable.
/// Checkpoint captures them, a later flush makes them durable, and reopen
/// must combine rather than refuse.
#[cfg(feature = "localfs")]
#[test]
fn eager_fork_checkpoint_then_flush_survives_reopen() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("branch-fork-ckpt-then-flush-combine");
    let backend = StorageBackend::local_fs(root.clone());
    let child = branch_with(0x7d);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        let first = put_at(&mut runtime, branch(), b"lineage", b"one", 10);
        put_at(&mut runtime, branch(), b"lineage", b"two", 20);
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkAtVersion {
                    source: branch(),
                    version: first.commit_version(),
                },
            ))
            .expect("eager fork at version");
        put_at(&mut runtime, child, b"own", b"mine", 30);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Branch(child),
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(child),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen must combine the checkpoint with the flushed fork base")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, child, b"lineage"),
        Some(b"one".to_vec()),
        "the fork-materialized pre-fork row survives"
    );
    assert_eq!(
        read_value(&runtime, child, b"own"),
        Some(b"mine".to_vec()),
        "the child's own post-fork row survives"
    );
    assert_eq!(
        read_value(&runtime, branch(), b"lineage"),
        Some(b"two".to_vec()),
        "the source branch stays at its own head"
    );
}

/// #2833: re-fork a deleted name from a source that ITSELF has inherited
/// layers (the EAGER fork path). The dead generation's flushed manifest must
/// not survive as the new generation's recovery provenance — pre-fix, the
/// eager path published no child manifest, the stale gen-1 artifact remained
/// on disk, and the recovered branch silently served gen 1's lineage
/// (dropping `root-new`, inherited via the REAL parent). Since #3795 the eager
/// path publishes gen 2's own manifest in its place. Both flushes are
/// load-bearing: the source flush gives gen 1's layer real tables (else the
/// recovery rebuild heals the staleness), the child flush durably publishes
/// gen 1's manifest.
#[cfg(feature = "localfs")]
#[test]
fn eager_refork_over_deleted_name_recovers_current_lineage() {
    let root = temp_dir_for_api_test("triage-eager-refork");
    let backend = StorageBackend::local_fs(root.clone());
    let mid = branch_with(0x87);
    let leaf = branch_with(0x88);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("open 1")
        .into_runtime();
        put_at(&mut runtime, branch(), b"root-old", b"old-v", 10);
        // Flush DEFAULT first: gen 1's inherited layer must reference real
        // flushed source tables (a table-less layer counts as layer-less and
        // the #2820 recovery rebuild would heal the staleness).
        runtime
            .enqueue_maintenance(&crate::api::MaintenanceRequest::new(
                crate::api::MaintenanceTask::Flush,
                crate::api::MaintenanceScope::Branch(branch()),
            ))
            .expect("enqueue default flush");
        runtime.drain_maintenance().expect("drain default flush");
        // leaf gen 1: COW fork of default (publishes a child manifest with
        // gen 1's inherited provenance).
        runtime
            .branch(&branch_request(
                leaf,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork leaf gen 1");
        put_at(&mut runtime, branch(), b"root-new", b"new-v", 20);
        // mid: fork of default AFTER root-new (mid has an inherited layer).
        runtime
            .branch(&branch_request(
                mid,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork mid");
        // Flush the gen-1 leaf: the flush publishes its table manifest WITH
        // the gen-1 inherited-layer record — the artifact that must not
        // outlive the generation.
        put_at(&mut runtime, leaf, b"leaf-ghost", b"dead", 25);
        runtime
            .enqueue_maintenance(&crate::api::MaintenanceRequest::new(
                crate::api::MaintenanceTask::Flush,
                crate::api::MaintenanceScope::Branch(leaf),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        // delete leaf gen 1, leaving its manifest (#3834), and re-fork the
        // name from MID (source has inherited layers -> EAGER path, durable
        // since #3795 -> gen 2's manifest).
        delete_leaving_the_manifest(&mut runtime, &root, leaf);
        runtime
            .branch(&BranchRequest::new(
                leaf,
                BranchAction::ForkCurrent { source: mid },
                Some(BranchGeneration::new(2)),
            ))
            .expect("re-fork leaf gen 2 from mid");
        // The eager re-fork replaced gen 1's stale manifest with gen 2's own
        // (#3795), and the layered mid fork published one; the reopen below
        // proves the manifest carries gen 2's lineage.
        assert!(
            table_manifest_path(&root, leaf).exists(),
            "the eager re-fork publishes the new generation's manifest"
        );
        assert!(
            table_manifest_path(&root, mid).exists(),
            "the layered fork keeps publishing its manifest"
        );
        put_at(&mut runtime, leaf, b"leaf-own", b"own-v", 30);
        assert_eq!(
            read_value(&runtime, leaf, b"root-new"),
            Some(b"new-v".to_vec()),
            "live: gen 2 inherits root-new via mid"
        );
    }
    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, leaf, b"root-new"),
        Some(b"new-v".to_vec()),
        "recovered gen 2 must inherit root-new via mid, not gen 1's stale lineage"
    );
    assert_eq!(
        read_value(&runtime, leaf, b"leaf-own"),
        Some(b"own-v".to_vec()),
        "recovered gen 2 keeps its own row"
    );
    assert_eq!(
        read_value(&runtime, leaf, b"leaf-ghost"),
        None,
        "gen 1's own row stays dead"
    );
}

/// On-disk path of a branch's table-manifest object (`tables/<branch>/manifest`
/// + the `.object@` suffix).
#[cfg(feature = "localfs")]
fn table_manifest_path(root: &std::path::Path, branch_id: BranchId) -> std::path::PathBuf {
    root.join(format!("tables/{branch_id}/manifest.object@"))
}

/// #3834: delete `branch_id`, then put its table manifest back. Since #3834 a
/// delete removes the manifest; it stays only when that removal fails or
/// meets a busy publish slot, or when the delete predates #3834. The tests of
/// the defenses against a dead generation's manifest need it on disk.
#[cfg(feature = "localfs")]
fn delete_leaving_the_manifest(
    runtime: &mut StorageRuntime<'_>,
    root: &std::path::Path,
    branch_id: BranchId,
) {
    let manifest = table_manifest_path(root, branch_id);
    let bytes = std::fs::read(&manifest).expect("the branch published a table manifest");
    runtime
        .branch(&branch_request(branch_id, BranchAction::Delete))
        .expect("delete");
    assert!(!manifest.exists(), "the delete removes the manifest");
    std::fs::create_dir_all(manifest.parent().expect("manifest directory"))
        .expect("the branch's table directory");
    std::fs::write(&manifest, bytes).expect("put the dead generation's manifest back");
}

/// #2833 direction control: an eager fork onto a FRESH name (no predecessor,
/// nothing to remove) recovers its current lineage — the removal arm is a
/// `NotFound` no-op there, and since #3795 the child's own manifest carries it.
#[cfg(feature = "localfs")]
#[test]
fn eager_fork_on_fresh_name_recovers_current_lineage() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("eager-fork-fresh-name");
    let backend = StorageBackend::local_fs(root.clone());
    let mid = branch_with(0x89);
    let leaf = branch_with(0x8a);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"root-row", b"root-v", 10);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch()),
            ))
            .expect("enqueue default flush");
        runtime.drain_maintenance().expect("drain default flush");
        runtime
            .branch(&branch_request(
                mid,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork mid (layered)");
        runtime
            .branch(&branch_request(
                leaf,
                BranchAction::ForkCurrent { source: mid },
            ))
            .expect("eager fork leaf from mid on a fresh name");
        put_at(&mut runtime, leaf, b"leaf-own", b"own-v", 20);
    }
    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, leaf, b"root-row"),
        Some(b"root-v".to_vec()),
        "fresh-name eager fork inherits through the chain after reopen"
    );
    assert_eq!(
        read_value(&runtime, leaf, b"leaf-own"),
        Some(b"own-v".to_vec()),
        "fresh-name eager fork keeps its own row"
    );
}

/// #2850: the recovered commit clock must never regress below the surviving
/// branch catalog's version anchors. Branch lifecycle ops are durably fenced,
/// so the catalog (with `created_at` / fork anchors) survives a crash that
/// sheds the unsynced WAL under Standard durability — the allocator must
/// resume ABOVE those anchors, or every version-anchored catalog fact
/// (generation fences, fork re-materialization) silently refers to different
/// content on the restarted clock.
#[cfg(feature = "localfs")]
#[test]
fn recovered_commit_clock_stays_above_surviving_catalog_anchors() {
    use crate::testkit::FsModel;

    let root = temp_dir_for_api_test("clock-above-catalog-anchors");
    let backend = StorageBackend::reordering_local_fs(root.clone());
    let anchor = branch_with(0x7f);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        // Three unsynced commits under Standard's coalescing window.
        put_at(&mut runtime, branch(), b"shed-a", b"1", 10);
        put_at(&mut runtime, branch(), b"shed-b", b"2", 20);
        let last = put_at(&mut runtime, branch(), b"shed-c", b"3", 30);
        assert_eq!(last.commit_version(), CommitVersion::new(3));
        // The durably-fenced catalog publish stamps created_at = 3.
        runtime
            .branch(&create_request(anchor))
            .expect("create anchor branch");
        drop(runtime);
        // Power loss: unsynced WAL bytes shed; the catalog object survives.
        backend
            .reordering_crash(FsModel::OrderedAtomic, 7)
            .expect("materialize crash");
    }

    let mut runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen after crash")
    .into_runtime();
    // Precondition, not the oracle: the crash must actually shed the
    // unsynced commits, or this test silently goes vacuous.
    assert_eq!(
        read_value(&runtime, branch(), b"shed-a"),
        None,
        "precondition: the ordered-atomic crash must shed the unsynced WAL"
    );
    let summary = put_at(&mut runtime, branch(), b"fresh", b"f", 40);
    assert!(
        summary.commit_version() > CommitVersion::new(3),
        "recovered clock must resume above the surviving catalog anchor \
         (created_at=3), got {:?}",
        summary.commit_version()
    );
}

/// #2850, the behavioral half: a commit accepted on the restarted clock at a
/// version at/below a surviving `created_at` anchor is silently eaten by the
/// #2830/#2826 generation fences at the NEXT recovery — an acked row
/// vanishes (the DST's Gap shape). With the clock fixed the fences stay
/// sound by construction.
#[cfg(feature = "localfs")]
#[test]
fn post_crash_commits_survive_the_next_reopen_despite_catalog_anchors() {
    use crate::testkit::FsModel;

    let root = temp_dir_for_api_test("post-crash-commit-survives-fences");
    let backend = StorageBackend::reordering_local_fs(root.clone());
    let anchor = branch_with(0x80);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"shed-a", b"1", 10);
        put_at(&mut runtime, branch(), b"shed-b", b"2", 20);
        put_at(&mut runtime, branch(), b"shed-c", b"3", 30);
        runtime
            .branch(&create_request(anchor))
            .expect("create anchor branch");
        drop(runtime);
        backend
            .reordering_crash(FsModel::OrderedAtomic, 7)
            .expect("materialize crash");
    }
    {
        let mut runtime = reopen_after_drop(|| {
            StorageRuntime::open_with_backend(
                StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
                &backend,
            )
        })
        .expect("reopen after crash")
        .into_runtime();
        // An acked commit on the anchor branch after the lossy reopen.
        put_at(&mut runtime, anchor, b"kept", b"alive", 40);
        // Clean close: this row is durable.
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("clean reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, anchor, b"kept"),
        Some(b"alive".to_vec()),
        "an acked post-crash commit must survive the next reopen"
    );
}

/// #2850, the deleted-descriptor arm: a DEAD branch's anchors (deletion
/// watermark, creation stamp) are still allocated versions — the recovered
/// clock must resume above them too, or the acked-deletion fences judge the
/// restarted clock's commits against a dead generation's era.
#[cfg(feature = "localfs")]
#[test]
fn recovered_commit_clock_stays_above_deleted_branch_anchors() {
    use crate::testkit::FsModel;

    let root = temp_dir_for_api_test("clock-above-deleted-anchors");
    let backend = StorageBackend::reordering_local_fs(root.clone());
    let victim = branch_with(0x81);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"shed-a", b"1", 10);
        put_at(&mut runtime, branch(), b"shed-b", b"2", 20);
        put_at(&mut runtime, branch(), b"shed-c", b"3", 30);
        // Durably-fenced create THEN delete: the catalog's only surviving
        // anchor for this name is a Deleted descriptor (created_at=3,
        // deleted_at=3).
        runtime
            .branch(&create_request(victim))
            .expect("create victim");
        runtime
            .branch(&branch_request(victim, BranchAction::Delete))
            .expect("delete victim");
        drop(runtime);
        backend
            .reordering_crash(FsModel::OrderedAtomic, 7)
            .expect("materialize crash");
    }

    let mut runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen after crash")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, branch(), b"shed-a"),
        None,
        "precondition: the ordered-atomic crash must shed the unsynced WAL"
    );
    let summary = put_at(&mut runtime, branch(), b"fresh", b"f", 40);
    assert!(
        summary.commit_version() > CommitVersion::new(3),
        "recovered clock must resume above the DEAD descriptor's anchors, got {:?}",
        summary.commit_version()
    );
}

/// #2852: `fork_current` must anchor on the source's current CONTENT
/// watermark, not on retained-timeline coverage. After a lossy crash,
/// flush-published tables recover content whose (version→timestamp)
/// timeline facts shed with the WAL — the checkpoint's timeline groups
/// cover only their own watermark. The timeline-based resolution degraded
/// to "no retained history" and silently forked an EMPTY child over a
/// fully-populated source (the DST's live-step `LostAck` shape: seeds
/// 83/154/164/178 on tracker #2828).
#[cfg(feature = "localfs")]
#[test]
fn fork_current_captures_content_that_outlives_timeline_coverage() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};
    use crate::testkit::FsModel;

    let root = temp_dir_for_api_test("fork-current-content-beyond-timeline");
    let backend = StorageBackend::reordering_local_fs(root.clone());
    let expected_watermark;
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"early", b"e", 10);
        // Checkpoint: persisted timeline coverage ends HERE.
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        // Post-checkpoint commits, then a flush: the rows become durable
        // through the table manifest while their timeline facts live only
        // in the (unsynced) WAL.
        put_at(&mut runtime, branch(), b"late-a", b"1", 20);
        let last = put_at(&mut runtime, branch(), b"late-b", b"2", 30);
        expected_watermark = last.commit_version();
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch()),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        drop(runtime);
        backend
            .reordering_crash(FsModel::OrderedAtomic, 7)
            .expect("materialize crash");
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen after crash")
    .into_runtime();
    // Precondition, not the oracle: the flushed post-checkpoint content must
    // recover, or the choreography failed to produce content-beyond-timeline.
    assert_eq!(
        read_value(&runtime, branch(), b"late-b"),
        Some(b"2".to_vec()),
        "precondition: flush-published post-checkpoint content must recover"
    );
    let child = branch_with(0x82);
    let outcome = runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork_current of a populated source");
    assert_eq!(
        outcome.fork_version(),
        Some(expected_watermark),
        "fork_current must anchor on the source's content watermark"
    );
    assert_eq!(
        read_value(&runtime, child, b"late-b"),
        Some(b"2".to_vec()),
        "the child must serve content that outlived timeline coverage"
    );
    assert_eq!(
        read_value(&runtime, child, b"early"),
        Some(b"e".to_vec()),
        "the child must serve the checkpoint-covered content too"
    );
}

/// #2852's availability leg (#2853): after a lossy crash, flush-published
/// content outlives the WAL that recorded its commits. The retained timeline
/// must not vanish into the empty post-elision scan. A fork at a version the
/// checkpoint's timeline covers succeeds. So does one whose WAL record was
/// shed: its rows survived in the flushed table and carry its stamp, and
/// recovery completes the timeline from them (#3798, DUR-020). A version past
/// the branch's content keeps refusing.
#[cfg(feature = "localfs")]
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one lossy-crash trajectory and its three fork outcomes"
)]
fn fork_at_version_inside_surviving_timeline_coverage_succeeds_after_lossy_crash() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};
    use crate::testkit::FsModel;

    let root = temp_dir_for_api_test("fork-at-version-surviving-timeline");
    let backend = StorageBackend::reordering_local_fs(root.clone());
    let covered_version;
    let shed_version;
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        covered_version = put_at(&mut runtime, branch(), b"early", b"e", 10).commit_version();
        // Complete the live retained-timeline index (a timestamp read scans
        // and seeds it) so the checkpoint captures its timeline group — the
        // recovered index then provably covers the pre-checkpoint prefix.
        let warmed = runtime
            .read_point(&PointReadRequest::new(
                branch(),
                engine_space(),
                api_key(b"early"),
                ReadBound::AtTimestamp(strata_core::Timestamp::from_micros(10)),
            ))
            .expect("timestamp read completes the timeline index");
        assert!(warmed.row().is_some(), "warm read must see the early row");
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        put_at(&mut runtime, branch(), b"late-a", b"1", 20);
        shed_version = put_at(&mut runtime, branch(), b"late-b", b"2", 30).commit_version();
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch()),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        drop(runtime);
        backend
            .reordering_crash(FsModel::OrderedAtomic, 7)
            .expect("materialize crash");
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
            &backend,
        )
    })
    .expect("reopen after crash")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, branch(), b"late-b"),
        Some(b"2".to_vec()),
        "precondition: flush-published post-checkpoint content must recover"
    );

    // Inside the surviving coverage: the checkpoint-covered version forks.
    let child = branch_with(0x84);
    let outcome = runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkAtVersion {
                source: branch(),
                version: covered_version,
            },
        ))
        .expect("fork at a version the surviving timeline provably covers");
    assert_eq!(outcome.fork_version(), Some(covered_version));
    assert_eq!(
        read_value(&runtime, child, b"early"),
        Some(b"e".to_vec()),
        "the fork serves the covered prefix",
    );
    assert_eq!(
        read_value(&runtime, child, b"late-a"),
        None,
        "post-fork-version content must not leak into the child",
    );

    // Its WAL record was shed, but its rows carry the stamp: it forks too.
    let shed_child = branch_with(0x85);
    let outcome = runtime
        .branch(&branch_request(
            shed_child,
            BranchAction::ForkAtVersion {
                source: branch(),
                version: shed_version,
            },
        ))
        .expect("fork at a version whose rows survived the crash");
    assert_eq!(outcome.fork_version(), Some(shed_version));
    assert_eq!(
        read_value(&runtime, shed_child, b"late-b"),
        Some(b"2".to_vec()),
        "the fork serves the flushed content at its version",
    );

    // Past the branch's content: no commit to fork at, so the refusal stays.
    let error = runtime
        .branch(&branch_request(
            branch_with(0x86),
            BranchAction::ForkAtVersion {
                source: branch(),
                version: CommitVersion::new(shed_version.as_u64() + 1),
            },
        ))
        .expect_err("a version past the content keeps refusing");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
}

/// #3798: a fork child its parent chain cannot seed (here its parent was
/// deleted) still leaves recovery with a complete timeline holding its own
/// commits. #3790: it also holds the history its inherited layers serve, read
/// from their rows, so the child reads that history by time and by version and
/// names its first commit.
#[cfg(feature = "localfs")]
#[test]
fn a_fork_child_of_a_deleted_parent_reopens_with_a_complete_timeline() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("fork-child-of-deleted-parent-timeline");
    let backend = StorageBackend::local_fs(root);
    let open = || {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::DeterministicInline,
                ),
            &backend,
        )
    };
    let parent = branch_with(0x87);
    let child = branch_with(0x88);
    let (inherited, own) = {
        let mut runtime = open().expect("durable open").into_runtime();
        runtime
            .branch(&create_request(parent))
            .expect("create parent");
        let inherited = put_at(&mut runtime, parent, b"inherited", b"p", 10);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(parent),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: parent },
            ))
            .expect("fork the flushed parent");
        let own = put_at(&mut runtime, child, b"own", b"c", 20);
        runtime
            .branch(&branch_request(parent, BranchAction::Delete))
            .expect("delete the parent of a copy-on-write child");
        // Dropped without a close: a crash.
        (inherited, own)
    };

    let runtime =
        reopen_after_drop(|| open().map(StorageOpenOutcome::into_runtime)).expect("reopen");
    assert!(
        runtime
            .retained_timeline_complete_for_test(child)
            .expect("timeline state"),
        "the child leaves recovery with a complete timeline",
    );
    let looked_up = runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(child, own.commit_version()))
        .expect("the child's own commit is on its timeline");
    assert_eq!(looked_up.timestamp(), own.commit_timestamp());
    assert_eq!(
        read_value(&runtime, child, b"inherited"),
        Some(b"p".to_vec())
    );
    let matched = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            child,
            Timestamp::from_micros(15),
        ))
        .expect("the inherited commit is on the child's timeline")
        .matched_version();
    assert_eq!(matched, inherited.commit_version());
    let looked_up = runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(child, inherited.commit_version()))
        .expect("the inherited commit's version reads");
    assert_eq!(looked_up.timestamp(), inherited.commit_timestamp());
    let error = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            child,
            Timestamp::from_micros(5),
        ))
        .expect_err("before the child's history");
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(edge, CommitTimelineEdge::BeforeFirstCommit);
}

/// #2852 direction control: the #2521 legitimate-empty-fork case — a source
/// with NO rows at all — must keep forking an empty child (parent linkage,
/// fork version zero) rather than start refusing.
#[cfg(feature = "localfs")]
#[test]
fn fork_current_of_a_rowless_source_stays_a_legitimate_empty_fork() {
    let root = temp_dir_for_api_test("fork-current-rowless-source");
    let backend = StorageBackend::local_fs(root);
    let runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard),
        &backend,
    )
    .expect("durable open")
    .into_runtime();
    let empty_source = branch_with(0x83);
    runtime
        .branch(&create_request(empty_source))
        .expect("create empty source");
    let child = branch_with(0x84);
    let outcome = runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent {
                source: empty_source,
            },
        ))
        .expect("fork_current of a rowless source is the legitimate empty fork");
    assert_eq!(
        outcome.fork_version(),
        Some(CommitVersion::ZERO),
        "a rowless source forks at version zero"
    );
    assert_eq!(
        outcome.source_branch_id(),
        Some(empty_source),
        "the empty fork keeps its parent linkage"
    );
    assert_eq!(
        read_value(&runtime, child, b"anything"),
        None,
        "the empty fork serves no rows"
    );
}

/// #2833: a checkpoint captured while gen-1 of a branch name lived survives
/// that name's delete + re-creation BY FORK. The dead generation's rows all
/// sit at `version <= created_at` of the new generation (#2826/#2850), the
/// same band the WAL fence already drops unconditionally — but the
/// checkpoint-row fence exempted fork children, so the dead rows installed
/// into the re-created name at the next reopen (the DST's reopen-Phantom
/// shape: seeds 94/134/142/180 on tracker #2828). Inherited content is NOT
/// the checkpoint's job: the fork rebuild re-materializes it from the live
/// parent.
#[cfg(feature = "localfs")]
#[test]
fn refork_of_a_deleted_name_does_not_resurrect_dead_generation_checkpoint_rows() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("refork-no-dead-checkpoint-rows");
    let backend = StorageBackend::local_fs(root);
    let victim = branch_with(0x85);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"base", b"b", 5);
        put_at(&mut runtime, branch(), b"base-two", b"b2", 10);
        // Gen-1 life: an eager fork child with a distinctive own row.
        runtime
            .branch(&branch_request(
                victim,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork gen-1 victim");
        put_at(&mut runtime, victim, b"dead-own", b"gone", 15);
        // Clean close: the reopen below rebuilds the victim's rows as plain
        // recovered rows (a live eager fork holds volatile tables, which
        // defer checkpoints as manifest-publish debt).
    }
    {
        let mut runtime = reopen_after_drop(|| {
            StorageRuntime::open_with_backend(
                StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                    .with_maintenance_scheduling_policy(
                        crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                    ),
                &backend,
            )
        })
        .expect("first reopen")
        .into_runtime();
        // The checkpoint records the victim's gen-1 rows (inherited + own).
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        // Kill gen-1, re-create the SAME name by fork (gen 2). Its
        // `created_at` upper-bounds every gen-1 version.
        runtime
            .branch(&branch_request(victim, BranchAction::Delete))
            .expect("delete gen-1 victim");
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::ForkCurrent { source: branch() },
                Some(BranchGeneration::new(2)),
            ))
            .expect("re-fork victim as gen 2");
        put_at(&mut runtime, victim, b"new-own", b"alive", 20);
        // Clean close: the stale checkpoint is the latest one on disk.
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, victim, b"dead-own"),
        None,
        "a dead generation's checkpoint row must not resurrect into the re-forked name"
    );
    assert_eq!(
        read_value(&runtime, victim, b"base"),
        Some(b"b".to_vec()),
        "gen-2's inherited content re-materializes from the live parent"
    );
    assert_eq!(
        read_value(&runtime, victim, b"base-two"),
        Some(b"b2".to_vec()),
        "the full inherited slice survives the fence"
    );
    assert_eq!(
        read_value(&runtime, victim, b"new-own"),
        Some(b"alive".to_vec()),
        "gen-2's own post-fork row survives"
    );
    assert_eq!(
        read_value(&runtime, branch(), b"base"),
        Some(b"b".to_vec()),
        "the parent is untouched"
    );
}

/// #2833 direction control: the fence keeps a fork child's OWN rows
/// (`version > created_at`). Recovery does not replay the WAL below the
/// snapshot watermark for non-seeded branches, so the checkpoint is the
/// child's own row's sole source here — a fence that over-drops loses it.
#[cfg(feature = "localfs")]
#[test]
fn fork_child_own_rows_survive_reopen_through_the_checkpoint() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("fork-child-own-rows-via-checkpoint");
    let backend = StorageBackend::local_fs(root);
    let child = branch_with(0x86);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"base", b"b", 5);
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork child");
        // Close and reopen so the child's rebuilt rows carry no
        // manifest-publish debt (a live eager fork defers checkpoints).
    }
    {
        let mut runtime = reopen_after_drop(|| {
            StorageRuntime::open_with_backend(
                StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                    .with_maintenance_scheduling_policy(
                        crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                    ),
                &backend,
            )
        })
        .expect("first reopen")
        .into_runtime();
        // An own row ABOVE created_at, then a checkpoint covering it.
        put_at(&mut runtime, child, b"own", b"kept", 10);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, child, b"own"),
        Some(b"kept".to_vec()),
        "the child's own above-created_at row must install from the checkpoint"
    );
    assert_eq!(
        read_value(&runtime, child, b"base"),
        Some(b"b".to_vec()),
        "the child's inherited content survives"
    );
}

/// #2856 probe: the version the branch's retained timeline resolves at or
/// before `timestamp`, or the refusal's error class.
#[cfg(feature = "localfs")]
fn timeline_version_at(
    runtime: &StorageRuntime<'_>,
    branch_id: BranchId,
    timestamp: u64,
) -> Result<CommitVersion, StorageApiErrorClass> {
    runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch_id,
            Timestamp::from_micros(timestamp),
        ))
        .map(TimestampLookupOutcome::matched_version)
        .map_err(|error| error.class())
}

/// #2856 probe: the timestamp the branch's retained timeline records for
/// `version`, or the refusal's error class.
#[cfg(feature = "localfs")]
fn timeline_timestamp_of(
    runtime: &StorageRuntime<'_>,
    branch_id: BranchId,
    version: CommitVersion,
) -> Result<Timestamp, StorageApiErrorClass> {
    runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(branch_id, version))
        .map(VersionLookupOutcome::timestamp)
        .map_err(|error| error.class())
}

/// #2856: the timeline twin of #2833. A checkpoint captured while gen-1 of
/// a branch name lived carries that generation's (version -> timestamp)
/// group; after the name is deleted and re-created BY FORK, that stale
/// checkpoint is still the latest on disk. Its group must not seed the new
/// generation's retained timeline: the dead generation's own commit would
/// resolve under the new generation's id, and a group-seeded (complete)
/// index would also skip the parent-derived completion, hiding parent
/// history the re-fork legitimately inherited.
#[cfg(feature = "localfs")]
#[test]
fn refork_of_a_deleted_name_does_not_seed_dead_generation_checkpoint_timeline() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("refork-no-dead-checkpoint-timeline");
    let backend = StorageBackend::local_fs(root);
    let victim = branch_with(0x89);
    let (base_two, dead_own) = {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"base", b"b", 5);
        let base_two = put_at(&mut runtime, branch(), b"base-two", b"b2", 10).commit_version();
        runtime
            .branch(&branch_request(
                victim,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork gen-1 victim");
        let dead_own = put_at(&mut runtime, victim, b"dead-own", b"gone", 15).commit_version();
        // Clean close: the reopen below recovers the victim as plain rows, so
        // the checkpoint in the next session is not deferred.
        (base_two, dead_own)
    };
    let (parent_after_delete, new_own) = {
        let mut runtime = reopen_after_drop(|| {
            StorageRuntime::open_with_backend(
                StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                    .with_maintenance_scheduling_policy(
                        crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                    ),
                &backend,
            )
        })
        .expect("first reopen")
        .into_runtime();
        // The checkpoint records the victim's gen-1 timeline group
        // (inherited entries plus its own dead-own commit).
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        runtime
            .branch(&branch_request(victim, BranchAction::Delete))
            .expect("delete gen-1 victim");
        // Parent history gen-1 never saw but gen-2 inherits.
        let parent_after_delete =
            put_at(&mut runtime, branch(), b"base-three", b"b3", 17).commit_version();
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::ForkCurrent { source: branch() },
                Some(BranchGeneration::new(2)),
            ))
            .expect("re-fork victim as gen 2");
        let new_own = put_at(&mut runtime, victim, b"new-own", b"alive", 20).commit_version();
        // Clean close: the live eager fork defers the close checkpoint, so
        // the stale gen-1 checkpoint stays the latest one on disk.
        (parent_after_delete, new_own)
    };

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        timeline_timestamp_of(&runtime, victim, dead_own),
        Err(StorageApiErrorClass::HistoryUnavailable),
        "the dead generation's own commit must not resolve on the re-forked name"
    );
    assert_eq!(
        timeline_version_at(&runtime, victim, 18),
        Ok(parent_after_delete),
        "as-of-time on the re-forked name resolves through the parent history it inherited"
    );
    // Direction controls: inherited and own history both survive.
    assert_eq!(
        timeline_version_at(&runtime, victim, 12),
        Ok(base_two),
        "the re-fork keeps the parent's pre-fork history"
    );
    assert_eq!(
        timeline_timestamp_of(&runtime, victim, new_own),
        Ok(Timestamp::from_micros(20)),
        "the new generation's own commit resolves"
    );
    assert_eq!(
        timeline_timestamp_of(&runtime, branch(), parent_after_delete),
        Ok(Timestamp::from_micros(17)),
        "the parent's timeline is untouched"
    );
}

/// #2856 direction control: a live (never deleted) fork child's OWN commit
/// below the checkpoint watermark has the checkpoint group as its only
/// timeline carrier — recovery does not replay the WAL below the watermark
/// for non-seeded branches — so the generation fence must keep a group cut
/// after the child's creation.
#[cfg(feature = "localfs")]
#[test]
fn fork_child_own_timeline_survives_reopen_through_the_checkpoint() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("fork-child-own-timeline-via-checkpoint");
    let backend = StorageBackend::local_fs(root);
    let child = branch_with(0x8a);
    let base = {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        let base = put_at(&mut runtime, branch(), b"base", b"b", 5).commit_version();
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork child");
        base
    };
    let own = {
        let mut runtime = reopen_after_drop(|| {
            StorageRuntime::open_with_backend(
                StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                    .with_maintenance_scheduling_policy(
                        crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                    ),
                &backend,
            )
        })
        .expect("first reopen")
        .into_runtime();
        let own = put_at(&mut runtime, child, b"own", b"kept", 10).commit_version();
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        own
    };

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        timeline_timestamp_of(&runtime, child, own),
        Ok(Timestamp::from_micros(10)),
        "the child's own below-watermark commit must seed from the checkpoint group"
    );
    assert_eq!(
        timeline_version_at(&runtime, child, 7),
        Ok(base),
        "the child's inherited history survives"
    );
}

/// #2856 direction control: the PARENTLESS re-creation keeps its #2830
/// timeline fence — the stale gen-1 group's entries (all at or below the
/// new generation's creation point) never seed gen 2.
#[cfg(feature = "localfs")]
#[test]
fn parentless_recreate_does_not_seed_dead_generation_checkpoint_timeline() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("parentless-recreate-no-dead-timeline");
    let backend = StorageBackend::local_fs(root);
    let victim = branch_with(0x8b);
    let deferrer = branch_with(0x8c);
    let (dead_own, new_own) = {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"base", b"b", 5);
        runtime
            .branch(&create_request(victim))
            .expect("create gen-1 victim");
        let dead_own = put_at(&mut runtime, victim, b"dead-own", b"gone", 15).commit_version();
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        runtime
            .branch(&branch_request(victim, BranchAction::Delete))
            .expect("delete gen-1 victim");
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::Create,
                Some(BranchGeneration::new(2)),
            ))
            .expect("re-create victim as gen 2");
        let new_own = put_at(&mut runtime, victim, b"new-own", b"alive", 20).commit_version();
        // A live eager fork defers the close checkpoint, keeping the stale
        // gen-1 checkpoint the latest one on disk.
        runtime
            .branch(&branch_request(
                deferrer,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("eager fork");
        (dead_own, new_own)
    };

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        timeline_timestamp_of(&runtime, victim, dead_own),
        Err(StorageApiErrorClass::HistoryUnavailable),
        "the dead generation's commit must not resolve on the re-created name"
    );
    assert_eq!(
        timeline_version_at(&runtime, victim, 17),
        Err(StorageApiErrorClass::HistoryUnavailable),
        "a parentless gen 2 has no history before its own first commit"
    );
    assert_eq!(
        timeline_timestamp_of(&runtime, victim, new_own),
        Ok(Timestamp::from_micros(20)),
        "the new generation's own commit resolves"
    );
}

/// #2855, the seed-183 Gap shape: a COW fork built over a source whose
/// in-fork sealed tables are VOLATILE (an eager fork child's materialized
/// table has no durable catalog entry) yields a child whose fork-time
/// manifest publish fails best-effort. The child then LOOKS layered, the
/// #2820 delete guard exempts it, the parent delete is allowed — and at the
/// next reopen the child recovers layer-less, the fork rebuild skips its
/// Deleted parent, and the entire inherited slice silently vanishes.
#[cfg(feature = "localfs")]
#[test]
fn cow_fork_over_a_volatile_source_keeps_inheritance_across_reopen() {
    let root = temp_dir_for_api_test("cow-over-volatile-keeps-inheritance");
    let backend = StorageBackend::local_fs(root);
    let mid = branch_with(0x87);
    let leaf = branch_with(0x88);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        put_at(&mut runtime, branch(), b"base", b"b", 5);
        // Eager fork child: `mid` holds a volatile materialized table.
        runtime
            .branch(&branch_request(
                mid,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("eager fork of an unflushed source");
        put_at(&mut runtime, mid, b"mid-own", b"m", 10);
        // The trigger: a fork whose COW eligibility sees mid's volatile table.
        runtime
            .branch(&branch_request(
                leaf,
                BranchAction::ForkCurrent { source: mid },
            ))
            .expect("fork of the eager child");
        // Whether this delete succeeds is exactly what the fix changes
        // (pre-fix: allowed, the leaf looks layered; post-fix: refused, the
        // leaf is layer-less and recovery-depends on mid). The oracle below
        // is the leaf's CONTENT after reopen, so the outcome is recorded
        // and deliberately not asserted here.
        let _version_dependent = runtime.branch(&branch_request(mid, BranchAction::Delete));
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, leaf, b"base"),
        Some(b"b".to_vec()),
        "the leaf must keep its transitively inherited row across reopen"
    );
    assert_eq!(
        read_value(&runtime, leaf, b"mid-own"),
        Some(b"m".to_vec()),
        "the leaf must keep the mid-generation row across reopen"
    );
}

/// #2855, the seed-134 Phantom shape: a branch name whose gen-1 was a COW
/// child WITH a published manifest is deleted, then re-created by forking a
/// VOLATILE source. Pre-fix the gen-2 publish fails (volatile layer target),
/// the `layers == 0` stale-manifest removal never runs, and the next reopen
/// adopts the DEAD gen-1's manifest as the re-created name's provenance —
/// serving content the gen-2 lineage never had.
#[cfg(feature = "localfs")]
#[test]
fn refork_over_a_deleted_name_does_not_adopt_the_dead_generations_manifest() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let root = temp_dir_for_api_test("refork-no-dead-manifest-adoption");
    let backend = StorageBackend::local_fs(root.clone());
    let victim = branch_with(0x89);
    let aux = branch_with(0x8a);
    let helper = branch_with(0x8b);
    {
        let mut runtime = StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
                ),
            &backend,
        )
        .expect("durable open")
        .into_runtime();
        // Gen-1 life: COW child over the seeded branch's FLUSHED (durable)
        // tables — its manifest publish succeeds and lands on disk.
        put_at(&mut runtime, branch(), b"dead-marker", b"gone", 5);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch()),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        runtime
            .branch(&branch_request(
                victim,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("gen-1 COW fork over durable tables");
        delete_leaving_the_manifest(&mut runtime, &root, victim);
        // A volatile source for gen-2: an eager child of an unflushed branch.
        runtime
            .branch(&create_request(aux))
            .expect("create aux source");
        put_at(&mut runtime, aux, b"aux-row", b"a", 10);
        runtime
            .branch(&branch_request(
                helper,
                BranchAction::ForkCurrent { source: aux },
            ))
            .expect("eager fork of the unflushed aux");
        put_at(&mut runtime, helper, b"helper-own", b"h", 15);
        // Re-create the victim NAME by forking the volatile-backed helper.
        runtime
            .branch(&BranchRequest::new(
                victim,
                BranchAction::ForkCurrent { source: helper },
                Some(BranchGeneration::new(2)),
            ))
            .expect("re-fork victim as gen 2 over a volatile source");
    }

    let runtime = reopen_after_drop(|| {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    })
    .expect("reopen")
    .into_runtime();
    assert_eq!(
        read_value(&runtime, victim, b"dead-marker"),
        None,
        "the re-forked name must not serve the dead generation's manifest lineage"
    );
    assert_eq!(
        read_value(&runtime, victim, b"aux-row"),
        Some(b"a".to_vec()),
        "gen-2's real transitive inheritance survives reopen"
    );
    assert_eq!(
        read_value(&runtime, victim, b"helper-own"),
        Some(b"h".to_vec()),
        "gen-2's direct inheritance survives reopen"
    );
}

/// #3792: a copy-on-write fork defers every checkpoint while its inherited
/// layers are unmaterialized, so a clean close wrote no timeline group and the
/// source's flushed history lost its timeline at reopen: as-of reads of it were
/// refused on the source and, before the fork, on the child. Replay records the
/// flushed commits' stamps from the WAL, which the deferred checkpoint keeps.
#[cfg(feature = "localfs")]
#[test]
fn test_flushed_history_keeps_its_timeline_when_a_fork_defers_the_close_checkpoint() {
    let root = temp_dir_for_api_test("branch-flushed-history-fork-deferred");
    let backend = StorageBackend::local_fs(root);
    let child = branch_with(0x8e);
    let open = || {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always),
            &backend,
        )
    };
    {
        let mut runtime = open().expect("durable open").into_runtime();
        put_at(&mut runtime, branch(), b"timed", b"one", 10);
        put_at(&mut runtime, branch(), b"timed", b"two", 20);
        runtime
            .flush_default_branch_for_test()
            .expect("flush so the child inherits a table");
        runtime
            .branch(&branch_request(
                child,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("fork child");
        // The child's own commit after the fork: it was then labelled
        // `before_first_commit` for its pre-fork history.
        put_at(&mut runtime, child, b"timed", b"three", 30);
        runtime.close().expect("clean close");
    }
    let runtime = reopen_after_drop(open).expect("reopen").into_runtime();
    for target in [branch(), child] {
        assert_eq!(
            read_timed_at(&runtime, target, 15).expect("flushed history reads by time"),
            Some(b"one".to_vec()),
            "{target:?}"
        );
    }
    assert_eq!(
        read_timed_at(&runtime, child, 30).expect("the child's own commit reads"),
        Some(b"three".to_vec())
    );
}

/// #3795: a fork into a re-created branch id removes the dead generation's
/// manifest before the catalog names the new child. If the child's own
/// manifest publish then fails (a crash between the two publishes looks the
/// same), recovery finds no manifest and rebuilds the child from its source,
/// instead of serving the dead generation's rows. Both fork shapes: eager (the
/// source has nothing sealed) and copy-on-write (it has).
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_fork_into_a_recreated_name_never_recovers_the_dead_generation() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    for copy_on_write in [false, true] {
        let root = temp_dir_for_api_test("fork-into-recreated-name");
        let backend: &'static StorageBackend =
            crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
        let open = || {
            StorageRuntime::open_with_backend(
                StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                    .with_maintenance_scheduling_policy(
                        crate::api::StorageMaintenanceSchedulingPolicy::DeterministicInline,
                    ),
                backend,
            )
            .map(StorageOpenOutcome::into_runtime)
        };
        let flush = |runtime: &mut StorageRuntime<'static>, branch_id| {
            runtime
                .enqueue_maintenance(&MaintenanceRequest::new(
                    MaintenanceTask::Flush,
                    MaintenanceScope::Branch(branch_id),
                ))
                .expect("enqueue flush");
            runtime.drain_maintenance().expect("drain flush");
        };
        let name = branch_with(0x8E);
        {
            let mut runtime = open().expect("durable open");
            runtime.branch(&create_request(name)).expect("create");
            put_at(&mut runtime, name, b"k", b"dead", 10);
            put_at(&mut runtime, name, b"ghost", b"dead", 11);
            flush(&mut runtime, name);
            delete_leaving_the_manifest(&mut runtime, &root, name);
            put_at(&mut runtime, branch(), b"k", b"forked", 20);
            if copy_on_write {
                flush(&mut runtime, branch());
            }
            backend.inject_manifest_publish_fault(name, true);
            runtime
                .branch(&BranchRequest::new(
                    name,
                    BranchAction::ForkCurrent { source: branch() },
                    Some(BranchGeneration::new(2)),
                ))
                .expect("fork into the re-created name");
            // Dropped without a close: a crash.
        }

        let runtime = reopen_after_drop(open).expect("reopen");
        assert_eq!(
            read_value(&runtime, name, b"k"),
            Some(b"forked".to_vec()),
            "copy_on_write={copy_on_write}"
        );
        assert_eq!(
            read_value(&runtime, name, b"ghost"),
            None,
            "copy_on_write={copy_on_write}: the dead generation's row stays dead"
        );
    }
}

/// #3795: an eager fork larger than one table writes its rows as several
/// durable tables of equal size, each named by its own content. The child
/// reads every row from them at once, and again after a crash.
#[cfg(feature = "localfs")]
#[test]
fn test_an_eager_fork_of_two_full_tables_reads_every_row_after_a_crash() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    let rows_per_table = crate::branch::state::snapshot::SNAPSHOT_INSTALL_ROWS_PER_OUTPUT_TABLE;
    let root = temp_dir_for_api_test("eager-fork-two-tables");
    let backend = StorageBackend::local_fs(root);
    let open = || {
        StorageRuntime::open_with_backend(
            StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                .with_maintenance_scheduling_policy(
                    crate::api::StorageMaintenanceSchedulingPolicy::DeterministicInline,
                ),
            &backend,
        )
        .map(StorageOpenOutcome::into_runtime)
    };
    let key = |index: usize| format!("row-{index:06}").into_bytes();
    let middle = branch_with(0x8F);
    let eager = branch_with(0x90);
    let assert_rows = |runtime: &StorageRuntime<'_>, when: &str| {
        for index in [
            0,
            rows_per_table - 1,
            rows_per_table,
            2 * rows_per_table - 1,
        ] {
            assert_eq!(
                read_value(runtime, eager, &key(index)),
                Some(index.to_be_bytes().to_vec()),
                "{when}: row {index}"
            );
        }
    };
    {
        let mut runtime = open().expect("durable open");
        for start in (0..2 * rows_per_table).step_by(512) {
            let mutations = (start..start + 512)
                .map(|index| CommitMutation::Put {
                    storage_space: engine_space(),
                    key: api_key(&key(index)),
                    value: StorageValue::new(index.to_be_bytes().to_vec()),
                    ttl: None,
                })
                .collect::<Vec<_>>();
            runtime
                .commit(
                    &CommitBatch::new(branch(), mutations, CommitOptions::default())
                        .expect("batch"),
                )
                .expect("commit");
        }
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch()),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        runtime
            .branch(&branch_request(
                middle,
                BranchAction::ForkCurrent { source: branch() },
            ))
            .expect("copy-on-write fork");
        // A fork of a fork copies its rows: an eager child.
        runtime
            .branch(&branch_request(
                eager,
                BranchAction::ForkCurrent { source: middle },
            ))
            .expect("eager fork");
        assert_rows(&runtime, "after the fork");
        // Dropped without a close: a crash.
    }

    let runtime = reopen_after_drop(open).expect("reopen");
    assert_rows(&runtime, "after the crash");
}

/// #3795: an eager fork whose tables cannot be written (here, over a tiny
/// generated-artifact budget) keeps its volatile copy. The fork succeeds,
/// publishes no manifest and records no health debt (a degraded runtime stops
/// pruning), and after a crash recovery rebuilds the child from its source.
/// Direction control: the same fork under the default budget is durable and
/// publishes its manifest.
#[cfg(feature = "localfs")]
#[test]
fn test_an_eager_fork_over_the_artifact_budget_falls_back_without_degrading() {
    for over_budget in [true, false] {
        let mut parts = crate::lifecycle::StorageRuntimeBudgetParts::default();
        if over_budget {
            parts.generated_artifact_bytes = 64;
        }
        let budget = crate::lifecycle::StorageRuntimeBudget::from_parts(parts).expect("budget");
        let root = temp_dir_for_api_test("eager-fork-over-budget");
        let backend = StorageBackend::local_fs(root.clone());
        let open = || {
            StorageRuntime::open_with_backend(
                StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
                    .with_storage_budget_for_test(budget),
                &backend,
            )
            .map(StorageOpenOutcome::into_runtime)
        };
        let child = branch_with(0x91);
        {
            let mut runtime = open().expect("durable open");
            put_at(&mut runtime, branch(), b"k", b"v", 10);
            runtime
                .branch(&branch_request(
                    child,
                    BranchAction::ForkCurrent { source: branch() },
                ))
                .expect("eager fork");
            assert_eq!(
                read_value(&runtime, child, b"k"),
                Some(b"v".to_vec()),
                "over_budget={over_budget}"
            );
            let health = runtime
                .diagnostics(crate::api::DiagnosticsRequest::new(
                    crate::api::DiagnosticsScope::Global,
                ))
                .expect("diagnostics")
                .recovery()
                .health();
            assert_eq!(
                health,
                Some(crate::api::RecoveryHealthSummary::Healthy),
                "over_budget={over_budget}"
            );
            assert_eq!(
                table_manifest_path(&root, child).exists(),
                !over_budget,
                "over_budget={over_budget}: only a durable eager child publishes a manifest"
            );
            // Dropped without a close: a crash.
        }

        let runtime = reopen_after_drop(open).expect("reopen");
        assert_eq!(
            read_value(&runtime, child, b"k"),
            Some(b"v".to_vec()),
            "over_budget={over_budget}"
        );
    }
}

/// #3822: a fork child whose copy of its source's rows is not yet in durable
/// tables is rebuilt from the source at every open, so the source must not
/// prune those rows. Here the copy is the volatile fallback of an over-budget
/// eager fork, which the next open rebuilds into the child's memtable. The
/// source then overwrites the row and runs a pruning compaction, and the
/// process crashes before the child flushes. The child must still read the row
/// it forked with. Direction controls: a durable eager child, and a volatile
/// child that flushed its copy before the compaction, both leave the source
/// free to prune.
#[cfg(feature = "localfs")]
#[test]
fn test_a_source_does_not_prune_rows_a_volatile_fork_copy_needs() {
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum ForkCopy {
        Volatile,
        Durable,
        FlushedBeforeThePrune,
    }
    for copy in [
        ForkCopy::Volatile,
        ForkCopy::Durable,
        ForkCopy::FlushedBeforeThePrune,
    ] {
        let root = temp_dir_for_api_test("prune-volatile-fork-copy");
        let backend = StorageBackend::local_fs(root.clone());
        let open = |over_budget: bool| {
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
            StorageRuntime::open_with_backend(options, &backend)
                .map(StorageOpenOutcome::into_runtime)
        };
        let child = branch_with(0x92);
        {
            let runtime = open(copy != ForkCopy::Durable).expect("durable open");
            runtime
                .commit(&put_batch_for(branch(), b"k", b"forked"))
                .expect("commit");
            runtime
                .branch(&branch_request(
                    child,
                    BranchAction::ForkCurrent { source: branch() },
                ))
                .expect("eager fork");
            assert_eq!(
                table_manifest_path(&root, child).exists(),
                copy == ForkCopy::Durable,
                "{copy:?}: only a durable eager child publishes a manifest at the fork"
            );
            // Dropped without a close: a crash.
        }
        {
            let mut runtime = reopen_after_drop(|| open(false)).expect("reopen");
            let flush = |runtime: &mut StorageRuntime<'_>, branch_id| {
                runtime
                    .maintenance(&MaintenanceRequest::new(
                        MaintenanceTask::Flush,
                        MaintenanceScope::Branch(branch_id),
                    ))
                    .expect("flush");
            };
            if copy == ForkCopy::FlushedBeforeThePrune {
                flush(&mut runtime, child);
            }
            for index in 0..6_u8 {
                runtime
                    .commit(&put_batch_for(branch(), b"k", &[b'v', index]))
                    .expect("commit");
                if index % 3 == 2 {
                    flush(&mut runtime, branch());
                }
            }
            runtime
                .force_branch_compaction_for_test(branch())
                .expect("compaction");
            assert_eq!(
                runtime
                    .retained_history_floor_for_test(branch())
                    .expect("source floor")
                    .is_some(),
                copy != ForkCopy::Volatile,
                "{copy:?}: the source prunes unless a volatile copy needs its rows"
            );
            // Dropped without a close: a crash.
        }
        let runtime = reopen_after_drop(|| open(false)).expect("reopen");
        assert_eq!(
            read_value(&runtime, child, b"k"),
            Some(b"forked".to_vec()),
            "{copy:?}: the child keeps the row it forked with"
        );
    }
}

/// #3845: the fork-table objects under a branch's own level-0 directory.
#[cfg(feature = "localfs")]
fn fork_table_objects(
    root: &std::path::Path,
    branch_id: BranchId,
) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(root.join(format!("tables/{branch_id}/l0000")))
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .filter(|name| name.starts_with("fork-"))
                .collect()
        })
        .unwrap_or_default()
}

/// #3845: a fork table is named by its child's generation, so a fork into a
/// re-created branch id writes its own object instead of adopting the dead
/// generation's, which the table-object sweep may be reclaiming.
#[cfg(feature = "localfs")]
#[test]
fn test_a_refork_of_a_deleted_name_writes_its_own_fork_table() {
    let root = temp_dir_for_api_test("refork-own-fork-table");
    let backend = StorageBackend::local_fs(root.clone());
    let child = branch_with(0x75);
    let mut runtime = StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Standard)
            .with_maintenance_scheduling_policy(
                crate::api::StorageMaintenanceSchedulingPolicy::DeterministicInline,
            ),
        &backend,
    )
    .expect("durable open")
    .into_runtime();
    put_at(&mut runtime, branch(), b"unsealed", b"v", 10);
    runtime
        .branch(&branch_request(
            child,
            BranchAction::ForkCurrent { source: branch() },
        ))
        .expect("fork generation 1");
    let first = fork_table_objects(&root, child);
    assert_eq!(
        first.len(),
        1,
        "the fork wrote its unsealed rows: {first:?}"
    );
    runtime
        .branch(&branch_request(child, BranchAction::Delete))
        .expect("delete generation 1");
    runtime
        .branch(&BranchRequest::new(
            child,
            BranchAction::ForkCurrent { source: branch() },
            Some(BranchGeneration::new(2)),
        ))
        .expect("fork generation 2");
    let second = fork_table_objects(&root, child);
    assert_eq!(
        second.difference(&first).count(),
        1,
        "generation 2 wrote its own fork table: {first:?} then {second:?}"
    );
    assert_eq!(
        read_value(&runtime, child, b"unsealed"),
        Some(b"v".to_vec())
    );
}

/// #3836: a deleted generation's background manifest publish, still in flight
/// when its branch id is re-forked, must never land over the new child's
/// manifest. The off-lock persist writes by branch id, so the fork waits it
/// out: while the id's publish slot is held the fork refuses as a transient
/// state, and once the persist has landed the fork removes the dead manifest
/// and publishes its own. After the reopen the child serves only its own
/// lineage. Both API fork actions, current and at a version (each forks through
/// the lifecycle's `fork_at_retained_version`).
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_refork_waits_out_a_dead_generations_manifest_publish() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};

    for at_version in [false, true] {
        let root = temp_dir_for_api_test("refork-under-in-flight-publish");
        let backend: &'static StorageBackend =
            crate::testkit::leak_static(StorageBackend::local_fs(root));
        let mut runtime = open_deterministic(backend);
        let name = branch_with(0x76);
        let alive = put_at(&mut runtime, branch(), b"alive", b"v", 10);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch()),
            ))
            .expect("enqueue flush");
        runtime.drain_maintenance().expect("drain flush");
        runtime.branch(&create_request(name)).expect("create");
        put_at(&mut runtime, name, b"dead", b"gone", 20);

        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(
            runtime
                .flush_publish_in_flight_worker_for_branch_for_test(name, held_tx, proceed_rx)
                .expect("a durable runtime"),
        );
        held_rx
            .recv()
            .expect("generation 1's flush publish is in flight off-lock");
        runtime
            .branch(&branch_request(name, BranchAction::Delete))
            .expect("delete generation 1");
        let action = if at_version {
            BranchAction::ForkAtVersion {
                source: branch(),
                version: alive.commit_version(),
            }
        } else {
            BranchAction::ForkCurrent { source: branch() }
        };
        let refork = BranchRequest::new(name, action, Some(BranchGeneration::new(2)));
        let error = runtime
            .branch(&refork)
            .expect_err("the dead generation's publish still holds the id's slot");
        assert_eq!(
            error.code(),
            "failed_precondition.storage_api.state",
            "at_version={at_version}"
        );

        proceed_tx
            .send(crate::api::runtime::InFlightPublishEnd::Persist)
            .expect("the worker waits to persist");
        assert!(worker.join().expect("worker thread"));
        runtime
            .branch(&refork)
            .expect("the slot is free; the fork replaces the dead manifest");
        runtime.close().expect("close");

        let reopened = open_deterministic(backend);
        assert_eq!(
            read_value(&reopened, name, b"dead"),
            None,
            "at_version={at_version}: the dead generation's row stays dead"
        );
        assert_eq!(
            read_value(&reopened, name, b"alive"),
            Some(b"v".to_vec()),
            "at_version={at_version}"
        );
    }
}

/// #3837: a branch deleted and re-created as generation 2 while generation
/// 1's flush persists its table manifest off the lock. A parentless create
/// does not wait for the id's publish slot, so the record after the persist
/// finds the id live again. The generation the manifest was built for shows
/// it is generation 1's: the record removes it rather than confirming the dead
/// generation's tables as the live one's. The reopen half checks direction
/// only: recovery's #2830 fence would keep the dead row dead either way.
#[cfg(all(unix, feature = "localfs"))]
#[test]
fn test_a_branch_recreated_during_its_manifest_publish_keeps_no_dead_manifest() {
    let root = temp_dir_for_api_test("recreate-under-in-flight-publish");
    let backend: &'static StorageBackend =
        crate::testkit::leak_static(StorageBackend::local_fs(root.clone()));
    let mut runtime = open_deterministic(backend);
    let name = branch_with(0x77);
    runtime
        .branch(&create_request(name))
        .expect("create generation 1");
    put_at(&mut runtime, name, b"dead", b"gone", 10);

    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(
        runtime
            .flush_publish_in_flight_worker_for_branch_for_test(name, held_tx, proceed_rx)
            .expect("a durable runtime"),
    );
    held_rx
        .recv()
        .expect("generation 1's flush publish is in flight off-lock");
    runtime
        .branch(&branch_request(name, BranchAction::Delete))
        .expect("delete generation 1");
    runtime
        .branch(&BranchRequest::new(
            name,
            BranchAction::Create,
            Some(BranchGeneration::new(2)),
        ))
        .expect("a parentless create does not wait for the publish slot");
    put_at(&mut runtime, name, b"fresh", b"alive", 20);
    proceed_tx
        .send(crate::api::runtime::InFlightPublishEnd::Persist)
        .expect("the worker waits to persist");
    assert!(worker.join().expect("worker thread"));
    assert!(
        !table_manifest_path(&root, name).exists(),
        "generation 1's persisted manifest is removed, not kept as generation 2's"
    );
    runtime.close().expect("close");

    let reopened = open_deterministic(backend);
    assert_eq!(
        read_value(&reopened, name, b"dead"),
        None,
        "the dead generation's row stays dead"
    );
    assert_eq!(
        read_value(&reopened, name, b"fresh"),
        Some(b"alive".to_vec())
    );
}
