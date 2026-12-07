use super::*;

use std::time::Duration;

use crate::branch::read::BranchTimestampCoverage;
#[cfg(feature = "perf-trace")]
use crate::observability::perf_trace;

fn open_runtime() -> StorageRuntime<'static> {
    StorageRuntime::open_ephemeral()
        .expect("open ephemeral runtime")
        .into_runtime()
}

#[cfg(feature = "perf-trace")]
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
fn open_durable_runtime(root: std::path::PathBuf) -> StorageRuntime<'static> {
    StorageRuntime::open_local(root)
        .expect("open durable runtime")
        .into_runtime()
}

fn branch() -> BranchId {
    StorageRuntime::default_branch_id_for_test()
}

fn other_branch() -> BranchId {
    branch_id(0x44)
}

fn engine_space() -> StorageSpaceId {
    StorageSpaceId::new(vec![0x20]).expect("engine storage space")
}

fn api_key(bytes: &[u8]) -> StorageKey {
    StorageKey::new(bytes.to_vec()).expect("valid API key")
}

fn put_batch(key: &[u8], value: &[u8]) -> CommitBatch {
    put_batch_with_ttl(key, value, None)
}

fn put_batch_with_ttl(key: &[u8], value: &[u8], ttl: Option<Duration>) -> CommitBatch {
    CommitBatch::new(
        branch(),
        vec![CommitMutation::Put {
            storage_space: engine_space(),
            key: api_key(key),
            value: StorageValue::new(value.to_vec()),
            ttl,
        }],
        CommitOptions::default().require_conflict_check(false),
    )
    .expect("valid put batch")
}

fn delete_batch(key: &[u8]) -> CommitBatch {
    CommitBatch::new(
        branch(),
        vec![CommitMutation::Delete {
            storage_space: engine_space(),
            key: api_key(key),
        }],
        CommitOptions::default().require_conflict_check(false),
    )
    .expect("valid delete batch")
}

fn commit_put(
    runtime: &mut StorageRuntime<'static>,
    key: &[u8],
    value: &[u8],
    ts: u64,
) -> CommitSummary {
    runtime
        .commit_for_test(&put_batch(key, value), Timestamp::from_micros(ts))
        .expect("commit put")
}

fn commit_put_with_ttl(
    runtime: &mut StorageRuntime<'static>,
    key: &[u8],
    value: &[u8],
    ts: u64,
    ttl: Duration,
) -> CommitSummary {
    runtime
        .commit_for_test(
            &put_batch_with_ttl(key, value, Some(ttl)),
            Timestamp::from_micros(ts),
        )
        .expect("commit put with ttl")
}

fn commit_delete(runtime: &mut StorageRuntime<'static>, key: &[u8], ts: u64) -> CommitSummary {
    runtime
        .commit_for_test(&delete_batch(key), Timestamp::from_micros(ts))
        .expect("commit delete")
}

fn point_request(key: &[u8], bound: ReadBound) -> PointReadRequest {
    PointReadRequest::new(branch(), engine_space(), api_key(key), bound)
}

fn point_request_for(branch_id: BranchId, key: &[u8], bound: ReadBound) -> PointReadRequest {
    PointReadRequest::new(branch_id, engine_space(), api_key(key), bound)
}

fn read_value(row: &StorageReadRow) -> &[u8] {
    row.value().expect("put row").as_bytes()
}

#[test]
fn commit_summary_carries_the_committed_at_from_the_batch_options() {
    // #3112: a wall-clock `committed_at` supplied on the batch options must ride
    // the whole commit path — options -> stamp -> outcome -> summary — out to the
    // caller unchanged, and stay separate from the logical commit timestamp.
    let mut runtime = open_runtime();
    let committed_at = Timestamp::from_micros(1_788_000_000_000_000);
    let batch = CommitBatch::new(
        branch(),
        vec![CommitMutation::Put {
            storage_space: engine_space(),
            key: api_key(b"k"),
            value: StorageValue::new(b"v".to_vec()),
            ttl: None,
        }],
        CommitOptions::default()
            .require_conflict_check(false)
            .with_committed_at(committed_at),
    )
    .expect("valid put batch");
    let summary = runtime
        .commit_for_test(&batch, Timestamp::from_micros(10))
        .expect("commit succeeds");
    assert_eq!(summary.committed_at(), Some(committed_at));
    assert_eq!(summary.commit_timestamp(), Timestamp::from_micros(10));

    // Direction control: a batch that supplies no committed_at leaves it unset.
    let bare_summary = commit_put(&mut runtime, b"k2", b"v2", 20);
    assert_eq!(bare_summary.committed_at(), None);
}

#[test]
fn read_latest_returns_newest_visible_value() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"old", 10);
    let latest = commit_put(&mut runtime, b"alpha", b"new", 20);

    let outcome = runtime
        .read_point(&point_request(b"alpha", ReadBound::Latest))
        .expect("read latest");
    let row = outcome.row().expect("row present");
    assert_eq!(read_value(row), b"new");
    assert_eq!(row.commit_version(), latest.commit_version());
    assert_eq!(row.commit_timestamp(), latest.commit_timestamp());
    assert!(!row.is_tombstone());
    // B4: the moved exit is identical to the borrowed peek.
    let peeked = outcome.row().cloned();
    assert_eq!(outcome.into_row(), peeked);
}

#[test]
fn read_latest_returns_none_for_absent_key() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 10);

    let outcome = runtime
        .read_point(&point_request(b"missing", ReadBound::Latest))
        .expect("read absent");
    assert!(outcome.row().is_none());
}

#[test]
fn read_latest_returns_tombstone_fact_for_visible_delete() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 10);
    let deleted = commit_delete(&mut runtime, b"alpha", 20);

    let outcome = runtime
        .read_point(&point_request(b"alpha", ReadBound::Latest))
        .expect("read tombstone");
    let row = outcome.row().expect("tombstone fact");
    assert!(row.is_tombstone());
    assert!(row.value().is_none());
    assert_eq!(row.commit_version(), deleted.commit_version());
    // B4: tombstone facts also survive the moved exit unchanged.
    let peeked = outcome.row().cloned();
    assert_eq!(outcome.into_row(), peeked);
}

#[cfg(feature = "perf-trace")]
#[test]
fn read_latest_uses_borrowed_bounded_point_path() {
    let mut runtime = open_manual_runtime();
    for index in 0..64u8 {
        let key = vec![b'k', index];
        let value = vec![b'v', index];
        commit_put(&mut runtime, &key, &value, u64::from(index) + 1);
    }

    let _perf_trace = perf_trace::begin_test_capture();
    for index in 0..64u8 {
        let key = vec![b'k', index];
        let outcome = runtime
            .read_point(&point_request(&key, ReadBound::Latest))
            .expect("latest read");
        assert_eq!(
            read_value(outcome.row().expect("row present")),
            &[b'v', index]
        );
    }

    let snapshot = perf_trace::snapshot();
    assert_eq!(snapshot.read_view_captures(), 0);
    assert_eq!(snapshot.read_view_rows_cloned(), 0);
    assert_eq!(snapshot.point_rows_visited(), 64);
    assert_eq!(snapshot.point_candidates_materialized(), 64);
    assert_eq!(snapshot.table_seeks(), 64);
}

#[test]
fn read_at_version_returns_exact_retained_value() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"old", 10);
    commit_put(&mut runtime, b"alpha", b"new", 20);

    let outcome = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtVersion(first.commit_version()),
        ))
        .expect("read version");
    assert_eq!(read_value(outcome.row().expect("row present")), b"old");
}

#[test]
fn read_at_version_uses_latest_at_or_before_version() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"old", 10);
    let second = commit_put(&mut runtime, b"alpha", b"new", 20);
    commit_put(&mut runtime, b"beta", b"separate", 30);

    let outcome = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtVersion(second.commit_version()),
        ))
        .expect("read version");
    let row = outcome.row().expect("row present");
    assert_eq!(read_value(row), b"new");
    assert!(row.commit_version() > first.commit_version());
}

fn read_at_version(
    runtime: &StorageRuntime<'static>,
    version: CommitVersion,
) -> StorageApiResult<PointReadOutcome> {
    runtime.read_point(&point_request(b"alpha", ReadBound::AtVersion(version)))
}

/// #3767: with nothing pruned, a version outside the branch's commit timeline
/// names the edge it fell off, as a time does (#3588). Version zero is before
/// every commit, and one past the latest commit is already after it; both ends
/// of the history still read.
#[test]
fn test_read_at_a_version_outside_the_timeline_names_the_edge() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"v1", 10);
    let latest = commit_put(&mut runtime, b"alpha", b"v2", 30);

    for (version, expected) in [
        (CommitVersion::ZERO, CommitTimelineEdge::BeforeFirstCommit),
        (
            CommitVersion::new(latest.commit_version().as_u64() + 1),
            CommitTimelineEdge::AfterLatestCommit,
        ),
        (CommitVersion::MAX, CommitTimelineEdge::AfterLatestCommit),
    ] {
        let error = read_at_version(&runtime, version).expect_err("outside the timeline");
        assert_timeline_edge(&error, expected, version.as_u64());
    }
    for (version, expected) in [
        (first.commit_version(), b"v1"),
        (latest.commit_version(), b"v2"),
    ] {
        let read = read_at_version(&runtime, version).expect("an end of the history reads");
        assert_eq!(read_value(read.row().expect("row present")), expected);
    }
}

/// #3767 direction control: under a retained-history floor, pruning may have
/// shed the earliest commits, so a version below the floor keeps the
/// retention refusal. The after-latest edge does not depend on pruning and
/// still names itself.
#[test]
fn test_read_at_a_version_below_the_floor_keeps_the_retention_refusal() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"v1", 10);
    let latest = commit_put(&mut runtime, b"alpha", b"v2", 30);
    runtime
        .set_retained_history_floor_for_test(branch(), first.commit_version())
        .expect("set retained history floor");

    let before = read_at_version(&runtime, CommitVersion::ZERO).expect_err("below the floor");
    assert!(
        matches!(before, StorageApiError::RetainedHistoryUnavailable { .. }),
        "a floor keeps the retention refusal: {before:?}"
    );
    let after = read_at_version(
        &runtime,
        CommitVersion::new(latest.commit_version().as_u64() + 1),
    )
    .expect_err("after the timeline");
    assert_timeline_edge(&after, CommitTimelineEdge::AfterLatestCommit, 0);
}

/// #3767 direction control: a branch with no commits is not "before its first
/// commit" or "after its latest" for any version, so a version read keeps the
/// retryable retention refusal until it has commits of its own (#3765).
#[test]
fn test_read_at_a_version_on_a_branch_with_no_commits_keeps_the_retention_refusal() {
    let runtime = open_runtime();
    for version in [
        CommitVersion::ZERO,
        CommitVersion::new(1),
        CommitVersion::MAX,
    ] {
        let error = read_at_version(&runtime, version).expect_err("no history to read");
        assert!(
            matches!(error, StorageApiError::RetainedHistoryUnavailable { .. }),
            "{version:?}: {error:?}"
        );
    }
}

/// #3502 Slice A: a read `as_of` a version below the branch's retained-history
/// floor RAISES `HistoryUnavailable` rather than returning the below-floor
/// survivor — the keystone that makes MVCC version pruning safe for
/// time-travel. Versions at and above the floor still resolve exactly.
#[test]
fn read_at_version_below_retained_history_floor_is_rejected() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"v1", 10);
    let second = commit_put(&mut runtime, b"alpha", b"v2", 20);
    let third = commit_put(&mut runtime, b"alpha", b"v3", 30);

    // Control: with no floor the oldest version reads exactly (also the pre-fix
    // behavior the floor must override).
    let old = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtVersion(first.commit_version()),
        ))
        .expect("read old before floor");
    assert_eq!(read_value(old.row().expect("row present")), b"v1");

    // Publish a retained-history floor at the second version (what pruning does).
    runtime
        .set_retained_history_floor_for_test(branch(), second.commit_version())
        .expect("set retained history floor");

    // Below the floor now RAISES — the version was pruned; returning v1 is wrong.
    let error = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtVersion(first.commit_version()),
        ))
        .expect_err("below-floor version is unavailable");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);

    // At and above the floor still resolve exactly.
    let at = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtVersion(second.commit_version()),
        ))
        .expect("read at floor");
    assert_eq!(read_value(at.row().expect("row present")), b"v2");
    let above = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtVersion(third.commit_version()),
        ))
        .expect("read above floor");
    assert_eq!(read_value(above.row().expect("row present")), b"v3");
}

/// #3502 Slice A: a timestamp `as_of` that resolves to a version below the
/// retained-history floor RAISES rather than returning the pruned value; a
/// timestamp at/after the floor's version resolves exactly.
#[test]
fn read_at_timestamp_resolving_below_retained_history_floor_is_rejected() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"v1", 10);
    let second = commit_put(&mut runtime, b"alpha", b"v2", 20);
    commit_put(&mut runtime, b"alpha", b"v3", 30);

    runtime
        .set_retained_history_floor_for_test(branch(), second.commit_version())
        .expect("set retained history floor");

    let error = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtTimestamp(Timestamp::from_micros(15)),
        ))
        .expect_err("timestamp resolving below the floor is unavailable");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);

    let at = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtTimestamp(Timestamp::from_micros(25)),
        ))
        .expect("read at/after floor");
    assert_eq!(read_value(at.row().expect("row present")), b"v2");
}

/// #3588: the refusal names the edge of the timeline a point fell off, as a
/// typed edge rather than a reason string (Hard Rule 29).
fn assert_timeline_edge(error: &StorageApiError, expected: CommitTimelineEdge, what: u64) {
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("{what}: expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(*edge, expected, "{what}");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
}

fn read_at_micros(
    runtime: &StorageRuntime<'static>,
    micros: u64,
) -> StorageApiResult<PointReadOutcome> {
    runtime.read_point(&point_request(
        b"alpha",
        ReadBound::AtTimestamp(Timestamp::from_micros(micros)),
    ))
}

/// #3588: with nothing pruned, a timestamp outside the branch's commit
/// timeline names the edge it fell off. One tick on either side of the
/// history is already outside it, and both ends of the history still read.
#[test]
fn read_at_timestamp_outside_the_timeline_names_the_edge() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"v1", 10);
    commit_put(&mut runtime, b"alpha", b"v2", 30);

    for (micros, expected) in [
        (0, CommitTimelineEdge::BeforeFirstCommit),
        (9, CommitTimelineEdge::BeforeFirstCommit),
        (31, CommitTimelineEdge::AfterLatestCommit),
        (u64::MAX, CommitTimelineEdge::AfterLatestCommit),
    ] {
        let error = read_at_micros(&runtime, micros).expect_err("outside the timeline");
        assert_timeline_edge(&error, expected, micros);
    }
    for (micros, expected) in [(10, b"v1"), (30, b"v2")] {
        let read = read_at_micros(&runtime, micros).expect("an end of the history reads");
        assert_eq!(read_value(read.row().expect("row present")), expected);
    }
}

/// #3588: a branch with no commits is not "before its first commit" for a
/// future timestamp, which a later commit makes after-latest or readable, so
/// it keeps the retryable retention refusal until it has its own (#3765).
#[test]
fn read_at_timestamp_on_a_branch_with_no_commits_keeps_the_retryable_refusal() {
    let runtime = open_runtime();
    for micros in [10, u64::MAX] {
        let error = read_at_micros(&runtime, micros).expect_err("no history to read");
        assert!(
            matches!(error, StorageApiError::TimestampHistoryUnavailable { .. }),
            "{micros}: {error:?}"
        );
    }
}

/// #3588 direction control: under a retained-history floor, earlier commits
/// may have been pruned along with their stamps, so a timestamp before the
/// timeline keeps the retention refusal. The after-latest edge does not depend
/// on pruning and still names itself.
#[test]
fn read_at_timestamp_before_the_timeline_under_a_floor_keeps_the_retention_refusal() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"v1", 10);
    commit_put(&mut runtime, b"alpha", b"v2", 30);
    runtime
        .set_retained_history_floor_for_test(branch(), first.commit_version())
        .expect("set retained history floor");

    let before = read_at_micros(&runtime, 9).expect_err("before the timeline");
    assert!(
        matches!(before, StorageApiError::TimestampHistoryUnavailable { .. }),
        "a floor keeps the retention refusal: {before:?}"
    );
    let after = read_at_micros(&runtime, 31).expect_err("after the timeline");
    assert_timeline_edge(&after, CommitTimelineEdge::AfterLatestCommit, 31);
}

#[test]
fn read_at_timestamp_resolves_to_commit_version() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"old", 10);
    commit_put(&mut runtime, b"alpha", b"new", 30);

    let outcome = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtTimestamp(Timestamp::from_micros(20)),
        ))
        .expect("read timestamp");
    let row = outcome.row().expect("row present");
    assert_eq!(read_value(row), b"old");
    assert_eq!(row.commit_version(), first.commit_version());
}

/// W3.1a oracle: timestamp reads answer identically before and after the
/// retained-timeline index warms. The first probe pass runs on a cold index
/// (scan fallback, which seeds it); the second pass takes the index fast
/// path; the third pass runs after further commits extend the seeded index
/// through the apply-funnel observations. Every answer is checked against
/// the known committed history.
#[test]
fn retained_timeline_index_matches_history_before_and_after_warming() {
    let mut runtime = open_runtime();
    let stamps = [10u64, 11, 15, 40, 90, 200];
    for (index, ts) in stamps.iter().enumerate() {
        commit_put(&mut runtime, b"alpha", format!("v{index}").as_bytes(), *ts);
    }

    let expect_at = |runtime: &StorageRuntime<'static>, probe: u64, history: &[u64]| {
        let outcome = runtime
            .read_point(&point_request(
                b"alpha",
                ReadBound::AtTimestamp(Timestamp::from_micros(probe)),
            ))
            .expect("timestamp read");
        let row = outcome.row().expect("row present");
        let expected_index = history.iter().filter(|ts| **ts <= probe).count() - 1;
        assert_eq!(
            read_value(row),
            format!("v{expected_index}").as_bytes(),
            "probe {probe} must resolve to the last commit at or before it"
        );
    };
    let expect_unavailable = |runtime: &StorageRuntime<'static>, probe: u64| {
        let error = runtime
            .read_point(&point_request(
                b"alpha",
                ReadBound::AtTimestamp(Timestamp::from_micros(probe)),
            ))
            .expect_err("out-of-history probe must reject");
        assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
    };

    // Pass 1 (cold index: scan fallback seeds it) and pass 2 (index fast
    // path) must agree probe-for-probe.
    for _pass in 0..2 {
        expect_unavailable(&runtime, 9);
        for probe in [10u64, 11, 12, 15, 39, 40, 89, 90, 199, 200] {
            expect_at(&runtime, probe, &stamps);
        }
        expect_unavailable(&runtime, 201);
    }

    // Extend the history: the seeded index grows via apply-funnel
    // observations and keeps answering exactly.
    commit_put(&mut runtime, b"alpha", b"v6", 500);
    let extended = [10u64, 11, 15, 40, 90, 200, 500];
    for probe in [200u64, 250, 500] {
        expect_at(&runtime, probe, &extended);
    }
    expect_unavailable(&runtime, 501);
}

#[test]
fn read_at_timestamp_after_latest_rejects() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 10);

    let error = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtTimestamp(Timestamp::from_micros(20)),
        ))
        .expect_err("after-latest timestamp read must not clamp to current");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
}

#[test]
fn read_at_timestamp_rejects_insufficient_history() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 50);
    runtime
        .set_timestamp_coverage_for_test(
            branch(),
            BranchTimestampCoverage::complete_since(Timestamp::from_micros(40)),
        )
        .expect("set coverage");

    let error = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtTimestamp(Timestamp::from_micros(10)),
        ))
        .expect_err("timestamp before retained history");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
}

#[test]
fn read_after_close_rejects_closed_runtime() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 10);
    runtime.close().expect("close runtime");

    let error = runtime
        .read_point(&point_request(b"alpha", ReadBound::Latest))
        .expect_err("closed runtime rejected");
    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);

    let error = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"a"),
            ReadBound::Latest,
            None,
        ))
        .expect_err("closed runtime rejects latest prefix scan");
    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);

    let error = runtime
        .scan_range(&ScanReadRequest::new(
            branch(),
            engine_space(),
            ScanRange::new(Some(api_key(b"a")), Some(api_key(b"z"))).expect("valid range"),
            ReadBound::Latest,
            None,
        ))
        .expect_err("closed runtime rejects latest range scan");
    assert_eq!(error.class(), StorageApiErrorClass::FailedPrecondition);
}

#[test]
fn read_unknown_branch_rejects() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 10);

    let error = runtime
        .read_point(&point_request_for(
            other_branch(),
            b"alpha",
            ReadBound::Latest,
        ))
        .expect_err("unknown branch rejected");
    assert_eq!(error.class(), StorageApiErrorClass::NotFound);
}

#[test]
fn read_at_version_applies_ttl_at_selected_frontier() {
    let mut runtime = open_runtime();
    let first = commit_put_with_ttl(
        &mut runtime,
        b"alpha",
        b"value",
        10,
        Duration::from_micros(5),
    );
    let second = commit_put(&mut runtime, b"beta", b"other", 20);

    let before_expiry = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtVersion(first.commit_version()),
        ))
        .expect("read before expiry");
    assert_eq!(
        read_value(before_expiry.row().expect("row before expiry")),
        b"value"
    );

    let after_expiry = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtVersion(second.commit_version()),
        ))
        .expect("read after expiry");
    assert!(after_expiry.row().is_none());
}

#[test]
fn read_at_timestamp_applies_ttl_at_matched_commit_frontier() {
    let mut runtime = open_runtime();
    commit_put_with_ttl(
        &mut runtime,
        b"alpha",
        b"value",
        10,
        Duration::from_micros(12),
    );
    commit_put(&mut runtime, b"beta", b"beta", 20);
    commit_put(&mut runtime, b"gamma", b"gamma", 30);

    let outcome = runtime
        .read_point(&point_request(
            b"alpha",
            ReadBound::AtTimestamp(Timestamp::from_micros(25)),
        ))
        .expect("timestamp read between commits");
    assert_eq!(
        read_value(outcome.row().expect("ttl is evaluated at matched commit")),
        b"value"
    );
}

#[test]
fn scan_at_version_applies_ttl_at_selected_frontier() {
    let mut runtime = open_runtime();
    commit_put_with_ttl(&mut runtime, b"item-a", b"a", 10, Duration::from_micros(5));
    let second = commit_put(&mut runtime, b"item-b", b"b", 20);

    let scan = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"item-"),
            ReadBound::AtVersion(second.commit_version()),
            None,
        ))
        .expect("scan after ttl expiry");
    assert_eq!(scan.rows().len(), 1);
    assert_eq!(scan.rows()[0].key().as_bytes(), b"item-b");
}

#[test]
fn history_returns_newest_first() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"one", 10);
    commit_put(&mut runtime, b"alpha", b"two", 20);
    commit_put(&mut runtime, b"alpha", b"three", 30);

    let history = runtime
        .read_history(&HistoryReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"alpha"),
        ))
        .expect("history");
    let values: Vec<&[u8]> = history.rows().iter().map(read_value).collect();
    assert_eq!(
        values,
        vec![b"three".as_slice(), b"two".as_slice(), b"one".as_slice()]
    );
}

#[test]
fn history_limit_is_enforced() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"one", 10);
    commit_put(&mut runtime, b"alpha", b"two", 20);

    let history = runtime
        .read_history(
            &HistoryReadRequest::new(branch(), engine_space(), api_key(b"alpha"))
                .limit(ReadLimit::new(1).expect("valid limit")),
        )
        .expect("history");
    assert_eq!(history.rows().len(), 1);
    assert_eq!(read_value(&history.rows()[0]), b"two");
}

#[test]
fn history_before_version_excludes_newer_versions() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"one", 10);
    let second = commit_put(&mut runtime, b"alpha", b"two", 20);
    commit_put(&mut runtime, b"alpha", b"three", 30);

    let history = runtime
        .read_history(
            &HistoryReadRequest::new(branch(), engine_space(), api_key(b"alpha"))
                .before_version(second.commit_version()),
        )
        .expect("history");
    assert_eq!(history.rows().len(), 1);
    assert_eq!(history.rows()[0].commit_version(), first.commit_version());
}

#[test]
fn history_preserves_tombstone_entries() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"one", 10);
    let deleted = commit_delete(&mut runtime, b"alpha", 20);

    let history = runtime
        .read_history(&HistoryReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"alpha"),
        ))
        .expect("history");
    assert!(history.rows()[0].is_tombstone());
    assert_eq!(history.rows()[0].commit_version(), deleted.commit_version());
}

/// #3767 direction control: under a retained-history floor, pruning may have
/// shed the earliest commits, so a history bound below the floor keeps the
/// retention refusal, whether or not the timeline still holds the bound.
#[test]
fn history_pruned_versions_return_retention_error() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"one", 10);
    let second = commit_put(&mut runtime, b"alpha", b"two", 20);
    runtime
        .set_retained_history_floor_for_test(branch(), second.commit_version())
        .expect("set retained history floor");

    for version in [CommitVersion::ZERO, first.commit_version()] {
        let error = runtime
            .read_history(
                &HistoryReadRequest::new(branch(), engine_space(), api_key(b"alpha"))
                    .before_version(version),
            )
            .expect_err("unretained history rejected");
        assert!(
            matches!(error, StorageApiError::RetainedHistoryUnavailable { .. }),
            "{version:?}: a floor keeps the retention refusal: {error:?}"
        );
    }
}

/// #3767: with nothing pruned, a history bound before the branch's first
/// commit names that edge rather than a retention window.
#[test]
fn test_history_bounded_before_the_first_commit_names_the_edge() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"one", 10);

    let error = runtime
        .read_history(
            &HistoryReadRequest::new(branch(), engine_space(), api_key(b"alpha"))
                .before_version(CommitVersion::ZERO),
        )
        .expect_err("a bound before the first commit is refused");
    assert_timeline_edge(&error, CommitTimelineEdge::BeforeFirstCommit, 0);
}

/// #3502 Slice A: a history read bounded at exactly the retained timeline
/// minimum is in-window and must SUCCEED — the minimum version is retained, not
/// pruned. Pins the `<` in `require_version_retained` against a `<=` that would
/// spuriously reject the oldest retained version.
#[test]
fn history_before_version_at_timeline_minimum_is_in_window() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"one", 10);
    commit_put(&mut runtime, b"alpha", b"two", 20);

    runtime
        .read_history(
            &HistoryReadRequest::new(branch(), engine_space(), api_key(b"alpha"))
                .before_version(first.commit_version()),
        )
        .expect("history bounded at the timeline minimum is in-window");
}

#[test]
fn history_empty_key_returns_empty_history() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"one", 10);

    let history = runtime
        .read_history(&HistoryReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"missing"),
        ))
        .expect("history");
    assert!(history.rows().is_empty());
}

#[test]
fn prefix_scan_returns_sorted_keys() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"item-c", b"c", 10);
    commit_put(&mut runtime, b"item-a", b"a", 20);
    commit_put(&mut runtime, b"other", b"x", 30);
    commit_put(&mut runtime, b"item-b", b"b", 40);

    let scan = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"item-"),
            ReadBound::Latest,
            None,
        ))
        .expect("prefix scan");
    let keys: Vec<&[u8]> = scan.rows().iter().map(|row| row.key().as_bytes()).collect();
    assert_eq!(
        keys,
        vec![
            b"item-a".as_slice(),
            b"item-b".as_slice(),
            b"item-c".as_slice()
        ]
    );
}

#[test]
fn prefix_scan_applies_version_bound() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"item-a", b"old", 10);
    commit_put(&mut runtime, b"item-a", b"new", 20);

    let scan = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"item-"),
            ReadBound::AtVersion(first.commit_version()),
            None,
        ))
        .expect("prefix scan");
    assert_eq!(scan.rows().len(), 1);
    assert_eq!(read_value(&scan.rows()[0]), b"old");
}

#[test]
fn prefix_scan_applies_timestamp_bound() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"item-a", b"old", 10);
    commit_put(&mut runtime, b"item-a", b"new", 30);

    let scan = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"item-"),
            ReadBound::AtTimestamp(Timestamp::from_micros(20)),
            None,
        ))
        .expect("prefix scan");
    assert_eq!(read_value(&scan.rows()[0]), b"old");
}

#[test]
fn prefix_scan_limit_is_stable() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"item-b", b"b", 10);
    commit_put(&mut runtime, b"item-a", b"a", 20);
    commit_put(&mut runtime, b"item-c", b"c", 30);

    let scan = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"item-"),
            ReadBound::Latest,
            Some(ReadLimit::new(2).expect("valid limit")),
        ))
        .expect("prefix scan");
    let keys: Vec<&[u8]> = scan.rows().iter().map(|row| row.key().as_bytes()).collect();
    assert_eq!(keys, vec![b"item-a".as_slice(), b"item-b".as_slice()]);
}

#[test]
fn range_scan_respects_start_and_end() {
    let mut runtime = open_runtime();
    for name in [
        b"a".as_slice(),
        b"b".as_slice(),
        b"c".as_slice(),
        b"d".as_slice(),
    ] {
        commit_put(&mut runtime, name, name, 10 + u64::from(name[0]));
    }

    let scan = runtime
        .scan_range(&ScanReadRequest::new(
            branch(),
            engine_space(),
            ScanRange::new(Some(api_key(b"b")), Some(api_key(b"d"))).expect("valid range"),
            ReadBound::Latest,
            None,
        ))
        .expect("range scan");
    let keys: Vec<&[u8]> = scan.rows().iter().map(|row| row.key().as_bytes()).collect();
    assert_eq!(keys, vec![b"b".as_slice(), b"c".as_slice()]);
}

#[test]
fn range_scan_empty_range_returns_empty() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"a", b"a", 10);

    let scan = runtime
        .scan_range(&ScanReadRequest::new(
            branch(),
            engine_space(),
            ScanRange::new(Some(api_key(b"x")), Some(api_key(b"z"))).expect("valid range"),
            ReadBound::Latest,
            None,
        ))
        .expect("range scan");
    assert!(scan.rows().is_empty());
}

#[test]
fn range_scan_tombstone_visibility_matches_point_read() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"b", b"value", 10);
    commit_delete(&mut runtime, b"b", 20);

    let point = runtime
        .read_point(&point_request(b"b", ReadBound::Latest))
        .expect("point read");
    let scan = runtime
        .scan_range(&ScanReadRequest::new(
            branch(),
            engine_space(),
            ScanRange::new(Some(api_key(b"a")), Some(api_key(b"c"))).expect("valid range"),
            ReadBound::Latest,
            None,
        ))
        .expect("range scan");
    assert!(point.row().expect("point tombstone").is_tombstone());
    assert!(scan.rows()[0].is_tombstone());
}

#[test]
fn scan_inherited_rows_match_point_reads() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"item-a", b"a", 10);
    commit_put(&mut runtime, b"item-b", b"b", 20);
    runtime
        .flush_default_branch_for_test()
        .expect("flush parent branch");
    let child = other_branch();
    runtime
        .fork_default_branch_for_test(child)
        .expect("fork branch");

    let point = runtime
        .read_point(&point_request_for(child, b"item-a", ReadBound::Latest))
        .expect("point read");
    let scan = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            child,
            engine_space(),
            api_key(b"item-"),
            ReadBound::Latest,
            None,
        ))
        .expect("prefix scan");
    assert_eq!(read_value(point.row().expect("inherited point")), b"a");
    assert_eq!(scan.rows().len(), 2);
    assert_eq!(read_value(&scan.rows()[0]), b"a");
}

#[test]
fn timestamp_lookup_returns_newest_commit_at_or_before_timestamp() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"a", b"a", 10);
    commit_put(&mut runtime, b"b", b"b", 30);

    let lookup = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(20),
        ))
        .expect("timeline lookup");
    assert_eq!(lookup.matched_version(), first.commit_version());
    assert_eq!(lookup.matched_timestamp(), first.commit_timestamp());
}

#[test]
fn timestamp_lookup_equal_timestamps_uses_greatest_version() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"a", b"a", 10);
    let second = commit_put(&mut runtime, b"b", b"b", 10);

    let lookup = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(10),
        ))
        .expect("timeline lookup");
    assert_eq!(lookup.matched_version(), second.commit_version());
}

/// #3588: the lookup API refuses a timestamp before the first commit the way a
/// timestamp read does, and a branch with no commits keeps the retryable
/// retention refusal (#3765).
#[test]
fn timestamp_lookup_before_the_first_commit_names_the_edge() {
    let mut runtime = open_runtime();
    let lookup_at = |runtime: &StorageRuntime<'static>, micros| {
        runtime.lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(micros),
        ))
    };

    let empty = lookup_at(&runtime, 10).expect_err("a branch with no commits");
    assert!(
        matches!(empty, StorageApiError::TimestampHistoryUnavailable { .. }),
        "an empty timeline keeps the retention refusal: {empty:?}"
    );

    commit_put(&mut runtime, b"a", b"a", 50);
    let error = lookup_at(&runtime, 10).expect_err("timestamp before the first commit");
    assert_timeline_edge(&error, CommitTimelineEdge::BeforeFirstCommit, 10);
}

#[test]
fn timestamp_lookup_after_latest_returns_matched_with_miss_flag() {
    let mut runtime = open_runtime();
    let latest = commit_put(&mut runtime, b"a", b"a", 50);

    let lookup = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(60),
        ))
        .expect("after-latest timeline lookup");
    assert_eq!(lookup.matched_version(), latest.commit_version());
    assert_eq!(lookup.matched_timestamp(), latest.commit_timestamp());
    assert_eq!(
        lookup.miss(),
        Some(TimestampLookupMiss::AfterLatestRetained)
    );
}

#[test]
fn timeline_lookups_track_commits_without_timeline_rows() {
    let mut runtime = open_runtime();
    let commit = commit_put(&mut runtime, b"atomic-timeline", b"value", 70);

    let point = runtime
        .read_point(&point_request(b"atomic-timeline", ReadBound::Latest))
        .expect("point read after commit");
    let lookup = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            commit.commit_timestamp(),
        ))
        .expect("timeline lookup after commit");
    let reverse = runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(branch(), commit.commit_version()))
        .expect("version lookup after commit");

    assert_eq!(commit.put_count(), 1);
    assert_eq!(commit.delete_count(), 0);
    assert_eq!(commit.timeline_row_count(), 0);
    assert_eq!(
        point.row().expect("user row").commit_version(),
        commit.commit_version()
    );
    assert_eq!(lookup.matched_version(), commit.commit_version());
    assert_eq!(lookup.matched_timestamp(), commit.commit_timestamp());
    assert_eq!(reverse.timestamp(), commit.commit_timestamp());
}

#[test]
fn version_lookup_returns_commit_timestamp() {
    let mut runtime = open_runtime();
    let commit = commit_put(&mut runtime, b"a", b"a", 50);

    let lookup = runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(branch(), commit.commit_version()))
        .expect("version lookup");
    assert_eq!(lookup.timestamp(), commit.commit_timestamp());
}

#[test]
fn version_lookup_unretained_version_rejects() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"a", b"a", 50);

    let error = runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(branch(), CommitVersion::ZERO))
        .expect_err("version outside retained timeline");
    assert_eq!(error.class(), StorageApiErrorClass::HistoryUnavailable);
}

#[test]
fn timeline_bounds_report_retained_range() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"a", b"a", 10);
    let second = commit_put(&mut runtime, b"b", b"b", 30);

    let bounds = runtime
        .timeline_bounds(TimelineBoundsRequest::new(branch()))
        .expect("timeline bounds");
    assert_eq!(bounds.min_timestamp(), Some(first.commit_timestamp()));
    assert_eq!(bounds.max_timestamp(), Some(second.commit_timestamp()));
    assert_eq!(bounds.min_version(), Some(first.commit_version()));
    assert_eq!(bounds.max_version(), Some(second.commit_version()));
}

#[test]
fn timeline_lookup_survives_flush_and_compaction() {
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"compact-a", b"a", 10);
    let second = commit_put(&mut runtime, b"compact-b", b"b", 30);
    let before_lookup = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(20),
        ))
        .expect("timeline lookup before compaction");
    runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("flush timeline rows");
    let flushed = runtime
        .branch_source_layout_for_test(branch())
        .expect("flushed source layout");
    let compacted_outcome = runtime
        .maintenance(&MaintenanceRequest::new(
            MaintenanceTask::Compact,
            MaintenanceScope::Branch(branch()),
        ))
        .expect("compact timeline rows");
    let compacted = runtime
        .branch_source_layout_for_test(branch())
        .expect("compacted source layout");

    let after_lookup = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(20),
        ))
        .expect("timeline lookup after compaction");
    let after_reverse = runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(branch(), second.commit_version()))
        .expect("version lookup after compaction");

    assert_eq!(before_lookup.matched_version(), first.commit_version());
    assert_eq!(flushed.owned_l0_tables(), 1);
    assert_eq!(
        compacted_outcome.status(),
        MaintenanceSummaryStatus::Completed
    );
    assert_eq!(compacted.owned_l0_tables(), 0);
    assert_eq!(compacted.owned_total_tables(), 1);
    assert_eq!(after_lookup, before_lookup);
    assert_eq!(after_reverse.timestamp(), second.commit_timestamp());
}

/// Commits `key`/`value` at logical timestamp `ts` with an explicit wall-clock
/// instant attached (#3112 S2b).
fn commit_put_with_committed_at(
    runtime: &mut StorageRuntime<'static>,
    key: &[u8],
    value: &[u8],
    ts: u64,
    committed_at: Timestamp,
) -> CommitSummary {
    let batch = CommitBatch::new(
        branch(),
        vec![CommitMutation::Put {
            storage_space: engine_space(),
            key: api_key(key),
            value: StorageValue::new(value.to_vec()),
            ttl: None,
        }],
        CommitOptions::default()
            .require_conflict_check(false)
            .with_committed_at(committed_at),
    )
    .expect("valid put batch");
    runtime
        .commit_for_test(&batch, Timestamp::from_micros(ts))
        .expect("commit put with committed_at")
}

/// #3112 S2b: the wall-clock instant reaches the retained-timeline index on a
/// LIVE commit. The apply funnel is row-driven and rows never carry the
/// instant, so this proves the commit runtime's post-apply upgrade actually
/// runs — without it the entry would exist with the instant silently unknown.
#[test]
fn committed_at_reaches_the_timeline_index_on_a_live_commit() {
    let mut runtime = open_runtime();
    let committed_at = Timestamp::from_micros(1_788_000_000_000_000);
    let summary = commit_put_with_committed_at(&mut runtime, b"k", b"v", 10, committed_at);

    assert_eq!(summary.committed_at(), Some(committed_at));
    assert_eq!(
        runtime
            .retained_committed_at_for_test(branch(), summary.commit_version())
            .expect("inspect index"),
        Some(committed_at),
    );

    // Direction control: a commit that supplies no instant leaves the entry
    // unknown rather than inventing one.
    let bare = commit_put(&mut runtime, b"k2", b"v2", 20);
    assert_eq!(
        runtime
            .retained_committed_at_for_test(branch(), bare.commit_version())
            .expect("inspect index"),
        None,
    );
}

/// #3112 S2b: the instant survives a durable reopen that replays the WAL tail.
/// S2a made it durable in the record; replay must restore it onto the rebuilt
/// timeline entry instead of silently downgrading every recovered commit to
/// unknown. No checkpoint here on purpose — this is the replay path.
#[cfg(feature = "localfs")]
#[test]
fn committed_at_survives_a_durable_reopen_through_wal_replay() {
    let root = temp_dir_for_api_test("read-committed-at-wal-replay");
    let committed_at = Timestamp::from_micros(1_788_000_000_000_000);
    let version = {
        let mut runtime = open_durable_runtime(root.clone());
        let summary = commit_put_with_committed_at(&mut runtime, b"k", b"v", 10, committed_at);
        assert_eq!(summary.committed_at(), Some(committed_at));
        runtime.close().expect("close durable runtime");
        summary.commit_version()
    };

    let runtime = open_durable_runtime(root);
    assert_eq!(
        runtime
            .retained_committed_at_for_test(branch(), version)
            .expect("inspect post-reopen"),
        Some(committed_at),
        "WAL replay must restore the recorded wall-clock instant"
    );
}

/// #3112 S2c: the instant survives a reopen whose index is restored from the
/// CHECKPOINT section. S2b covered the WAL-replay path; this pins the other
/// restore path — the checkpoint's timeline section now persists `committed_at`
/// (section kind 3), so a commit already folded into a checkpoint keeps its
/// real date instead of coming back undated.
#[cfg(feature = "localfs")]
#[test]
fn committed_at_survives_a_durable_reopen_through_the_checkpoint_section() {
    let root = temp_dir_for_api_test("read-committed-at-checkpoint");
    let committed_at = Timestamp::from_micros(1_788_000_000_000_000);
    let version = {
        let mut runtime = open_durable_runtime(root.clone());
        let summary = commit_put_with_committed_at(&mut runtime, b"k", b"v", 10, committed_at);
        // Seed by scan first: a fresh durable branch starts unproven, and only a
        // COMPLETE index is persisted into the checkpoint section.
        runtime
            .read_point(&point_request(
                b"k",
                ReadBound::AtTimestamp(Timestamp::from_micros(10)),
            ))
            .expect("pre-close timestamp read");
        assert!(runtime
            .retained_timeline_complete_for_test(branch())
            .expect("complete pre-close"));
        let checkpoint = MaintenanceRequest::new(
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Branch(branch()),
        );
        runtime.maintenance(&checkpoint).expect("checkpoint");
        runtime.close().expect("close durable runtime");
        summary.commit_version()
    };

    let runtime = open_durable_runtime(root);
    // Complete before any read means the index came from the checkpoint
    // section, not from a seeding scan.
    assert!(runtime
        .retained_timeline_complete_for_test(branch())
        .expect("complete post-reopen"));
    assert_eq!(
        runtime
            .retained_committed_at_for_test(branch(), version)
            .expect("inspect post-reopen"),
        Some(committed_at),
        "the checkpoint section must restore the wall-clock instant"
    );
}

/// #3112 S4: the batch instant lookup through the real API.
///
/// History joins these onto rows by commit version, so order fidelity is the
/// contract — and an unknown instant must come back as `None` rather than as
/// an error. That is the deliberate contrast with a wall-clock `as_of`, which
/// refuses when it cannot vouch for dates: "when did this happen" answering
/// "unknown" is useful, but "what did it look like then" answering with the
/// wrong commit is not.
#[cfg(feature = "localfs")]
#[test]
fn commit_instants_answers_in_order_and_reports_unknown_without_failing() {
    let root = temp_dir_for_api_test("read-commit-instants");
    let mut runtime = open_durable_runtime(root);
    let first_instant = Timestamp::from_micros(1_788_000_000_000_000);
    let second_instant = Timestamp::from_micros(1_788_000_000_000_500);

    // An undated commit first (the pre-epic shape), then two dated ones.
    let undated = commit_put(&mut runtime, b"k", b"v0", 10);
    let first = commit_put_with_committed_at(&mut runtime, b"k", b"v1", 20, first_instant);
    let second = commit_put_with_committed_at(&mut runtime, b"k", b"v2", 30, second_instant);

    // Prove coverage, so `None` below means "undated", not "unproven".
    runtime
        .read_point(&point_request(
            b"k",
            ReadBound::AtTimestamp(Timestamp::from_micros(20)),
        ))
        .expect("seeding read");
    assert!(runtime
        .retained_timeline_complete_for_test(branch())
        .expect("index is complete"));

    // Newest-first, the order a history view asks in.
    let asked = vec![
        second.commit_version(),
        first.commit_version(),
        undated.commit_version(),
    ];
    assert_eq!(
        runtime
            .commit_instants(&CommitInstantsRequest::new(branch(), asked))
            .expect("instants resolve"),
        vec![Some(second_instant), Some(first_instant), None],
        "answers follow the order asked, and the undated commit reports unknown"
    );

    // An empty request is an empty answer, not a round trip.
    assert!(runtime
        .commit_instants(&CommitInstantsRequest::new(branch(), Vec::new()))
        .expect("empty request succeeds")
        .is_empty());

    // An unproven index yields all-unknown rather than an error: history is
    // still exact, only its dates are unavailable.
    runtime
        .mark_retained_timeline_incomplete_for_test(branch())
        .expect("mark unproven");
    assert_eq!(
        runtime
            .commit_instants(&CommitInstantsRequest::new(
                branch(),
                vec![first.commit_version(), second.commit_version()]
            ))
            .expect("an unproven index still answers"),
        vec![None, None],
        "unknown dates are a usable answer; a refusal here would be wrong"
    );
}

/// #3112 S3a: the shape every database created before this epic has — an
/// undated prefix followed by dated commits. Resolution must work over the
/// dated part while refusing, DISTINGUISHABLY, for a target that falls before
/// it. Reporting "before retained history" there would be a lie: that history
/// is retained and readable, only its wall-clock position is unknown.
#[cfg(feature = "localfs")]
#[test]
fn wall_clock_resolution_rides_over_an_undated_prefix() {
    let root = temp_dir_for_api_test("read-wall-clock-undated-prefix");
    let mut runtime = open_durable_runtime(root);
    let dated_instant = Timestamp::from_micros(1_788_000_000_000_000);

    // Two commits with no instant (the pre-epic shape), then a dated one.
    commit_put(&mut runtime, b"k", b"v1", 10);
    commit_put(&mut runtime, b"k", b"v2", 20);
    let dated = commit_put_with_committed_at(&mut runtime, b"k", b"v3", 30, dated_instant);

    // Prove the index is complete, so a refusal below is about DATING rather
    // than about unproven coverage.
    runtime
        .read_point(&point_request(
            b"k",
            ReadBound::AtTimestamp(Timestamp::from_micros(10)),
        ))
        .expect("seeding read");
    assert!(runtime
        .retained_timeline_complete_for_test(branch())
        .expect("index is complete"));

    let resolved = runtime
        .resolve_wall_clock(WallClockLookupRequest::new(branch(), dated_instant))
        .expect("the dated commit resolves");
    assert_eq!(resolved.version(), dated.commit_version());
    assert_eq!(
        resolved.timestamp(),
        Timestamp::from_micros(30),
        "resolution yields the LOGICAL timestamp the read then runs at"
    );
    assert_eq!(resolved.committed_at(), dated_instant);

    let error = runtime
        .resolve_wall_clock(WallClockLookupRequest::new(
            branch(),
            Timestamp::from_micros(dated_instant.as_micros() - 1),
        ))
        .expect_err("a target before the dated range must refuse");
    // The refusal names the undated prefix rather than claiming history is
    // missing (#3588: a typed edge, not reason text).
    assert_timeline_edge(
        &error,
        CommitTimelineEdge::UndatedHistory,
        dated_instant.as_micros() - 1,
    );

    // The undated commits are still perfectly readable by logical as_of — the
    // point of the distinct reason is that only their DATE is unknown.
    assert!(runtime
        .read_point(&point_request(
            b"k",
            ReadBound::AtTimestamp(Timestamp::from_micros(10)),
        ))
        .expect("undated history is still readable")
        .row()
        .is_some());
}

/// Proves the retained-timeline index complete with a timeline lookup, so a
/// wall-clock refusal after it is about the history rather than about coverage.
/// The lookup's own answer is ignored: on a branch with no commits it refuses,
/// and the seed it performs on the way is the point.
#[cfg(feature = "localfs")]
fn prove_timeline_coverage(runtime: &StorageRuntime<'static>) {
    let _ = runtime.read_point(&point_request(
        b"k",
        ReadBound::AtTimestamp(Timestamp::from_micros(10)),
    ));
    assert!(runtime
        .retained_timeline_complete_for_test(branch())
        .expect("index is complete"));
}

#[cfg(feature = "localfs")]
fn wall_clock_at(
    runtime: &StorageRuntime<'static>,
    micros: u64,
) -> StorageApiResult<WallClockLookupOutcome> {
    runtime.resolve_wall_clock(WallClockLookupRequest::new(
        branch(),
        Timestamp::from_micros(micros),
    ))
}

/// #3588: with nothing pruned, a wall-clock instant outside a dated history
/// names the edge it fell off, one microsecond either side of it; both commit
/// instants still resolve. Under a retained-history floor the before edge
/// keeps the retention refusal, because pruned commits take their instants
/// with them.
#[cfg(feature = "localfs")]
#[test]
fn wall_clock_outside_the_dated_history_names_the_edge() {
    let root = temp_dir_for_api_test("read-wall-clock-edges");
    let mut runtime = open_durable_runtime(root);
    let first_instant = 1_788_000_000_000_000;
    let latest_instant = 1_788_000_000_000_500;
    let first = commit_put_with_committed_at(
        &mut runtime,
        b"k",
        b"v1",
        10,
        Timestamp::from_micros(first_instant),
    );
    commit_put_with_committed_at(
        &mut runtime,
        b"k",
        b"v2",
        20,
        Timestamp::from_micros(latest_instant),
    );
    prove_timeline_coverage(&runtime);

    for (micros, expected) in [
        (first_instant - 1, CommitTimelineEdge::BeforeFirstCommit),
        (latest_instant + 1, CommitTimelineEdge::AfterLatestCommit),
    ] {
        let error = wall_clock_at(&runtime, micros).expect_err("outside the dated history");
        assert_timeline_edge(&error, expected, micros);
    }
    for micros in [first_instant, latest_instant] {
        assert_eq!(
            wall_clock_at(&runtime, micros)
                .expect("a commit instant resolves")
                .committed_at(),
            Timestamp::from_micros(micros)
        );
    }

    runtime
        .set_retained_history_floor_for_test(branch(), first.commit_version())
        .expect("set retained history floor");
    let before = wall_clock_at(&runtime, first_instant - 1).expect_err("before the history");
    assert!(
        matches!(before, StorageApiError::TimestampHistoryUnavailable { .. }),
        "a floor keeps the retention refusal: {before:?}"
    );
    let after = wall_clock_at(&runtime, latest_instant + 1).expect_err("after the history");
    assert_timeline_edge(
        &after,
        CommitTimelineEdge::AfterLatestCommit,
        latest_instant + 1,
    );
}

/// #3588: commits that carry no instant are history whose wall-clock position
/// is unknown, not missing history. A branch with no commits at all has nothing
/// undated, and keeps the retryable retention refusal until it has its own
/// (#3765).
#[cfg(feature = "localfs")]
#[test]
fn wall_clock_over_undated_or_absent_history_names_which() {
    let instant = 1_788_000_000_000_000;

    let root = temp_dir_for_api_test("read-wall-clock-empty");
    let runtime = open_durable_runtime(root);
    prove_timeline_coverage(&runtime);
    let error = wall_clock_at(&runtime, instant).expect_err("a branch with no commits");
    assert!(
        matches!(error, StorageApiError::TimestampHistoryUnavailable { .. }),
        "an empty branch keeps the retention refusal: {error:?}"
    );

    let root = temp_dir_for_api_test("read-wall-clock-all-undated");
    let mut runtime = open_durable_runtime(root);
    commit_put(&mut runtime, b"k", b"v1", 10);
    commit_put(&mut runtime, b"k", b"v2", 20);
    prove_timeline_coverage(&runtime);
    let error = wall_clock_at(&runtime, instant).expect_err("no commit carries an instant");
    assert_timeline_edge(&error, CommitTimelineEdge::UndatedHistory, instant);
}

/// #3112 S3a / F1: wall-clock history has NO scan fallback, because
/// `committed_at` is commit-scoped and never written to timeline rows
/// (storage-format spec §10 req 13). A scan cannot supply it even where the
/// scan itself succeeds — on legacy pre-elision rows or a testkit view — so an
/// index that cannot prove coverage makes the question unanswerable rather than
/// merely slow.
///
/// The failure mode pinned here is the dangerous one: silently answering with
/// logical semantics, or with a boundary the index cannot actually vouch for.
#[cfg(feature = "localfs")]
#[test]
fn wall_clock_resolution_refuses_while_the_index_is_unproven() {
    let root = temp_dir_for_api_test("read-wall-clock-unproven");
    let mut runtime = open_durable_runtime(root);
    let instant = Timestamp::from_micros(1_788_000_000_000_000);
    let committed = commit_put_with_committed_at(&mut runtime, b"k", b"v", 10, instant);
    let logical = committed.commit_timestamp();

    // Drop to unproven coverage: the state a fork restored from the catalog
    // manifest and a corruption-guard poison both leave behind.
    runtime
        .mark_retained_timeline_incomplete_for_test(branch())
        .expect("mark unproven");
    assert!(!runtime
        .retained_timeline_complete_for_test(branch())
        .expect("index is unproven"));

    let error = runtime
        .resolve_wall_clock(WallClockLookupRequest::new(branch(), instant))
        .expect_err("an unproven index cannot answer a wall-clock question");
    let StorageApiError::TimestampHistoryUnavailable { reason, .. } = error else {
        panic!("unexpected error: {error:?}");
    };
    assert!(
        reason.contains("unavailable"),
        "unproven coverage must report unavailability: {reason}"
    );

    // A timeline lookup re-seeds the index from a scan on its way through, so
    // coverage becomes provable again and the same question now answers. The
    // refusal above is a statement about coverage, not a permanent verdict.
    //
    // The read's own outcome is deliberately ignored: what it returns depends
    // on whether this database still has timeline rows to scan (W3.1c retired
    // them), while the re-seed it performs on the way happens either way — and
    // the re-seed is the whole point here.
    let _ = runtime.read_point(&point_request(b"k", ReadBound::AtTimestamp(logical)));
    assert!(runtime
        .retained_timeline_complete_for_test(branch())
        .expect("the lookup re-seeded coverage"));
    assert_eq!(
        runtime
            .resolve_wall_clock(WallClockLookupRequest::new(branch(), instant))
            .expect("resolves once coverage is proven")
            .committed_at(),
        instant,
        "and the instant survived the re-seed rather than degrading to unknown"
    );
}

/// W3.1b oracle: a durable reopen restores the retained-timeline index
/// COMPLETE from the checkpoint section, before any read runs a seeding
/// scan — and the restored index answers exactly. The pre-close `as_of`
/// seeds the fresh database's index (the durable-open initial branch is
/// deliberately not complete-from-birth), so the close-time checkpoint
/// persists it.
#[cfg(feature = "localfs")]
#[test]
fn retained_timeline_restores_complete_across_durable_reopen() {
    let root = temp_dir_for_api_test("read-timeline-restore-complete");
    {
        let mut runtime = open_durable_runtime(root.clone());
        commit_put(&mut runtime, b"warm-a", b"old", 10);
        commit_put(&mut runtime, b"warm-a", b"new", 30);
        // Seed by scan (fresh durable DBs start unproven), so the close-time
        // checkpoint persists the index.
        let outcome = runtime
            .read_point(&point_request(
                b"warm-a",
                ReadBound::AtTimestamp(Timestamp::from_micros(20)),
            ))
            .expect("pre-close timestamp read");
        assert_eq!(read_value(outcome.row().expect("row")), b"old");
        assert!(runtime
            .retained_timeline_complete_for_test(branch())
            .expect("inspect pre-close"));
        // Explicit checkpoint: the close ladder's own checkpoint is
        // policy-gated for tiny WAL tails, and the persistence path under
        // test is checkpoint-time section writing.
        let checkpoint = MaintenanceRequest::new(
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Branch(branch()),
        );
        runtime.maintenance(&checkpoint).expect("checkpoint");
        runtime.close().expect("close durable runtime");
    }

    let runtime = open_durable_runtime(root);
    // Complete BEFORE any read: restored from the checkpoint section, not
    // seeded by a scan.
    assert!(runtime
        .retained_timeline_complete_for_test(branch())
        .expect("inspect post-reopen"));
    let outcome = runtime
        .read_point(&point_request(
            b"warm-a",
            ReadBound::AtTimestamp(Timestamp::from_micros(20)),
        ))
        .expect("post-reopen timestamp read");
    assert_eq!(read_value(outcome.row().expect("row")), b"old");
    let outcome = runtime
        .read_point(&point_request(
            b"warm-a",
            ReadBound::AtTimestamp(Timestamp::from_micros(30)),
        ))
        .expect("post-reopen latest read");
    assert_eq!(read_value(outcome.row().expect("row")), b"new");
}

#[cfg(feature = "localfs")]
#[test]
fn timeline_lookup_survives_durable_recovery() {
    let root = temp_dir_for_api_test("read-timeline-durable-recovery");
    let first;
    let second;
    {
        let mut runtime = open_durable_runtime(root.clone());
        first = commit_put(&mut runtime, b"recover-a", b"a", 10);
        second = commit_put(&mut runtime, b"recover-b", b"b", 30);
        runtime.close().expect("close durable runtime");
    }

    let runtime = open_durable_runtime(root);
    let timestamp_lookup = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(20),
        ))
        .expect("timeline lookup after durable recovery");
    let version_lookup = runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(branch(), second.commit_version()))
        .expect("version lookup after durable recovery");

    assert_eq!(timestamp_lookup.matched_version(), first.commit_version());
    assert_eq!(
        timestamp_lookup.matched_timestamp(),
        first.commit_timestamp()
    );
    assert_eq!(version_lookup.timestamp(), second.commit_timestamp());
}

#[cfg(feature = "perf-trace")]
#[test]
fn timeline_lookup_over_many_user_rows_scans_no_user_rows() {
    let _capture = perf_trace::begin_test_capture();
    let mut runtime = open_manual_runtime();
    let retained_commits = 32usize;
    for index in 0..retained_commits {
        let key = format!("user-row-{index:03}");
        commit_put(
            &mut runtime,
            key.as_bytes(),
            b"value",
            u64::try_from((index + 1) * 10).expect("timestamp fits u64"),
        );
    }

    let lookup = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(175),
        ))
        .expect("timeline lookup");

    let perf = perf_trace::snapshot();
    assert_eq!(lookup.matched_version(), CommitVersion::new(17));
    // W3.1a-c: the lookup is served entirely by the retained in-memory index
    // — no stored rows are scanned, no view is materialized, no reconcile
    // runs. These counters pinned the pre-index scan-and-reconcile path; the
    // test's thesis ("scans no user rows") is now strictly stronger: it
    // scans no stored rows at all.
    assert_eq!(perf.commit_timeline_view_rows_scanned(), 0);
    assert_eq!(perf.commit_timeline_timestamp_facts(), 0);
    assert_eq!(perf.commit_timeline_version_facts(), 0);
    assert_eq!(perf.commit_timeline_reconcile_entry_checks(), 0);
    // The index's own bisect still probes entries: ~log2(32)+1.
    assert_eq!(perf.commit_timeline_lookup_entries_scanned(), 6);
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn generated_read_contract_matches_model_for_mutations_and_reads() {
    use std::collections::BTreeMap;

    use proptest::collection::vec;
    use proptest::prelude::any;
    use proptest::test_runner::{Config, TestCaseError, TestRunner};

    let mut runner = TestRunner::new(Config {
        cases: 48,
        ..Config::default()
    });
    runner
        .run(&vec(any::<u8>(), 1..=96), |script| {
            let runtime = open_runtime();
            let mut model = BTreeMap::<Vec<u8>, Vec<ModelRow>>::new();

            for (index, chunk) in script.chunks(4).take(24).enumerate() {
                let key = vec![b'k', b'0' + chunk.get(1).copied().unwrap_or(0) % 4];
                let timestamp = Timestamp::from_micros(10 + u64::try_from(index).unwrap() * 10);
                let value =
                    (chunk[0] % 4 != 0).then(|| vec![b'v', chunk.get(2).copied().unwrap_or(0)]);
                let summary = if let Some(value) = &value {
                    runtime
                        .commit_for_test(&put_batch(&key, value), timestamp)
                        .map_err(|error| TestCaseError::fail(error.to_string()))?
                } else {
                    runtime
                        .commit_for_test(&delete_batch(&key), timestamp)
                        .map_err(|error| TestCaseError::fail(error.to_string()))?
                };
                model.entry(key.clone()).or_default().push(ModelRow {
                    key: key.clone(),
                    value,
                    commit_version: summary.commit_version(),
                    commit_timestamp: summary.commit_timestamp(),
                });

                assert_point_matches_model(&runtime, &model, &key, ReadBound::Latest)?;
                assert_point_matches_model(
                    &runtime,
                    &model,
                    &key,
                    ReadBound::AtVersion(summary.commit_version()),
                )?;
                assert_point_matches_model(
                    &runtime,
                    &model,
                    &key,
                    ReadBound::AtTimestamp(summary.commit_timestamp()),
                )?;
                assert_history_matches_model(&runtime, &model, &key)?;
                assert_prefix_scan_matches_model(&runtime, &model, ReadBound::Latest)?;
                assert_prefix_scan_matches_model(
                    &runtime,
                    &model,
                    ReadBound::AtVersion(summary.commit_version()),
                )?;
            }
            Ok(())
        })
        .expect("generated API read model");
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone, Debug, Eq, PartialEq)]
struct ModelRow {
    key: Vec<u8>,
    value: Option<Vec<u8>>,
    commit_version: CommitVersion,
    commit_timestamp: Timestamp,
}

#[cfg(not(target_arch = "wasm32"))]
fn assert_point_matches_model(
    runtime: &StorageRuntime<'static>,
    model: &std::collections::BTreeMap<Vec<u8>, Vec<ModelRow>>,
    key: &[u8],
    bound: ReadBound,
) -> Result<(), proptest::test_runner::TestCaseError> {
    let outcome = runtime
        .read_point(&point_request(key, bound))
        .map_err(|error| proptest::test_runner::TestCaseError::fail(error.to_string()))?;
    let expected = model_visible_row(model.get(key), bound);
    assert_api_row_matches_model(outcome.row(), expected)
}

#[cfg(not(target_arch = "wasm32"))]
fn assert_history_matches_model(
    runtime: &StorageRuntime<'static>,
    model: &std::collections::BTreeMap<Vec<u8>, Vec<ModelRow>>,
    key: &[u8],
) -> Result<(), proptest::test_runner::TestCaseError> {
    let limit = ReadLimit::new(3)
        .map_err(|error| proptest::test_runner::TestCaseError::fail(error.to_string()))?;
    let outcome = runtime
        .read_history(&HistoryReadRequest::new(branch(), engine_space(), api_key(key)).limit(limit))
        .map_err(|error| proptest::test_runner::TestCaseError::fail(error.to_string()))?;
    let expected = model
        .get(key)
        .into_iter()
        .flat_map(|rows| rows.iter().rev().take(limit.get()));
    for (actual, expected) in outcome.rows().iter().zip(expected.clone()) {
        assert_storage_row_matches_model(actual, expected)?;
    }
    if outcome.rows().len() != expected.count() {
        return Err(proptest::test_runner::TestCaseError::fail(
            "history row count disagrees with model",
        ));
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
fn assert_prefix_scan_matches_model(
    runtime: &StorageRuntime<'static>,
    model: &std::collections::BTreeMap<Vec<u8>, Vec<ModelRow>>,
    bound: ReadBound,
) -> Result<(), proptest::test_runner::TestCaseError> {
    let outcome = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"k"),
            bound,
            None,
        ))
        .map_err(|error| proptest::test_runner::TestCaseError::fail(error.to_string()))?;
    let expected = model
        .values()
        .filter_map(|rows| model_visible_row(Some(rows), bound))
        .collect::<Vec<_>>();
    for (actual, expected) in outcome.rows().iter().zip(&expected) {
        assert_storage_row_matches_model(actual, expected)?;
    }
    if outcome.rows().len() != expected.len() {
        return Err(proptest::test_runner::TestCaseError::fail(
            "scan row count disagrees with model",
        ));
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
fn model_visible_row(rows: Option<&Vec<ModelRow>>, bound: ReadBound) -> Option<&ModelRow> {
    rows?.iter().rev().find(|row| match bound {
        ReadBound::Latest => true,
        ReadBound::AtVersion(version) => row.commit_version <= version,
        ReadBound::AtTimestamp(timestamp) => row.commit_timestamp <= timestamp,
    })
}

#[cfg(not(target_arch = "wasm32"))]
fn assert_api_row_matches_model(
    actual: Option<&StorageReadRow>,
    expected: Option<&ModelRow>,
) -> Result<(), proptest::test_runner::TestCaseError> {
    match (actual, expected) {
        (None, None) => Ok(()),
        (Some(actual), Some(expected)) => assert_storage_row_matches_model(actual, expected),
        _ => Err(proptest::test_runner::TestCaseError::fail(
            "point row presence disagrees with model",
        )),
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn assert_storage_row_matches_model(
    actual: &StorageReadRow,
    expected: &ModelRow,
) -> Result<(), proptest::test_runner::TestCaseError> {
    if actual.key().as_bytes() != expected.key
        || actual.commit_version() != expected.commit_version
        || actual.commit_timestamp() != expected.commit_timestamp
        || actual.value().map(StorageValue::as_bytes) != expected.value.as_deref()
        || actual.is_tombstone() != expected.value.is_none()
    {
        return Err(proptest::test_runner::TestCaseError::fail(
            "row facts disagree with model",
        ));
    }
    Ok(())
}

// --- TCP3.3c: L9 negative paths for timeline / immutable-source / maintenance
// --- methods the deep-dive found lacked negative coverage. Each asserts the
// --- stable code (not just class) so the boundary contract is pinned.

#[test]
fn scan_immutable_sources_on_a_missing_branch_rejects() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"a", b"a", 10);

    let error = runtime
        .scan_immutable_sources(&ImmutableSourceScanReadRequest::new(
            other_branch(),
            engine_space(),
            ScanRange::new(Some(api_key(b"a")), Some(api_key(b"z"))).expect("valid range"),
            ReadBound::Latest,
        ))
        .expect_err("scan on a branch that does not exist must reject");
    assert_eq!(error.code(), "not_found.storage_api.branch");
}

#[test]
fn scan_immutable_sources_on_a_closed_runtime_rejects() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"a", b"a", 10);
    runtime.close().expect("close");

    let error = runtime
        .scan_immutable_sources(&ImmutableSourceScanReadRequest::new(
            branch(),
            engine_space(),
            ScanRange::new(Some(api_key(b"a")), Some(api_key(b"z"))).expect("valid range"),
            ReadBound::Latest,
        ))
        .expect_err("closed runtime rejects immutable-source scan");
    assert_eq!(error.code(), "failed_precondition.storage_api.state");
}

#[test]
fn timeline_lookups_on_a_missing_branch_reject() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"a", b"a", 10);

    let bounds = runtime
        .timeline_bounds(TimelineBoundsRequest::new(other_branch()))
        .expect_err("timeline bounds on a missing branch must reject");
    assert_eq!(bounds.code(), "not_found.storage_api.branch");

    let at = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            other_branch(),
            Timestamp::from_micros(5),
        ))
        .expect_err("version-at-timestamp on a missing branch must reject");
    assert_eq!(at.code(), "not_found.storage_api.branch");

    let for_version = runtime
        .lookup_timestamp_for_version(VersionLookupRequest::new(
            other_branch(),
            CommitVersion::new(1),
        ))
        .expect_err("timestamp-for-version on a missing branch must reject");
    assert_eq!(for_version.code(), "not_found.storage_api.branch");
}

#[test]
fn timestamp_lookup_before_retained_history_reports_history_unavailable() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"a", b"a", 100);

    // A timestamp strictly before the earliest retained commit.
    let error = runtime
        .lookup_version_at_or_before_timestamp(TimestampLookupRequest::new(
            branch(),
            Timestamp::from_micros(1),
        ))
        .expect_err("timestamp before retained history must reject");
    // #3588: nothing was pruned, so it is before the first commit.
    assert_eq!(
        error.code(),
        "history_unavailable.storage_api.outside_timeline"
    );
}

#[test]
fn maintenance_drain_on_a_closed_runtime_rejects() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"a", b"a", 10);
    runtime.close().expect("close");

    let drain = runtime
        .drain_maintenance()
        .expect_err("closed runtime rejects maintenance drain");
    assert_eq!(drain.code(), "failed_precondition.storage_api.state");

    let run = runtime
        .run_next_maintenance()
        .expect_err("closed runtime rejects run-next maintenance");
    assert_eq!(run.code(), "failed_precondition.storage_api.state");
}

/// Pulls every answer of a point batch.
fn read_all_points(
    runtime: &StorageRuntime<'static>,
    requests: Vec<PointReadRequest>,
) -> StorageApiResult<Vec<PointReadOutcome>> {
    runtime.read_points(requests)?.collect()
}

#[test]
fn read_points_answers_each_request_as_read_point_does() {
    // #3582: the batch is a set of point reads over one loaded view; each
    // answer must be exactly what a lone `read_point` returns — overwritten,
    // tombstoned, absent, version-pinned and repeated keys alike.
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"old", 10);
    commit_put(&mut runtime, b"alpha", b"new", 20);
    commit_put(&mut runtime, b"beta", b"value", 30);
    commit_delete(&mut runtime, b"beta", 40);
    let requests = vec![
        point_request(b"alpha", ReadBound::Latest),
        point_request(b"beta", ReadBound::Latest),
        point_request(b"missing", ReadBound::Latest),
        point_request(b"alpha", ReadBound::AtVersion(first.commit_version())),
        point_request(b"alpha", ReadBound::Latest),
    ];

    let batch = read_all_points(&runtime, requests.clone()).expect("batch read");

    assert_eq!(batch.len(), requests.len(), "one answer per request");
    for (index, (answer, request)) in batch.iter().zip(&requests).enumerate() {
        let single = runtime.read_point(request).expect("single read");
        assert_eq!(answer.row(), single.row(), "request {index}");
    }
    // The oracle is not vacuous: the five answers differ as the history says.
    assert_eq!(read_value(batch[0].row().expect("alpha")), b"new");
    assert!(batch[1].row().expect("beta tombstone").is_tombstone());
    assert!(batch[2].row().is_none());
    assert_eq!(read_value(batch[3].row().expect("pinned alpha")), b"old");
    assert_eq!(batch[4].row(), batch[0].row(), "a repeated request repeats");
}

#[test]
fn read_points_answers_from_the_view_loaded_when_the_batch_began() {
    // #3582: the mechanism itself. Answers are read as they are pulled, yet
    // every one comes from the snapshot loaded when the batch began, so a
    // commit that lands between two answers is visible to neither.
    let mut runtime = open_runtime();
    let before = commit_put(&mut runtime, b"alpha", b"old-alpha", 10);
    commit_put(&mut runtime, b"beta", b"old-beta", 20);

    let mut answers = runtime
        .read_points(vec![
            point_request(b"alpha", ReadBound::Latest),
            point_request(b"beta", ReadBound::Latest),
        ])
        .expect("the batch begins");
    let alpha = answers
        .next()
        .expect("an answer for alpha")
        .expect("alpha reads");
    // The batch borrows the runtime, so the commit goes through `&self`.
    runtime
        .commit(&put_batch(b"beta", b"new-beta"))
        .expect("commit between two answers");
    let beta = answers
        .next()
        .expect("an answer for beta")
        .expect("beta reads");
    assert!(answers.next().is_none(), "one answer per request");

    let alpha = alpha.row().expect("alpha present");
    assert_eq!(read_value(alpha), b"old-alpha");
    assert_eq!(alpha.commit_version(), before.commit_version());
    assert_eq!(
        read_value(beta.row().expect("beta present")),
        b"old-beta",
        "a commit between two answers is not visible to the second"
    );
    // Direction control: a read that begins after the commit sees it.
    let fresh = runtime
        .read_point(&point_request(b"beta", ReadBound::Latest))
        .expect("fresh read");
    assert_eq!(read_value(fresh.row().expect("beta present")), b"new-beta");
}

#[test]
fn read_points_on_an_empty_batch_reads_nothing() {
    let runtime = open_runtime();
    let answers = read_all_points(&runtime, Vec::new()).expect("an empty batch reads nothing");
    assert!(answers.is_empty());
}

#[test]
fn read_points_on_a_closed_runtime_refuses_even_an_empty_batch() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 10);
    runtime.close().expect("close the runtime");
    for requests in [vec![], vec![point_request(b"alpha", ReadBound::Latest)]] {
        let Err(error) = runtime.read_points(requests) else {
            panic!("a closed runtime refuses a point batch");
        };
        assert_eq!(error.code(), "failed_precondition.storage_api.state");
    }
}

#[test]
fn read_points_on_a_missing_branch_fails_as_read_point_does() {
    let runtime = open_runtime();
    let request = point_request_for(other_branch(), b"alpha", ReadBound::Latest);
    let single = runtime
        .read_point(&request)
        .expect_err("a missing branch fails a single read");
    let Err(batch) = runtime.read_points(vec![request]) else {
        panic!("a missing branch fails the batch before any answer");
    };
    assert_eq!(batch.class(), single.class());
    assert_eq!(batch.code(), single.code());
}

#[test]
fn read_points_refuses_a_batch_that_spans_two_branches() {
    // One batch, one view: a second branch would need a second view, so the
    // batch is refused rather than silently read from two snapshots — and
    // refused before any snapshot loads, so the first branch being missing
    // does not change the answer.
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 10);
    for (first, second) in [(branch(), other_branch()), (other_branch(), branch())] {
        let Err(error) = runtime.read_points(vec![
            point_request_for(first, b"alpha", ReadBound::Latest),
            point_request_for(second, b"alpha", ReadBound::Latest),
        ]) else {
            panic!("a batch reads one branch");
        };
        assert_eq!(error.class(), StorageApiErrorClass::InvalidArgument);
        assert_eq!(error.code(), "invalid_argument.storage_api.argument");
    }

    // Direction control: the same branch twice is one branch.
    let answers = read_all_points(
        &runtime,
        vec![
            point_request(b"alpha", ReadBound::Latest),
            point_request(b"alpha", ReadBound::Latest),
        ],
    )
    .expect("a one-branch batch reads");
    assert_eq!(answers.len(), 2);
}

#[test]
fn validate_read_bound_answers_each_position_as_read_point_does() {
    // #3763: the check a pinned batch runs when it reads no point. At every
    // position it answers as a point read there does: the same refusal
    // outside the branch's history, success inside it. So an empty batch
    // hears what a full one hears.
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"alpha", b"one", 10);
    commit_put(&mut runtime, b"alpha", b"two", 20);
    for (bound, readable) in [
        (ReadBound::Latest, true),
        (ReadBound::AtVersion(first.commit_version()), true),
        (ReadBound::AtTimestamp(first.commit_timestamp()), true),
        (ReadBound::AtVersion(CommitVersion::MAX), false),
        (ReadBound::AtTimestamp(Timestamp::EPOCH), false),
        (ReadBound::AtTimestamp(Timestamp::MAX), false),
    ] {
        let single = runtime.read_point(&point_request(b"alpha", bound));
        let checked = runtime.validate_read_bound(branch(), bound);
        assert_eq!(single.is_ok(), readable, "{bound:?}");
        assert_eq!(checked.is_ok(), readable, "{bound:?}");
        if let (Err(checked), Err(single)) = (checked, single) {
            assert_eq!(checked.class(), single.class(), "{bound:?}");
            assert_eq!(checked.code(), single.code(), "{bound:?}");
        }
    }
}

#[test]
fn validate_read_bound_on_a_missing_branch_or_closed_runtime_fails_as_read_point_does() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"alpha", b"value", 10);
    let single = runtime
        .read_point(&point_request_for(
            other_branch(),
            b"alpha",
            ReadBound::Latest,
        ))
        .expect_err("a missing branch fails a single read");
    let checked = runtime
        .validate_read_bound(other_branch(), ReadBound::Latest)
        .expect_err("a missing branch fails the check");
    assert_eq!(checked.class(), single.class());
    assert_eq!(checked.code(), single.code());

    runtime.close().expect("close the runtime");
    let closed = runtime
        .validate_read_bound(branch(), ReadBound::Latest)
        .expect_err("a closed runtime refuses the check");
    assert_eq!(closed.code(), "failed_precondition.storage_api.state");
}

fn prefix_request(prefix: &[u8], bound: ReadBound) -> PrefixScanReadRequest {
    PrefixScanReadRequest::new(branch(), engine_space(), api_key(prefix), bound, None)
}

#[test]
fn read_snapshot_answers_each_scan_as_scan_prefix_does() {
    // #3758: a snapshot is a set of prefix scans over one loaded view; each
    // answer must be exactly what a lone `scan_prefix` returns: latest,
    // version-pinned, timestamp-pinned, limited and after-version scans
    // alike. A lone scan is itself a snapshot of one, so the values below,
    // read against the history, are the oracle that is not circular.
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"node:a", b"one", 10);
    commit_put(&mut runtime, b"node:b", b"bee", 20);
    commit_put(&mut runtime, b"edge:ab", b"uses", 30);
    commit_put(&mut runtime, b"node:a", b"two", 40);
    commit_delete(&mut runtime, b"node:b", 50);
    let requests = [
        prefix_request(b"node:", ReadBound::Latest),
        prefix_request(b"edge:", ReadBound::Latest),
        prefix_request(b"node:", ReadBound::AtVersion(first.commit_version())),
        prefix_request(b"node:", ReadBound::AtTimestamp(first.commit_timestamp())),
        PrefixScanReadRequest::new(
            branch(),
            engine_space(),
            api_key(b"node:"),
            ReadBound::Latest,
            Some(ReadLimit::new(1).expect("valid limit")),
        ),
        prefix_request(b"node:", ReadBound::Latest).with_after_version(first.commit_version()),
        prefix_request(b"missing:", ReadBound::Latest),
    ];

    let snapshot = runtime.read_snapshot(branch()).expect("the snapshot loads");
    for (index, request) in requests.iter().enumerate() {
        let from_snapshot = snapshot.scan_prefix(request).expect("snapshot scan");
        let single = runtime.scan_prefix(request).expect("single scan");
        assert_eq!(from_snapshot, single, "request {index}");
    }
    // The oracle is not vacuous: the scans differ as the history says.
    let latest_nodes = snapshot.scan_prefix(&requests[0]).expect("latest nodes");
    assert_eq!(read_value(&latest_nodes.rows()[0]), b"two");
    let pinned_nodes = snapshot.scan_prefix(&requests[2]).expect("pinned nodes");
    assert_eq!(read_value(&pinned_nodes.rows()[0]), b"one");
    let by_timestamp = snapshot.scan_prefix(&requests[3]).expect("timestamp nodes");
    assert_eq!(read_value(&by_timestamp.rows()[0]), b"one");
    assert_eq!(
        snapshot
            .scan_prefix(&requests[4])
            .expect("limited")
            .rows()
            .len(),
        1
    );
    assert!(snapshot
        .scan_prefix(&requests[6])
        .expect("missing")
        .rows()
        .is_empty());
}

fn range_request(start: &[u8], end: &[u8], bound: ReadBound) -> ScanReadRequest {
    ScanReadRequest::new(
        branch(),
        engine_space(),
        ScanRange::new(Some(api_key(start)), Some(api_key(end))).expect("valid range"),
        bound,
        None,
    )
}

#[test]
fn read_snapshot_answers_each_point_read_and_range_scan_as_the_lone_reads_do() {
    // #3782: a read snapshot also serves point reads and range scans, and
    // each answer must be exactly what the lone `read_point` or `scan_range`
    // returns: overwritten, tombstoned, absent, version- and timestamp-pinned
    // and limited reads alike.
    let mut runtime = open_runtime();
    let first = commit_put(&mut runtime, b"node:a", b"one", 10);
    commit_put(&mut runtime, b"node:b", b"bee", 20);
    commit_put(&mut runtime, b"node:a", b"two", 30);
    commit_delete(&mut runtime, b"node:b", 40);
    let points = [
        point_request(b"node:a", ReadBound::Latest),
        point_request(b"node:b", ReadBound::Latest),
        point_request(b"node:z", ReadBound::Latest),
        point_request(b"node:a", ReadBound::AtVersion(first.commit_version())),
        point_request(b"node:a", ReadBound::AtTimestamp(first.commit_timestamp())),
    ];
    let ranges = [
        range_request(b"node:", b"node;", ReadBound::Latest),
        range_request(
            b"node:",
            b"node;",
            ReadBound::AtVersion(first.commit_version()),
        ),
        range_request(
            b"node:",
            b"node;",
            ReadBound::AtTimestamp(first.commit_timestamp()),
        ),
        ScanReadRequest::new(
            branch(),
            engine_space(),
            ScanRange::new(Some(api_key(b"node:")), None).expect("valid range"),
            ReadBound::Latest,
            Some(ReadLimit::new(1).expect("valid limit")),
        ),
        range_request(b"edge:", b"edge;", ReadBound::Latest),
    ];

    let snapshot = runtime.read_snapshot(branch()).expect("the snapshot loads");
    for (index, request) in points.iter().enumerate() {
        let from_snapshot = snapshot.read_point(request).expect("snapshot read");
        let single = runtime.read_point(request).expect("single read");
        assert_eq!(from_snapshot.row(), single.row(), "point {index}");
    }
    for (index, request) in ranges.iter().enumerate() {
        let from_snapshot = snapshot.scan_range(request).expect("snapshot scan");
        let single = runtime.scan_range(request).expect("single scan");
        assert_eq!(from_snapshot, single, "range {index}");
    }
    // The oracle is not vacuous: the answers differ as the history says.
    let latest = snapshot.read_point(&points[0]).expect("latest a");
    assert_eq!(read_value(latest.row().expect("a")), b"two");
    let deleted = snapshot.read_point(&points[1]).expect("deleted b");
    assert!(deleted.row().expect("b tombstone").is_tombstone());
    assert!(snapshot
        .read_point(&points[2])
        .expect("missing")
        .row()
        .is_none());
    let pinned = snapshot.read_point(&points[3]).expect("pinned a");
    assert_eq!(read_value(pinned.row().expect("a")), b"one");
    let pinned_range = snapshot.scan_range(&ranges[1]).expect("pinned range");
    assert_eq!(read_value(&pinned_range.rows()[0]), b"one");
    assert_eq!(
        snapshot
            .scan_range(&ranges[3])
            .expect("limited")
            .rows()
            .len(),
        1
    );
}

#[test]
fn read_snapshot_answers_from_the_view_loaded_when_it_was_taken() {
    // #3758: the mechanism itself. Every scan comes from the snapshot loaded
    // when it was taken, so a commit that lands between two scans is visible
    // to neither.
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"node:a", b"a", 10);

    let snapshot = runtime.read_snapshot(branch()).expect("the snapshot loads");
    let nodes = snapshot
        .scan_prefix(&prefix_request(b"node:", ReadBound::Latest))
        .expect("node scan");
    // The snapshot borrows the runtime, so the commit goes through `&self`.
    runtime
        .commit(&put_batch(b"node:b", b"b"))
        .expect("commit between two scans");
    runtime
        .commit(&put_batch(b"edge:ab", b"uses"))
        .expect("a second commit between two scans");
    let edges = snapshot
        .scan_prefix(&prefix_request(b"edge:", ReadBound::Latest))
        .expect("edge scan");
    let nodes_again = snapshot
        .scan_prefix(&prefix_request(b"node:", ReadBound::Latest))
        .expect("node scan again");

    assert_eq!(nodes.rows().len(), 1);
    assert!(
        edges.rows().is_empty(),
        "a commit between two scans is not visible to the second"
    );
    assert_eq!(nodes_again, nodes, "the snapshot answers one frontier");
    assert!(
        snapshot
            .read_point(&point_request(b"node:b", ReadBound::Latest))
            .expect("point read")
            .row()
            .is_none(),
        "a point read after the commits answers from the snapshot too"
    );
    assert_eq!(
        snapshot
            .scan_range(&range_request(b"node:", b"node;", ReadBound::Latest))
            .expect("range scan")
            .rows()
            .len(),
        1,
        "a range scan after the commits answers from the snapshot too"
    );
    // Direction control: a scan that begins after the commits sees them.
    let fresh = runtime
        .scan_prefix(&prefix_request(b"edge:", ReadBound::Latest))
        .expect("fresh scan");
    assert_eq!(fresh.rows().len(), 1);
}

#[test]
fn read_snapshot_refuses_another_branch_a_missing_branch_and_a_closed_runtime() {
    let mut runtime = open_runtime();
    commit_put(&mut runtime, b"node:a", b"a", 10);
    {
        let snapshot = runtime.read_snapshot(branch()).expect("the snapshot loads");
        let error = snapshot
            .scan_prefix(&PrefixScanReadRequest::new(
                other_branch(),
                engine_space(),
                api_key(b"node:"),
                ReadBound::Latest,
                None,
            ))
            .expect_err("a snapshot reads one branch");
        assert_eq!(error.class(), StorageApiErrorClass::InvalidArgument);
        assert_eq!(error.code(), "invalid_argument.storage_api.argument");
        let point = snapshot
            .read_point(&point_request_for(
                other_branch(),
                b"node:a",
                ReadBound::Latest,
            ))
            .expect_err("a snapshot point read reads one branch");
        assert_eq!(point.code(), "invalid_argument.storage_api.argument");
        let range = snapshot
            .scan_range(&ScanReadRequest::new(
                other_branch(),
                engine_space(),
                ScanRange::new(Some(api_key(b"node:")), None).expect("valid range"),
                ReadBound::Latest,
                None,
            ))
            .expect_err("a snapshot range scan reads one branch");
        assert_eq!(range.code(), "invalid_argument.storage_api.argument");
    }

    let single = runtime
        .scan_prefix(&PrefixScanReadRequest::new(
            other_branch(),
            engine_space(),
            api_key(b"node:"),
            ReadBound::Latest,
            None,
        ))
        .expect_err("a missing branch fails a single scan");
    let Err(missing) = runtime.read_snapshot(other_branch()) else {
        panic!("a missing branch has no snapshot");
    };
    assert_eq!(missing.class(), single.class());
    assert_eq!(missing.code(), single.code());

    runtime.close().expect("close the runtime");
    let Err(closed) = runtime.read_snapshot(branch()) else {
        panic!("a closed runtime has no snapshot");
    };
    assert_eq!(closed.code(), "failed_precondition.storage_api.state");
}

/// #3792: a durable runtime whose maintenance can be driven by hand, reopened
/// on the same directory.
#[cfg(feature = "localfs")]
fn open_maintained(root: &std::path::Path) -> StorageApiResult<StorageRuntime<'static>> {
    let backend: &'static StorageBackend =
        crate::testkit::leak_static(StorageBackend::local_fs(root.to_path_buf()));
    StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
            .with_maintenance_scheduling_policy(
                crate::api::StorageMaintenanceSchedulingPolicy::EvaluateAndEnqueue,
            ),
        backend,
    )
    .map(crate::api::StorageOpenOutcome::into_runtime)
}

#[cfg(feature = "localfs")]
fn value_at_timestamp(runtime: &StorageRuntime<'static>, micros: u64) -> Option<Vec<u8>> {
    runtime
        .read_point(&point_request(
            b"timed",
            ReadBound::AtTimestamp(Timestamp::from_micros(micros)),
        ))
        .expect("as-of read")
        .row()
        .map(|row| read_value(row).to_vec())
}

/// #3792: commits flushed after the last checkpoint are in neither its
/// timeline group nor the rows WAL replay re-applies (their rows are already in
/// the flushed table), so a crash used to drop them from the timeline while it
/// still claimed to be complete: an as-of read between them answered from the
/// last checkpointed commit, a stale value. Replay records their stamps from the
/// WAL record instead.
#[cfg(feature = "localfs")]
#[test]
fn test_a_crash_after_a_flush_keeps_the_flushed_commits_on_the_timeline() {
    use crate::api::{MaintenanceRequest, MaintenanceScope, MaintenanceTask};
    let root = temp_dir_for_api_test("read-flushed-commits-after-crash");
    {
        let mut runtime = open_maintained(&root).expect("durable open");
        commit_put(&mut runtime, b"timed", b"p1", 10);
        commit_put(&mut runtime, b"timed", b"p2", 20);
        runtime
            .enqueue_maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .expect("enqueue checkpoint");
        runtime.drain_maintenance().expect("drain checkpoint");
        commit_put(&mut runtime, b"timed", b"p3", 30);
        commit_put(&mut runtime, b"timed", b"p4", 40);
        runtime.flush_default_branch_for_test().expect("flush");
        commit_put(&mut runtime, b"timed", b"p5", 50);
        // Dropped without a close: a crash.
    }
    let runtime = reopen_after_drop(|| open_maintained(&root)).expect("reopen");
    for (micros, expected) in [(15, b"p1"), (35, b"p3"), (45, b"p4"), (50, b"p5")] {
        assert_eq!(
            value_at_timestamp(&runtime, micros),
            Some(expected.to_vec()),
            "as of {micros}"
        );
    }
}

/// #3792: with no checkpoint at all, a crash after a flush left the timeline
/// empty, so every as-of read of the flushed history was refused. Its stamps
/// come back from the WAL; a time before the first commit still names it.
#[cfg(feature = "localfs")]
#[test]
fn test_a_crash_before_any_checkpoint_keeps_flushed_history_readable_by_time() {
    let root = temp_dir_for_api_test("read-flushed-history-no-checkpoint");
    {
        let mut runtime = open_maintained(&root).expect("durable open");
        commit_put(&mut runtime, b"timed", b"p1", 10);
        commit_put(&mut runtime, b"timed", b"p2", 20);
        runtime.flush_default_branch_for_test().expect("flush");
    }
    let runtime = reopen_after_drop(|| open_maintained(&root)).expect("reopen");
    assert_eq!(value_at_timestamp(&runtime, 15), Some(b"p1".to_vec()));
    assert_eq!(value_at_timestamp(&runtime, 20), Some(b"p2".to_vec()));
    let error = runtime
        .read_point(&point_request(
            b"timed",
            ReadBound::AtTimestamp(Timestamp::from_micros(5)),
        ))
        .expect_err("before the first commit");
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(edge, CommitTimelineEdge::BeforeFirstCommit);
}

/// #3792: replay also restores a flushed commit's wall-clock instant from its
/// WAL record, so a wall-clock as-of resolves to it after a crash.
#[cfg(feature = "localfs")]
#[test]
fn test_a_crash_after_a_flush_keeps_the_flushed_commits_wall_clock_instant() {
    let root = temp_dir_for_api_test("read-flushed-instant-after-crash");
    let instant = Timestamp::from_micros(1_788_000_000_000_000);
    let committed = {
        let mut runtime = open_maintained(&root).expect("durable open");
        let committed = commit_put_with_committed_at(&mut runtime, b"timed", b"p1", 10, instant);
        runtime.flush_default_branch_for_test().expect("flush");
        committed
    };
    let runtime = reopen_after_drop(|| open_maintained(&root)).expect("reopen");
    let resolved = runtime
        .resolve_wall_clock(WallClockLookupRequest::new(branch(), instant))
        .expect("the flushed commit's instant is on the timeline");
    assert_eq!(resolved.version(), committed.commit_version());
    assert_eq!(resolved.committed_at(), instant);
}

/// #3798: a durable runtime whose queued maintenance runs only when the test
/// drains it, so no background worker starts a task first (#3811).
#[cfg(feature = "localfs")]
fn open_inline(root: &std::path::Path) -> StorageApiResult<StorageRuntime<'static>> {
    let backend: &'static StorageBackend =
        crate::testkit::leak_static(StorageBackend::local_fs(root.to_path_buf()));
    StorageRuntime::open_with_backend(
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
            .with_maintenance_scheduling_policy(
                crate::api::StorageMaintenanceSchedulingPolicy::DeterministicInline,
            ),
        backend,
    )
    .map(crate::api::StorageOpenOutcome::into_runtime)
}

/// #3798: queue one maintenance task and drain it. A queued flush on a
/// single-branch runtime advances the saved flush watermark and reclaims the
/// WAL below it, so the next open starts replay above the flushed commits.
#[cfg(feature = "localfs")]
fn run_queued(
    runtime: &mut StorageRuntime<'static>,
    task: crate::api::MaintenanceTask,
    scope: crate::api::MaintenanceScope,
) {
    runtime
        .enqueue_maintenance(&crate::api::MaintenanceRequest::new(task, scope))
        .expect("enqueue maintenance");
    runtime.drain_maintenance().expect("drain maintenance");
}

#[cfg(feature = "localfs")]
fn value_at_version(runtime: &StorageRuntime<'static>, version: CommitVersion) -> Option<Vec<u8>> {
    runtime
        .read_point(&point_request(b"timed", ReadBound::AtVersion(version)))
        .expect("exact-version read")
        .row()
        .map(|row| read_value(row).to_vec())
}

/// #3798: commits between the last checkpoint and a queued flush live only in
/// the flushed table. The checkpoint's timeline group stops below them and WAL
/// replay starts above them, so recovery used to leave them off a timeline it
/// still marked complete: an as-of read among them answered from the last
/// checkpointed commit, and their exact versions were refused. Recovery now
/// completes the timeline from the branch's own rows.
#[cfg(feature = "localfs")]
#[test]
fn test_a_crash_after_a_queued_flush_keeps_commits_above_the_checkpoint_on_the_timeline() {
    use crate::api::{MaintenanceScope, MaintenanceTask};
    let root = temp_dir_for_api_test("read-queued-flush-above-checkpoint");
    let flushed = {
        let mut runtime = open_inline(&root).expect("durable open");
        commit_put(&mut runtime, b"timed", b"p1", 10);
        commit_put(&mut runtime, b"timed", b"p2", 20);
        run_queued(
            &mut runtime,
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Global,
        );
        let flushed = commit_put(&mut runtime, b"timed", b"p3", 30);
        commit_put(&mut runtime, b"timed", b"p4", 40);
        run_queued(
            &mut runtime,
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        );
        commit_put(&mut runtime, b"timed", b"p5", 50);
        // Dropped without a close: a crash.
        flushed
    };
    let runtime = reopen_after_drop(|| open_inline(&root)).expect("reopen");
    for (micros, expected) in [(15, b"p1"), (35, b"p3"), (45, b"p4"), (50, b"p5")] {
        assert_eq!(
            value_at_timestamp(&runtime, micros),
            Some(expected.to_vec()),
            "as of {micros}"
        );
    }
    assert_eq!(
        value_at_version(&runtime, flushed.commit_version()),
        Some(b"p3".to_vec()),
        "a flushed commit's exact version is retained history",
    );
}

/// #3798: with no checkpoint at all, a crash after a queued flush left the
/// timeline empty while its rows came back from the table, so every as-of read
/// of the flushed history was refused. A time before the first commit still
/// names the edge it missed.
#[cfg(feature = "localfs")]
#[test]
fn test_a_crash_after_a_queued_flush_keeps_uncheckpointed_history_on_the_timeline() {
    use crate::api::{MaintenanceScope, MaintenanceTask};
    let root = temp_dir_for_api_test("read-queued-flush-no-checkpoint");
    let first = {
        let mut runtime = open_inline(&root).expect("durable open");
        let first = commit_put(&mut runtime, b"timed", b"p1", 10);
        commit_put(&mut runtime, b"timed", b"p2", 20);
        run_queued(
            &mut runtime,
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        );
        first
    };
    let runtime = reopen_after_drop(|| open_inline(&root)).expect("reopen");
    assert_eq!(value_at_timestamp(&runtime, 15), Some(b"p1".to_vec()));
    assert_eq!(value_at_timestamp(&runtime, 20), Some(b"p2".to_vec()));
    assert_eq!(
        value_at_version(&runtime, first.commit_version()),
        Some(b"p1".to_vec())
    );
    let error = runtime
        .read_point(&point_request(
            b"timed",
            ReadBound::AtTimestamp(Timestamp::from_micros(5)),
        ))
        .expect_err("before the first commit");
    let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
        panic!("expected OutsideCommitTimeline, got {error:?}");
    };
    assert_eq!(edge, CommitTimelineEdge::BeforeFirstCommit);
}

/// #3798: a commit recovered only from its rows has no wall-clock instant
/// (rows never carry one). A wall-clock read whose answer would include it
/// refuses as undated history, rather than answering from the dated commit
/// before it, and so does every later instant: its instant is unknown and the
/// clock may have stepped back. Instants before it still resolve, and logical
/// reads are untouched.
#[cfg(feature = "localfs")]
#[test]
fn test_a_wall_clock_read_among_commits_recovered_from_rows_refuses() {
    use crate::api::{MaintenanceScope, MaintenanceTask};
    let root = temp_dir_for_api_test("read-wall-clock-among-row-commits");
    let base = 1_788_000_000_000_000;
    let instant = |offset: u64| Timestamp::from_micros(base + offset);
    let first = {
        let mut runtime = open_inline(&root).expect("durable open");
        let first = commit_put_with_committed_at(&mut runtime, b"timed", b"p0", 5, instant(5));
        commit_put_with_committed_at(&mut runtime, b"timed", b"p1", 10, instant(10));
        run_queued(
            &mut runtime,
            MaintenanceTask::Checkpoint,
            MaintenanceScope::Global,
        );
        commit_put_with_committed_at(&mut runtime, b"timed", b"p2", 20, instant(20));
        run_queued(
            &mut runtime,
            MaintenanceTask::Flush,
            MaintenanceScope::Branch(branch()),
        );
        commit_put_with_committed_at(&mut runtime, b"timed", b"p3", 30, instant(30));
        first
    };
    let runtime = reopen_after_drop(|| open_inline(&root)).expect("reopen");
    assert_eq!(value_at_timestamp(&runtime, 20), Some(b"p2".to_vec()));
    // Before p1 the search stops short of the undated p2.
    for offset in [5, 7] {
        let resolved = runtime
            .resolve_wall_clock(WallClockLookupRequest::new(branch(), instant(offset)))
            .expect("an instant whose answer excludes the undated commit resolves");
        assert_eq!(resolved.version(), first.commit_version(), "at +{offset}");
    }
    // From p1 on, every answer would include p2, whose instant is unknown.
    for offset in [10, 15, 20, 30, 40] {
        let error = runtime
            .resolve_wall_clock(WallClockLookupRequest::new(branch(), instant(offset)))
            .expect_err("the answer depends on a commit with no instant");
        let StorageApiError::OutsideCommitTimeline { edge, .. } = error else {
            panic!("expected OutsideCommitTimeline at +{offset}, got {error:?}");
        };
        assert_eq!(edge, CommitTimelineEdge::UndatedHistory, "at +{offset}");
    }
}
