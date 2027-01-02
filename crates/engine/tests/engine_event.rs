//! Event log conformance tests.

mod common;

use serde_json::json;
use strata_core::Timestamp;
use strata_engine::{
    Database, EngineErrorClass, EventBatchAppendEntry, EventPayload, EventRangeDirection,
    EventRangePage, EventSequence, EventService, EventType, EventVersionedRecord,
};

use common::{branch, open_cache_database, open_durable_database, space};

#[test]
fn event_contract_runs_in_cache_and_durable_modes() {
    run_database_modes(exercise_event_contract);
}

#[test]
fn concurrent_appenders_through_one_handle_keep_every_acknowledged_event() {
    run_database_modes(exercise_concurrent_appenders);
}

/// #3776: services are `&self`, so threads sharing one handle append to one
/// log at once. Every acknowledged append keeps its own sequence and its own
/// payload, the log's length counts them all, and the chain verifies. Before
/// the fix, half of 400 acknowledged appends were overwritten.
fn exercise_concurrent_appenders(database: &mut Database) {
    const WRITERS: u64 = 4;
    const APPENDS: u64 = 100;
    let database = &*database;
    let acknowledged = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let acknowledged = &acknowledged;
            scope.spawn(move || {
                for index in 0..APPENDS {
                    let sequence = database
                        .event(branch("default"), space("default"))
                        .expect("event service opens")
                        .append(
                            event_type("race"),
                            payload(json!({"writer": writer, "index": index})),
                        )
                        .expect("the append is acknowledged")
                        .sequence();
                    acknowledged
                        .lock()
                        .expect("no writer panicked")
                        .push((sequence, writer, index));
                }
            });
        }
    });

    let acknowledged = acknowledged.into_inner().expect("no writer panicked");
    let total = WRITERS * APPENDS;
    let mut sequences = acknowledged
        .iter()
        .map(|(sequence, _, _)| sequence.as_u64())
        .collect::<Vec<_>>();
    sequences.sort_unstable();
    sequences.dedup();
    assert_eq!(
        u64::try_from(sequences.len()).expect("fits"),
        total,
        "every acknowledged append has its own sequence"
    );
    let mut events = database
        .event(branch("default"), space("default"))
        .expect("event service opens");
    assert_eq!(events.len().expect("the length reads").count(), total);
    for (sequence, writer, index) in &acknowledged {
        let stored = events
            .get(*sequence)
            .expect("the read succeeds")
            .expect("an acknowledged event is stored");
        assert_eq!(
            stored.record().payload().as_inner(),
            &json!({"writer": writer, "index": index}),
            "sequence {} holds the append acknowledged with it",
            sequence.as_u64()
        );
    }
    assert!(events
        .verify_chain()
        .expect("the chain verifies")
        .is_valid());
}

#[test]
fn event_reads_return_none_for_tombstoned_rows_after_forced_space_delete() {
    run_database_modes(|database| {
        // Append an event into a non-default space, then force-delete the space
        // (which tombstones the event rows).
        let sequence = {
            let mut events = event_service(database, "default", "tenant_a");
            events
                .append(event_type("user.created"), payload(json!({"id": 1})))
                .expect("append succeeds")
                .sequence()
        };
        database
            .spaces(branch("default"))
            .expect("space service opens")
            .delete(&space("tenant_a"), true)
            .expect("forced space delete succeeds");

        // Reading a tombstoned event is an absence, not corruption.
        let mut events = event_service(database, "default", "tenant_a");
        assert!(events
            .get(sequence)
            .expect("get on a tombstoned event does not error")
            .is_none());
        assert!(!events.exists(sequence).expect("exists does not error"));
    });
}

/// `range` has no `as_of`; the log as of a commit is read with `list_page` and
/// its sequence cursor. A sequence number is not a stable index into history:
/// a forced space delete restarts the counter, so a latest `range` bounded by
/// an as-of count reads the new log under the old numbers.
#[test]
fn the_log_as_of_a_commit_survives_a_forced_space_delete_that_restarts_sequences() {
    run_database_modes(|database| {
        let then = {
            let mut events = event_service(database, "default", "tenant_a");
            events
                .append(event_type("old"), payload(json!({"id": "old-0"})))
                .expect("first append succeeds");
            events
                .append(event_type("old"), payload(json!({"id": "old-1"})))
                .expect("second append succeeds")
                .commit()
                .timestamp()
        };
        database
            .spaces(branch("default"))
            .expect("space service opens")
            .delete(&space("tenant_a"), true)
            .expect("forced space delete succeeds");
        let mut events = event_service(database, "default", "tenant_a");
        let restarted = events
            .append(event_type("new"), payload(json!({"id": "new-0"})))
            .expect("append after the delete succeeds");
        assert_eq!(restarted.sequence(), EventSequence::new(0));

        let ids = |page: &EventRangePage| {
            page.events()
                .iter()
                .map(|event| event.payload().as_inner()["id"].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            events.len_at(then).expect("count as of then").count(),
            2,
            "the log as of the commit held two events",
        );
        let latest = events
            .range(
                EventSequence::new(0),
                Some(EventSequence::new(2)),
                None,
                EventRangeDirection::Forward,
                None,
            )
            .expect("latest range succeeds");
        assert_eq!(
            ids(&latest),
            [json!("new-0")],
            "a latest range reads the new log"
        );

        let first = events
            .list_page(None, None, Some(1), Some(then))
            .expect("first as-of page succeeds");
        assert_eq!(ids(&first), [json!("old-0")]);
        assert!(first.has_more());
        let second = events
            .list_page(None, first.cursor(), Some(1), Some(then))
            .expect("second as-of page succeeds");
        assert_eq!(ids(&second), [json!("old-1")]);
        assert!(!second.has_more());
    });
}

#[test]
fn empty_event_log_contract_runs_in_cache_and_durable_modes() {
    run_database_modes(|database| {
        let mut events = event_service(database, "default", "default");
        let verification = events.verify_chain().expect("empty verify succeeds");
        assert!(verification.is_valid());
        assert_eq!(verification.length(), 0);
        assert_eq!(
            events
                .list_types()
                .expect("type list succeeds")
                .event_types(),
            &[]
        );
        // A timestamp after the latest retained commit is an after-latest
        // diagnostic (F7), even on an empty log — event as_of reads share the
        // commit-timeline contract with every other capability.
        assert_eq!(
            events
                .list_types_at(Timestamp::from_micros(u64::MAX))
                .expect_err("after-latest read is a diagnostic")
                .code(),
            "history_unavailable.engine.after_latest_commit"
        );
        assert!(events
            .range(
                EventSequence::new(0),
                None,
                None,
                EventRangeDirection::Forward,
                None,
            )
            .expect("empty range succeeds")
            .events()
            .is_empty());
    });
}

#[test]
fn event_batch_append_edge_cases_run_in_cache_and_durable_modes() {
    run_database_modes(exercise_event_batch_append_edge_cases);
}

#[test]
fn event_range_edge_cases_run_in_cache_and_durable_modes() {
    run_database_modes(exercise_event_range_edge_cases);
}

/// #2694: a reverse range yields the same `[start_seq, end_seq)` window as
/// forward, in descending order — `reverse(window) == reversed(forward(window))`.
/// In particular, a reverse read anchored at the log start returns the tail
/// (the newest N), not a single event.
#[test]
fn reverse_range_is_the_forward_window_reversed() {
    let mut database = open_cache_database().expect("cache open succeeds");
    let mut events = event_service(&mut database, "default", "default");
    for i in 0..5 {
        events
            .append(event_type("probe"), payload(json!({ "i": i })))
            .expect("append succeeds");
    }
    let seqs = |page: &EventRangePage| {
        page.events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>()
    };

    // The #2694 bug: reverse anchored at start_seq=0 returned exactly [0]; it
    // must return the whole log newest-first (the tail).
    let from_zero = events
        .range(
            EventSequence::new(0),
            None,
            Some(10),
            EventRangeDirection::Reverse,
            None,
        )
        .expect("reverse from start");
    assert_eq!(seqs(&from_zero), vec![4, 3, 2, 1, 0]);

    // The contract: reverse(window) == reversed(forward(window)).
    let forward = events
        .range(
            EventSequence::new(1),
            Some(EventSequence::new(4)),
            None,
            EventRangeDirection::Forward,
            None,
        )
        .expect("forward window");
    let reverse = events
        .range(
            EventSequence::new(1),
            Some(EventSequence::new(4)),
            None,
            EventRangeDirection::Reverse,
            None,
        )
        .expect("reverse window");
    let mut forward_reversed = seqs(&forward);
    forward_reversed.reverse();
    assert_eq!(
        seqs(&reverse),
        forward_reversed,
        "reverse(window) must equal reversed(forward(window))"
    );
    assert_eq!(seqs(&reverse), vec![3, 2, 1]);

    // The limit takes the newest events (the top of the descending window).
    let newest_two = events
        .range(
            EventSequence::new(0),
            None,
            Some(2),
            EventRangeDirection::Reverse,
            None,
        )
        .expect("reverse with limit");
    assert_eq!(seqs(&newest_two), vec![4, 3]);

    // Empty-window boundary (both sides): `start_seq >= upper` yields nothing,
    // exactly as the forward direction does. start beyond the log, and an
    // inverted `[start, end)` window.
    let past_end = events
        .range(
            EventSequence::new(5),
            None,
            Some(10),
            EventRangeDirection::Reverse,
            None,
        )
        .expect("reverse past end");
    assert!(past_end.events().is_empty());
    let inverted = events
        .range(
            EventSequence::new(3),
            Some(EventSequence::new(1)),
            None,
            EventRangeDirection::Reverse,
            None,
        )
        .expect("reverse inverted window");
    assert!(inverted.events().is_empty());
}

/// #2695: `range_by_time` uses the same half-open `[start, end)` endpoint
/// convention as `range` — `end_ts` is EXCLUSIVE, so the two range surfaces
/// agree instead of the time axis silently including one more event.
#[test]
fn range_by_time_end_is_exclusive_like_the_sequence_axis() {
    let mut database = open_cache_database().expect("cache open succeeds");
    let mut events = event_service(&mut database, "default", "default");
    for i in 0..5 {
        events
            .append(event_type("probe"), payload(json!({ "i": i })))
            .expect("append succeeds");
    }
    let ts1 = events
        .get(EventSequence::new(1))
        .expect("get succeeds")
        .expect("event 1 exists")
        .timestamp();
    let ts3 = events
        .get(EventSequence::new(3))
        .expect("get succeeds")
        .expect("event 3 exists")
        .timestamp();
    let seqs = |page: &EventRangePage| {
        page.events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>()
    };

    // end_ts is exclusive: the event at ts3 (sequence 3) is excluded.
    let by_time = events
        .range_by_time(ts1, Some(ts3), None, EventRangeDirection::Forward, None)
        .expect("range_by_time succeeds");
    assert_eq!(seqs(&by_time), vec![1, 2]);

    // Parity with the sequence axis over the analogous window.
    let by_sequence = events
        .range(
            EventSequence::new(1),
            Some(EventSequence::new(3)),
            None,
            EventRangeDirection::Forward,
            None,
        )
        .expect("range succeeds");
    assert_eq!(seqs(&by_sequence), seqs(&by_time));
}

#[test]
fn event_type_and_payload_validation_are_engine_owned() {
    assert!(EventType::new("e".repeat(256)).is_ok());
    let error = EventType::new("bad\0type").expect_err("control byte rejected");
    assert_eq!(error.class(), EngineErrorClass::InvalidInput);
    assert_eq!(error.code(), "invalid_argument.engine.event_type");

    let error = EventType::new("").expect_err("empty type rejected");
    assert_eq!(error.class(), EngineErrorClass::InvalidInput);
    assert_eq!(error.code(), "invalid_argument.engine.event_type");

    let error = EventType::new(" ".repeat(3)).expect_err("whitespace type rejected");
    assert_eq!(error.class(), EngineErrorClass::InvalidInput);
    assert_eq!(error.code(), "invalid_argument.engine.event_type");

    let error = EventType::new("e".repeat(257)).expect_err("oversized type rejected");
    assert_eq!(error.class(), EngineErrorClass::InvalidInput);
    assert_eq!(error.code(), "invalid_argument.engine.event_type");

    assert_eq!(
        EventPayload::new(json!({}))
            .expect("empty payload")
            .as_inner(),
        &json!({})
    );
    assert_eq!(
        EventPayload::new(json!({"nested": [true, 1, "two"]}))
            .expect("nested payload")
            .as_inner(),
        &json!({"nested": [true, 1, "two"]})
    );

    for rejected in [json!(null), json!(1), json!("x"), json!(false), json!([1])] {
        let error = EventPayload::new(rejected).expect_err("non-object payload rejected");
        assert_eq!(error.class(), EngineErrorClass::InvalidInput);
        assert_eq!(error.code(), "invalid_argument.engine.event_payload");
    }
}

#[test]
fn event_branch_and_space_isolation_match_global_log_semantics() {
    let mut database = open_cache_database().expect("cache open succeeds");
    {
        let mut events = event_service(&mut database, "default", "default");
        events
            .append(
                event_type("base.created"),
                payload(json!({"branch": "default"})),
            )
            .expect("base append succeeds");
    }

    database
        .branches()
        .expect("branch service opens")
        .fork_current(&branch("default"), branch("feature"))
        .expect("branch fork succeeds");

    {
        let mut feature = event_service(&mut database, "feature", "default");
        assert_eq!(feature.len().expect("feature len succeeds").count(), 1);
        let inherited = feature
            .get(EventSequence::new(0))
            .expect("feature read succeeds")
            .expect("inherited event exists");
        assert_eq!(inherited.event_type().as_str(), "base.created");
        let appended = feature
            .append(
                event_type("feature.created"),
                payload(json!({"branch": "feature"})),
            )
            .expect("feature append succeeds");
        assert_eq!(appended.sequence().as_u64(), 1);
    }

    let mut parent = event_service(&mut database, "default", "default");
    assert_eq!(parent.len().expect("parent len succeeds").count(), 1);
    assert!(parent
        .get(EventSequence::new(1))
        .expect("parent read succeeds")
        .is_none());
    let parent_appended = parent
        .append(
            event_type("base.updated"),
            payload(json!({"branch": "default"})),
        )
        .expect("parent append succeeds");
    assert_eq!(parent_appended.sequence().as_u64(), 1);
    drop(parent);

    let mut feature = event_service(&mut database, "feature", "default");
    assert_eq!(feature.len().expect("feature len succeeds").count(), 2);
    let local = feature
        .get(EventSequence::new(1))
        .expect("feature read succeeds")
        .expect("fork-local event exists");
    assert_eq!(local.event_type().as_str(), "feature.created");
    assert!(feature
        .get(EventSequence::new(2))
        .expect("feature read succeeds")
        .is_none());
    drop(feature);

    let mut other_space = event_service(&mut database, "default", "other");
    let appended = other_space
        .append(
            event_type("space.created"),
            payload(json!({"space": "other"})),
        )
        .expect("other-space append succeeds");
    assert_eq!(appended.sequence().as_u64(), 0);
    assert_eq!(other_space.len().expect("other len succeeds").count(), 1);
}

#[test]
fn event_forked_branches_diverge_without_cross_visibility() {
    run_database_modes(|database| {
        {
            let mut events = event_service(database, "default", "default");
            events
                .append(event_type("base.created"), payload(json!({"n": 0})))
                .expect("base append succeeds");
        }

        {
            let mut branches = database.branches().expect("branch service opens");
            branches
                .fork_current(&branch("default"), branch("alpha"))
                .expect("alpha fork succeeds");
            branches
                .fork_current(&branch("default"), branch("beta"))
                .expect("beta fork succeeds");
        }

        let alpha = append_and_read_branch_event(database, "alpha", "alpha.created");
        let beta = append_and_read_branch_event(database, "beta", "beta.created");
        assert_eq!(alpha, "alpha.created");
        assert_eq!(beta, "beta.created");

        let mut default_events = event_service(database, "default", "default");
        assert_eq!(
            default_events.len().expect("default len succeeds").count(),
            1
        );
        assert!(default_events
            .get(EventSequence::new(1))
            .expect("default read succeeds")
            .is_none());
    });
}

#[test]
fn event_missing_branch_errors_are_stable() {
    run_database_modes(|database| {
        // Branch existence is validated at service construction, so a missing
        // branch fails fast before any op — including empty/invalid batches,
        // which previously relied on the append path to re-check the branch.
        let error = database
            .event(branch("missing"), space("default"))
            .map(|_| ())
            .expect_err("missing branch rejected at service construction");
        assert_eq!(error.class(), EngineErrorClass::NotFound);
        assert_eq!(error.code(), "not_found.engine.branch");
    });
}

#[test]
fn event_durable_reopen_preserves_log_and_continues_chain() {
    let tempdir = tempfile::tempdir().expect("tempdir");
    let last_hash;

    {
        let mut database = open_durable_database(tempdir.path()).expect("durable open succeeds");
        {
            let mut events = event_service(&mut database, "default", "default");
            events
                .append(event_type("first"), payload(json!({"n": 1})))
                .expect("first append succeeds");
            let batch = events
                .batch_append([
                    batch_entry("second", json!({"n": 2})),
                    batch_entry("third", json!({"n": 3})),
                ])
                .expect("batch append succeeds");
            assert_eq!(batch.items().len(), 2);
            last_hash = events
                .get(EventSequence::new(2))
                .expect("read succeeds")
                .expect("third event exists")
                .hash();
            assert!(events.verify_chain().expect("verify succeeds").is_valid());
        }
        database.close().expect("close succeeds");
    }

    let mut reopened = open_durable_database(tempdir.path()).expect("reopen succeeds");
    let mut events = event_service(&mut reopened, "default", "default");
    assert_eq!(events.len().expect("len succeeds").count(), 3);
    assert_eq!(
        events
            .list_types()
            .expect("list types succeeds")
            .event_types()
            .iter()
            .map(EventType::as_str)
            .collect::<Vec<_>>(),
        vec!["first", "second", "third"]
    );
    assert!(events.verify_chain().expect("verify succeeds").is_valid());
    let appended = events
        .append(event_type("fourth"), payload(json!({"n": 4})))
        .expect("append after reopen succeeds");
    assert_eq!(appended.sequence().as_u64(), 3);
    let fourth = events
        .get(EventSequence::new(3))
        .expect("read succeeds")
        .expect("fourth exists");
    assert_eq!(fourth.previous_hash(), last_hash);
}

fn exercise_event_batch_append_edge_cases(database: &mut Database) {
    let mut events = event_service(database, "default", "default");
    let empty = events
        .batch_append(Vec::<EventBatchAppendEntry>::new())
        .expect("empty batch succeeds");
    assert!(empty.items().is_empty());
    assert!(empty.commit().is_none());
    assert_eq!(events.len().expect("empty len succeeds").count(), 0);

    let invalid = events
        .batch_append([
            EventBatchAppendEntry::from_raw("", json!({})),
            EventBatchAppendEntry::from_raw("audit.recorded", json!([])),
        ])
        .expect("invalid batch returns item outcomes");
    assert!(invalid.commit().is_none());
    assert_eq!(invalid.items().len(), 2);
    assert!(invalid.items().iter().all(|item| item.sequence().is_none()));
    assert!(invalid
        .items()
        .iter()
        .all(|item| item.error_message().is_some()));
    assert_eq!(events.len().expect("invalid len succeeds").count(), 0);

    let mixed = events
        .batch_append([
            EventBatchAppendEntry::from_raw("user.created", json!({"id": 1})),
            EventBatchAppendEntry::from_raw(" ", json!({"bad": true})),
            EventBatchAppendEntry::from_raw("audit.recorded", json!({"id": 1})),
        ])
        .expect("mixed batch succeeds");
    let commit = mixed.commit().expect("valid entries committed");
    assert_eq!(mixed.items().len(), 3);
    assert_eq!(mixed.items()[0].sequence(), Some(EventSequence::new(0)));
    assert_eq!(mixed.items()[0].commit_version(), Some(commit.version()));
    assert!(mixed.items()[1].sequence().is_none());
    assert!(mixed.items()[1]
        .error_message()
        .expect("validation error recorded")
        .contains("event type"));
    assert_eq!(
        mixed.items()[1]
            .error_status()
            .expect("validation error status")
            .code(),
        "invalid_argument.engine.event_type"
    );
    assert_eq!(mixed.items()[2].sequence(), Some(EventSequence::new(1)));
    assert_eq!(events.len().expect("mixed len succeeds").count(), 2);

    let first = events
        .get(EventSequence::new(0))
        .expect("first read succeeds")
        .expect("first event exists");
    let second = events
        .get(EventSequence::new(1))
        .expect("second read succeeds")
        .expect("second event exists");
    assert_eq!(second.previous_hash(), first.hash());
    assert!(first.timestamp() <= second.timestamp());
    assert!(events.verify_chain().expect("verify succeeds").is_valid());
}

fn exercise_event_range_edge_cases(database: &mut Database) {
    append_contract_events(database);
    let mut events = event_service(database, "default", "default");
    assert_event_missing_and_type_edges(&mut events);
    assert_event_sequence_range_edges(&mut events);
    assert_event_timestamp_and_list_edges(&mut events);
}

fn assert_event_missing_and_type_edges(events: &mut EventService<'_>) {
    assert!(events
        .get(EventSequence::new(99))
        .expect("missing read succeeds")
        .is_none());
    assert!(!events
        .exists(EventSequence::new(99))
        .expect("missing exists succeeds"));
    assert!(events
        .get_by_type(&event_type("missing"), None, None)
        .expect("missing type query succeeds")
        .is_empty());
    assert!(events
        .get_by_type(&event_type("user.created"), None, Some(0))
        .expect("zero limit type query succeeds")
        .is_empty());
}

fn assert_event_sequence_range_edges(events: &mut EventService<'_>) {
    assert_empty_range(events.range(
        EventSequence::new(2),
        Some(EventSequence::new(2)),
        None,
        EventRangeDirection::Forward,
        None,
    ));
    assert_empty_range(events.range(
        EventSequence::new(3),
        Some(EventSequence::new(2)),
        None,
        EventRangeDirection::Forward,
        None,
    ));
    assert_empty_range(events.range(
        EventSequence::new(0),
        Some(EventSequence::new(4)),
        Some(0),
        EventRangeDirection::Forward,
        None,
    ));

    assert_eq!(
        events
            .range(
                EventSequence::new(0),
                Some(EventSequence::new(4)),
                None,
                EventRangeDirection::Forward,
                Some(&event_type("user.created")),
            )
            .expect("typed range succeeds")
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
    assert_eq!(
        events
            .range(
                EventSequence::new(2),
                Some(EventSequence::new(100)),
                None,
                EventRangeDirection::Forward,
                None,
            )
            .expect("clamped range succeeds")
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
}

fn assert_event_timestamp_and_list_edges(events: &mut EventService<'_>) {
    let third = events
        .get(EventSequence::new(2))
        .expect("third read succeeds")
        .expect("third event exists");
    assert_eq!(
        events
            .range_by_time(
                third.timestamp(),
                Some(third.timestamp()),
                None,
                EventRangeDirection::Forward,
                None,
            )
            .expect("zero-width time range succeeds")
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        // #2695: a zero-width `[ts, ts)` window is empty under the half-open end.
        Vec::<u64>::new()
    );
    // #3655: a non-degenerate window no event occupies. Event timestamps are
    // wall-clock, so a fixed offset from one event can land on the next one;
    // derive the window from the observed log instead — strictly past the
    // newest event's timestamp, where nothing can be.
    let newest_micros = events
        .list(None, None, None)
        .expect("full list succeeds")
        .iter()
        .map(|event| event.timestamp().as_micros())
        .max()
        .expect("contract events exist");
    assert!(events
        .range_by_time(
            Timestamp::from_micros(newest_micros.saturating_add(1)),
            Some(Timestamp::from_micros(newest_micros.saturating_add(2))),
            None,
            EventRangeDirection::Forward,
            None,
        )
        .expect("empty time range succeeds")
        .events()
        .is_empty());
    assert!(events
        .list(None, Some(0), None)
        .expect("zero limit list succeeds")
        .is_empty());
    let first_page = events
        .list_page(None, None, Some(2), None)
        .expect("first event list page succeeds");
    assert_eq!(
        first_page
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert!(first_page.has_more());
    assert_eq!(first_page.cursor().map(EventSequence::as_u64), Some(1));

    let second_page = events
        .list_page(None, first_page.cursor(), Some(2), None)
        .expect("second event list page succeeds");
    assert_eq!(
        second_page
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert!(!second_page.has_more());
    assert_eq!(second_page.cursor(), None);

    assert_eq!(
        events
            .list_page(
                Some(&event_type("user.created")),
                Some(EventSequence::new(0)),
                Some(10),
                None
            )
            .expect("typed event list page succeeds")
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![2]
    );
}

fn exercise_event_contract(database: &mut Database) {
    append_contract_events(database);
    let reads = assert_latest_event_reads(database);
    assert_event_ranges_and_lists(database, &reads);
    assert_event_history_and_chain(database);
}

struct EventReadFacts {
    first_event: Timestamp,
    third_event: Timestamp,
}

struct EventHistoryFacts {
    first: Timestamp,
    second: Timestamp,
    third: Timestamp,
}

fn append_contract_events(database: &mut Database) {
    let mut events = event_service(database, "default", "default");
    assert_eq!(events.len().expect("empty len succeeds").count(), 0);
    assert!(events
        .get(EventSequence::new(0))
        .expect("missing read succeeds")
        .is_none());
    assert!(!events
        .exists(EventSequence::new(0))
        .expect("missing exists succeeds"));

    let _ = events
        .append(event_type("user.created"), payload(json!({"id": 1})))
        .expect("first append succeeds")
        .commit();
    let _ = events
        .append(
            event_type("user.updated"),
            payload(json!({"id": 1, "name": "Ada"})),
        )
        .expect("second append succeeds")
        .commit();
    let batch = events
        .batch_append([
            batch_entry("user.created", json!({"id": 2})),
            batch_entry("audit.recorded", json!({"ok": true})),
        ])
        .expect("batch append succeeds");
    assert_eq!(batch.items().len(), 2);
    assert_eq!(
        batch.items()[0]
            .sequence()
            .expect("first batch sequence")
            .as_u64(),
        2
    );
    batch.items()[0]
        .commit_timestamp()
        .expect("batch timestamp");
}

fn assert_latest_event_reads(database: &mut Database) -> EventReadFacts {
    let mut events = event_service(database, "default", "default");
    assert_eq!(events.len().expect("len succeeds").count(), 4);
    assert!(events
        .exists(EventSequence::new(3))
        .expect("exists succeeds"));
    let first_event = events
        .get(EventSequence::new(0))
        .expect("get succeeds")
        .expect("event exists");
    let first_event_ts = first_event.timestamp();
    assert_eq!(first_event.event_type().as_str(), "user.created");
    assert_eq!(first_event.payload().as_inner(), &json!({"id": 1}));
    let second_event = events
        .get(EventSequence::new(1))
        .expect("get succeeds")
        .expect("event exists");
    assert_eq!(second_event.previous_hash(), first_event.hash());
    let third_event_ts = events
        .get(EventSequence::new(2))
        .expect("get succeeds")
        .expect("event exists")
        .timestamp();

    assert_eq!(
        events
            .get_by_type(&event_type("user.created"), None, None)
            .expect("type query succeeds")
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
    assert_eq!(
        events
            .get_by_type(
                &event_type("user.created"),
                Some(EventSequence::new(0)),
                Some(1)
            )
            .expect("type query succeeds")
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![2]
    );
    EventReadFacts {
        first_event: first_event_ts,
        third_event: third_event_ts,
    }
}

fn assert_event_ranges_and_lists(database: &mut Database, reads: &EventReadFacts) {
    let mut events = event_service(database, "default", "default");
    assert_event_sequence_ranges(&mut events);
    assert_event_time_ranges(&mut events, reads);
    assert_event_lists(&mut events);
}

fn assert_event_sequence_ranges(events: &mut EventService<'_>) {
    let page = events
        .range(
            EventSequence::new(0),
            Some(EventSequence::new(4)),
            Some(2),
            EventRangeDirection::Forward,
            None,
        )
        .expect("range succeeds");
    assert_eq!(
        page.events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert!(page.has_more());
    assert_eq!(page.cursor().expect("cursor").as_u64(), 1);

    // #2694: reverse is the forward window descending, so a reverse read of the
    // whole log pages the newest events first and walks down.
    let reverse = events
        .range(
            EventSequence::new(0),
            None,
            Some(2),
            EventRangeDirection::Reverse,
            None,
        )
        .expect("reverse range succeeds");
    assert_eq!(
        reverse
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![3, 2]
    );
    assert!(reverse.has_more());
    // Cursor is the last returned sequence (the exclusive upper for the next
    // descending page): [3, 2] resumes at 2 -> next page [1, 0].
    assert_eq!(reverse.cursor().expect("cursor").as_u64(), 2);

    // #2694: a bounded reverse window is `[start_seq, end_seq)` descending.
    let bounded_reverse = events
        .range(
            EventSequence::new(1),
            Some(EventSequence::new(3)),
            None,
            EventRangeDirection::Reverse,
            None,
        )
        .expect("bounded reverse range succeeds");
    assert_eq!(
        bounded_reverse
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![2, 1]
    );
}

fn assert_event_time_ranges(events: &mut EventService<'_>, reads: &EventReadFacts) {
    assert_eq!(
        events
            .range_by_time(
                reads.first_event,
                // #2695: end_ts is exclusive, so include the third event by
                // ending one tick past it.
                Some(Timestamp::from_micros(
                    reads.third_event.as_micros().saturating_add(1),
                )),
                None,
                EventRangeDirection::Forward,
                Some(&event_type("user.created")),
            )
            .expect("time range succeeds")
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0, 2]
    );

    let reverse_time = events
        .range_by_time(
            Timestamp::from_micros(0),
            None,
            None,
            EventRangeDirection::Reverse,
            None,
        )
        .expect("reverse time range succeeds");
    assert_eq!(
        reverse_time
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![3, 2, 1, 0]
    );
    assert!(reverse_time
        .events()
        .windows(2)
        .all(|events| events[0].timestamp() >= events[1].timestamp()));
}

fn assert_event_lists(events: &mut EventService<'_>) {
    assert_eq!(
        events
            .list_types()
            .expect("list types succeeds")
            .event_types()
            .iter()
            .map(EventType::as_str)
            .collect::<Vec<_>>(),
        vec!["audit.recorded", "user.created", "user.updated"]
    );
    assert_eq!(
        events
            .list(Some(&event_type("user.created")), Some(1), None)
            .expect("list succeeds")
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0]
    );
}

fn assert_event_history_and_chain(database: &mut Database) {
    let facts = assert_event_timestamp_boundaries(database);
    assert_event_historical_type_filters(database, &facts);
    assert_event_historical_type_lists(database, &facts);
    assert_event_historical_lists(database, &facts);
    let mut events = event_service(database, "default", "default");
    assert!(events
        .verify_chain()
        .expect("chain verify succeeds")
        .is_valid());
}

fn assert_event_timestamp_boundaries(database: &mut Database) -> EventHistoryFacts {
    let mut events = event_service(database, "default", "default");
    // Event `as_of` reads select by the branch commit timeline — the same
    // timestamp domain as KV/JSON/vector `*_at` reads — not by the event's own
    // occurrence timestamp (temporal-context contract, Binding Decisions
    // 1/2/6; occurrence time belongs to range_by_time).
    let first_commit_ts = events
        .get(EventSequence::new(0))
        .expect("latest read succeeds")
        .expect("first event exists")
        .commit_timestamp();
    let second_commit_ts = events
        .get(EventSequence::new(1))
        .expect("latest read succeeds")
        .expect("second event exists")
        .commit_timestamp();
    let third_commit_ts = events
        .get(EventSequence::new(2))
        .expect("latest read succeeds")
        .expect("third event exists")
        .commit_timestamp();
    let before_first = Timestamp::from_micros(first_commit_ts.as_micros().saturating_sub(1));
    assert_eq!(
        events
            .len_at(before_first)
            .expect("len_at before first")
            .count(),
        0
    );
    assert!(events
        .get_at(EventSequence::new(0), before_first)
        .expect("historical read succeeds")
        .is_none());
    assert!(events
        .get_at(EventSequence::new(0), first_commit_ts)
        .expect("historical read succeeds")
        .is_some());
    assert_eq!(
        events
            .len_at(first_commit_ts)
            .expect("len_at first")
            .count(),
        1
    );
    assert_eq!(
        events
            .len_at(second_commit_ts)
            .expect("len_at second")
            .count(),
        2
    );
    assert!(events
        .get_at(EventSequence::new(2), second_commit_ts)
        .expect("historical read succeeds")
        .is_none());
    assert!(events
        .get_at(EventSequence::new(2), third_commit_ts)
        .expect("historical read succeeds")
        .is_some());
    // Out-of-range temporal reads are diagnostics, not absence or clamping
    // (F7/F8), matching the KV boundary contract.
    assert_eq!(
        events
            .get_at(EventSequence::new(0), Timestamp::EPOCH)
            .expect_err("before-history read is a diagnostic")
            .code(),
        "history_unavailable.engine.before_first_commit"
    );
    assert_eq!(
        events
            .get_at(EventSequence::new(0), Timestamp::MAX)
            .expect_err("after-latest read is a diagnostic")
            .code(),
        "history_unavailable.engine.after_latest_commit"
    );
    assert_eq!(
        events
            .len_at(Timestamp::MAX)
            .expect_err("after-latest len is a diagnostic")
            .code(),
        "history_unavailable.engine.after_latest_commit"
    );
    EventHistoryFacts {
        first: first_commit_ts,
        second: second_commit_ts,
        third: third_commit_ts,
    }
}

fn assert_event_historical_type_filters(database: &mut Database, facts: &EventHistoryFacts) {
    let mut events = event_service(database, "default", "default");
    assert_eq!(
        events
            .get_by_type_at(&event_type("user.created"), facts.second, None, None)
            .expect("historical type query succeeds")
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0]
    );
    assert_eq!(
        events
            .get_by_type_at(&event_type("user.created"), facts.third, None, None)
            .expect("historical type query succeeds")
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
}

fn assert_event_historical_type_lists(database: &mut Database, facts: &EventHistoryFacts) {
    let mut events = event_service(database, "default", "default");
    assert_eq!(
        events
            .list_types_at(facts.first)
            .expect("historical type list succeeds")
            .event_types()
            .iter()
            .map(EventType::as_str)
            .collect::<Vec<_>>(),
        vec!["user.created"]
    );
    assert_eq!(
        events
            .list_types_at(facts.second)
            .expect("historical type list succeeds")
            .event_types()
            .iter()
            .map(EventType::as_str)
            .collect::<Vec<_>>(),
        vec!["user.created", "user.updated"]
    );
}

fn assert_event_historical_lists(database: &mut Database, facts: &EventHistoryFacts) {
    let mut events = event_service(database, "default", "default");
    assert_eq!(
        events
            .list(Some(&event_type("user.created")), None, Some(facts.second))
            .expect("historical list succeeds")
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>(),
        vec![0]
    );
}

fn append_and_read_branch_event(
    database: &mut Database,
    branch_name: &str,
    event_type_name: &str,
) -> String {
    let mut events = event_service(database, branch_name, "default");
    let appended = events
        .append(
            event_type(event_type_name),
            payload(json!({"branch": branch_name})),
        )
        .expect("branch append succeeds");
    assert_eq!(appended.sequence().as_u64(), 1);
    assert_eq!(events.len().expect("branch len succeeds").count(), 2);
    events
        .get(EventSequence::new(1))
        .expect("branch read succeeds")
        .expect("branch event exists")
        .event_type()
        .as_str()
        .to_owned()
}

fn assert_empty_range(page: strata_engine::EngineResult<EventRangePage>) {
    let page = page.expect("empty range succeeds");
    assert!(page.events().is_empty());
    assert!(!page.has_more());
    assert!(page.cursor().is_none());
}

/// Every page shape equals the log it pages, read back event by event (#3736).
///
/// Pages seek: an untyped page from its cursor, a typed page through the type
/// index, a reverse page in windows back from the end. The reference here
/// uses none of that — it is `get`/`get_at` at every sequence below the log's
/// length — so a seek that starts, stops or filters in the wrong place shows
/// up as a page that differs from it. The log has three types at uneven
/// density, a forced space delete that restarts its sequences over a longer
/// old log, and a commit to read it as of.
#[test]
fn every_event_page_shape_matches_the_log_read_event_by_event() {
    run_database_modes(|database| {
        let (latest, old, then) = seed_restarted_log(database);
        let mut events = event_service(database, "default", "tenant_a");
        check_list_pages(&mut events, &latest, None);
        check_list_pages(&mut events, &old, Some(then));
        check_range_pages(&mut events, &latest);
    });
}

const PAGE_TYPES: [Option<&str>; 5] = [None, Some("a"), Some("b"), Some("c"), Some("absent")];
const PAGE_LIMITS: [Option<usize>; 6] = [None, Some(1), Some(2), Some(3), Some(7), Some(100)];

/// A log of 23 events in three types at uneven density, forced-deleted and
/// restarted with 11 events typed one step off: the latest log and the old
/// one read back event by event, and the commit that ended the old one.
fn seed_restarted_log(
    database: &mut Database,
) -> (
    Vec<EventVersionedRecord>,
    Vec<EventVersionedRecord>,
    Timestamp,
) {
    let kind = |index: u64| match index % 5 {
        0 | 3 => "a",
        1 => "b",
        _ => "c",
    };
    let mut then = None;
    {
        let mut events = event_service(database, "default", "tenant_a");
        for index in 0..23 {
            let appended = events
                .append(event_type(kind(index)), payload(json!({"old": index})))
                .expect("old append succeeds");
            then = Some(appended.commit().timestamp());
        }
    }
    let then = then.expect("the old log has events");
    database
        .spaces(branch("default"))
        .expect("space service opens")
        .delete(&space("tenant_a"), true)
        .expect("forced space delete succeeds");
    let mut events = event_service(database, "default", "tenant_a");
    for index in 0..11 {
        events
            .append(event_type(kind(index + 1)), payload(json!({"new": index})))
            .expect("new append succeeds");
    }
    let latest = (0..11)
        .map(|sequence| {
            events
                .get(EventSequence::new(sequence))
                .expect("point read")
                .expect("the new log is dense")
        })
        .collect();
    let old = (0..23)
        .map(|sequence| {
            events
                .get_at(EventSequence::new(sequence), then)
                .expect("point read as of")
                .expect("the old log is dense")
        })
        .collect();
    (latest, old, then)
}

/// The page a read of `matching` events with `limit` must return.
fn expected_page(
    mut matching: Vec<EventVersionedRecord>,
    limit: Option<usize>,
) -> (Vec<EventVersionedRecord>, bool, Option<EventSequence>) {
    let has_more = limit.is_some_and(|limit| matching.len() > limit);
    if let Some(limit) = limit {
        matching.truncate(limit);
    }
    let cursor = has_more.then(|| matching.last().expect("a page").sequence());
    (matching, has_more, cursor)
}

fn page_parts(page: &EventRangePage) -> (Vec<EventVersionedRecord>, bool, Option<EventSequence>) {
    (page.events().to_vec(), page.has_more(), page.cursor())
}

/// `list_page` — and, for latest reads, `get_by_type` — for every type,
/// cursor and limit, against `log` read as of `as_of`.
fn check_list_pages(
    events: &mut EventService<'_>,
    log: &[EventVersionedRecord],
    as_of: Option<Timestamp>,
) {
    let length = u64::try_from(log.len()).expect("length fits");
    for name in PAGE_TYPES {
        let filter = name.map(event_type);
        let afters = std::iter::once(None)
            .chain((0..=length + 1).map(|after| Some(EventSequence::new(after))));
        for after in afters {
            for limit in PAGE_LIMITS {
                let matching = log
                    .iter()
                    .filter(|event| {
                        filter
                            .as_ref()
                            .is_none_or(|kind| event.event_type() == kind)
                            && after.is_none_or(|after| event.sequence() > after)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                let page = events
                    .list_page(filter.as_ref(), after, limit, as_of)
                    .expect("list page succeeds");
                assert_eq!(
                    page_parts(&page),
                    expected_page(matching.clone(), limit),
                    "list_page(type {name:?}, after {after:?}, limit {limit:?}, as_of {as_of:?})"
                );
                if let (Some(kind), None) = (filter.as_ref(), as_of) {
                    let by_type = events
                        .get_by_type(kind, after, limit)
                        .expect("typed read succeeds");
                    assert_eq!(
                        by_type,
                        expected_page(matching, limit).0,
                        "get_by_type({kind}, after {after:?}, limit {limit:?})"
                    );
                }
            }
        }
    }
}

/// `range` in both directions for every type, window and limit, against the
/// latest log.
fn check_range_pages(events: &mut EventService<'_>, latest: &[EventVersionedRecord]) {
    let length = u64::try_from(latest.len()).expect("length fits");
    let starts = [0, 1, 2, 5, length - 1, length, length + 3];
    let ends = [
        None,
        Some(0),
        Some(1),
        Some(4),
        Some(length - 1),
        Some(length),
        Some(40),
    ];
    for name in PAGE_TYPES {
        let filter = name.map(event_type);
        for (start, end, limit, direction) in starts.into_iter().flat_map(|start| {
            ends.into_iter().flat_map(move |end| {
                PAGE_LIMITS.into_iter().flat_map(move |limit| {
                    [EventRangeDirection::Forward, EventRangeDirection::Reverse]
                        .map(|direction| (start, end, limit, direction))
                })
            })
        }) {
            let mut matching = latest
                .iter()
                .filter(|event| {
                    let sequence = event.sequence().as_u64();
                    sequence >= start
                        && end.is_none_or(|end| sequence < end)
                        && filter
                            .as_ref()
                            .is_none_or(|kind| event.event_type() == kind)
                })
                .cloned()
                .collect::<Vec<_>>();
            if direction == EventRangeDirection::Reverse {
                matching.reverse();
            }
            let page = events
                .range(
                    EventSequence::new(start),
                    end.map(EventSequence::new),
                    limit,
                    direction,
                    filter.as_ref(),
                )
                .expect("range succeeds");
            assert_eq!(
                page_parts(&page),
                expected_page(matching, limit),
                "range({start}..{end:?}, type {name:?}, limit {limit:?}, {direction:?})"
            );
        }
    }
}

fn run_database_modes(exercise: fn(&mut Database)) {
    let mut cache = open_cache_database().expect("cache open succeeds");
    exercise(&mut cache);

    let tempdir = tempfile::tempdir().expect("tempdir");
    let mut durable = open_durable_database(tempdir.path()).expect("durable open succeeds");
    exercise(&mut durable);
}

fn event_service<'a>(
    database: &'a mut Database,
    branch_name: &str,
    space_name: &str,
) -> EventService<'a> {
    database
        .event(branch(branch_name), space(space_name))
        .expect("event service opens")
}

fn event_type(value: &str) -> EventType {
    EventType::new(value).expect("valid event type")
}

fn payload(value: serde_json::Value) -> EventPayload {
    EventPayload::new(value).expect("valid payload")
}

fn batch_entry(event_type: &str, payload: serde_json::Value) -> EventBatchAppendEntry {
    EventBatchAppendEntry::new(self::event_type(event_type), self::payload(payload))
}

/// An appended event must be readable again whatever `f64` its payload carries.
///
/// The hash covers `serde_json::to_vec` of the in-memory payload, and the
/// decoder recomputes it from the value it just parsed — so any `f64` that does
/// not survive a serialize/parse round trip bit-exactly makes a successfully
/// appended row permanently unreadable with `data_loss.engine.event_record`.
/// About one double in ten fails that round trip under `serde_json`'s
/// default (best-effort precision) parser.
#[test]
fn every_float_an_event_accepts_can_be_read_back() {
    run_database_modes(|database| {
        // A deterministic spread of doubles, not a hand-picked pair: two values
        // observed to fail, the boundaries, and a pseudo-random sweep. A fix
        // that special-cases one literal cannot satisfy this.
        let mut values = vec![
            0.5_f64,
            0.0,
            -0.0,
            1.0,
            -1.0,
            0.1,
            1.0 / 3.0,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
            0.999_048_498_585_043_9,
            123_456_789.012_345_67,
        ];
        let mut state = 0x2545_F491_4F6C_DD1D_u64;
        for _ in 0..64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            values.push(f64::from_bits((state >> 12) | 0x3FF0_0000_0000_0000) - 1.0);
        }

        let mut appended = Vec::new();
        {
            let mut events = event_service(database, "default", "default");
            for (index, value) in values.iter().enumerate() {
                let sequence = events
                    .append(
                        event_type("probe"),
                        payload(json!({ "i": index, "v": value })),
                    )
                    .expect("append succeeds")
                    .sequence();
                appended.push((sequence, *value));
            }
        }

        let mut events = event_service(database, "default", "default");
        let mut unreadable = Vec::new();
        for (sequence, value) in &appended {
            match events.get(*sequence) {
                Ok(Some(record)) => {
                    let stored = record
                        .payload()
                        .as_inner()
                        .get("v")
                        .and_then(serde_json::Value::as_f64)
                        .expect("payload carries its float");
                    assert_eq!(
                        stored.to_bits(),
                        value.to_bits(),
                        "event {sequence:?} read back a different double"
                    );
                }
                Ok(None) => unreadable.push((*value, "row vanished".to_owned())),
                Err(error) => unreadable.push((*value, error.code().to_owned())),
            }
        }

        assert!(
            unreadable.is_empty(),
            "{} of {} appended events are unreadable: {unreadable:?}",
            unreadable.len(),
            appended.len()
        );
    });
}
