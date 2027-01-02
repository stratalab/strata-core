//! Event pages cost page-sized work (#3736).
//!
//! `list_page` and `range` page by sequence, and a sequence is a position in
//! the key space, so a page is *sought* from its cursor, not sliced out of a
//! whole-log scan; a typed page seeks the type index the same way. These
//! tests pin the rows each page pulls through the persistence scan verbs —
//! exactly, not within a bound: the numbers are what the seek promises, and
//! every extra row is a mutant. They read the same pages from a log and from
//! one four times its size, and the counts must not move. The page contract
//! those reads keep — order, cursor, `has_more`, `as_of`, a forced delete
//! that restarts sequences — is pinned against point reads in
//! `tests/engine_event.rs`.
//!
//! They live in the crate, not under `tests/`, so the scan counter is built
//! under default features: the mutation lane compiles and runs them.

use serde_json::json;
use strata_core::Timestamp;

use crate::{
    BranchName, CacheOpenOptions, Database, EventBatchAppendEntry, EventPayload,
    EventRangeDirection, EventRangePage, EventSequence, EventType, ProductSpace,
};

const LIMIT: usize = 40;

/// A page's rows and the one-row lookahead that decides `has_more`.
const PAGE_ROWS: u64 = LIMIT as u64 + 1;

fn branch() -> BranchName {
    BranchName::new("default").expect("valid branch name")
}

fn space(name: &str) -> ProductSpace {
    ProductSpace::new(name).expect("valid product space")
}

fn event_type(name: &str) -> EventType {
    EventType::new(name).expect("valid event type")
}

fn open_cache_database() -> Database {
    Database::open_cache(CacheOpenOptions::new())
        .expect("cache open succeeds")
        .into_database()
}

/// Appends `names.len()` events to `space`, the n-th of type `names[n]`, in
/// batches; returns each batch's commit timestamp.
fn append(database: &Database, space_name: &str, names: &[&str]) -> Vec<Timestamp> {
    let mut events = database
        .event(branch(), space(space_name))
        .expect("event service opens");
    names
        .chunks(100)
        .map(|batch| {
            let entries = batch.iter().map(|name| {
                EventBatchAppendEntry::new(
                    event_type(name),
                    EventPayload::new(json!({})).expect("valid payload"),
                )
            });
            events
                .batch_append(entries)
                .expect("batch appends")
                .commit()
                .expect("the batch commits")
                .timestamp()
        })
        .collect()
}

/// What one read cost: rows the scan verbs handed the engine, and the point
/// reads and scans it made.
#[derive(Debug, PartialEq, Eq)]
struct Cost {
    rows: u64,
    point_reads: u64,
    scans: u64,
}

/// What `read` cost, and its page.
fn measured(database: &Database, read: impl FnOnce() -> EventRangePage) -> (EventRangePage, Cost) {
    database.reset_scanned_rows_for_test();
    let (reads_before, scans_before, _) = database.persistence_calls_for_test();
    let page = read();
    let (reads_after, scans_after, _) = database.persistence_calls_for_test();
    let cost = Cost {
        rows: database.scanned_rows_for_test(),
        point_reads: reads_after - reads_before,
        scans: scans_after - scans_before,
    };
    (page, cost)
}

/// Every page shape, read from a log of `count` events alternating `light`
/// and `temp`: each one's label, page and scanned rows.
fn page_costs(count: usize) -> Vec<(&'static str, EventRangePage, Cost)> {
    let database = open_cache_database();
    let names = (0..count)
        .map(|index| if index % 2 == 0 { "light" } else { "temp" })
        .collect::<Vec<_>>();
    let commits = append(&database, "default", &names);
    // The log as of its first half: `count / 2` events, still many pages.
    let halfway = commits[commits.len() / 2 - 1];
    let light = event_type("light");
    let light = Some(&light);
    // Far enough from the end that a typed page after it is full too.
    let near_end = Some(EventSequence::new(
        u64::try_from(count).expect("count fits") - 4 * PAGE_ROWS,
    ));
    let events = || database.event(branch(), space("default")).expect("opens");
    let range = |direction, event_type| {
        events()
            .range(
                EventSequence::new(0),
                None,
                Some(LIMIT),
                direction,
                event_type,
            )
            .expect("range")
    };
    let list = |event_type, after, as_of| {
        events()
            .list_page(event_type, after, Some(LIMIT), as_of)
            .expect("list page")
    };
    let mut costs = Vec::new();
    let mut measure = |label, read: &dyn Fn() -> EventRangePage| {
        let (page, cost) = measured(&database, read);
        costs.push((label, page, cost));
    };
    measure("list: first page", &|| list(None, None, None));
    measure("list: page after a cursor near the end", &|| {
        list(None, near_end, None)
    });
    measure("list: typed first page", &|| list(light, None, None));
    measure("list: typed page after a cursor near the end", &|| {
        list(light, near_end, None)
    });
    measure("list: page as of a commit", &|| {
        list(None, None, Some(halfway))
    });
    measure("list: typed page as of a commit", &|| {
        list(light, None, Some(halfway))
    });
    measure("range: forward", &|| {
        range(EventRangeDirection::Forward, None)
    });
    measure("range: typed forward", &|| {
        range(EventRangeDirection::Forward, light)
    });
    measure("range: reverse", &|| {
        range(EventRangeDirection::Reverse, None)
    });
    measure("range: typed reverse", &|| {
        range(EventRangeDirection::Reverse, light)
    });
    costs
}

#[test]
fn an_event_page_scans_exactly_its_rows_and_the_lookahead() {
    // Every page reads the log's length (one point read) and scans its rows
    // and the lookahead in one raw page; a typed page then reads each event
    // the index names — its 40 and the lookahead. A typed reverse page reads
    // windows back from the end, the first a page wide and each twice the
    // last. Half of every window is `light`, and the log ends on a `temp`, so
    // the first window holds 20 `light` rows and the second, twice as wide,
    // 41: 61 index rows in two scans, of which it reads the newest 41 events.
    let expected = |label: &str| {
        let typed = label.contains("typed");
        let (rows, scans) = if label == "range: typed reverse" {
            (61, 2)
        } else {
            (PAGE_ROWS, 1)
        };
        Cost {
            rows,
            point_reads: 1 + if typed { PAGE_ROWS } else { 0 },
            scans,
        }
    };
    let small = page_costs(400);
    let large = page_costs(1_600);
    for ((label, small_page, small_cost), (_, large_page, large_cost)) in small.iter().zip(&large) {
        for page in [small_page, large_page] {
            assert_eq!(page.events().len(), LIMIT, "{label}: the page is full");
            assert!(page.has_more(), "{label}: the log goes on past the page");
        }
        assert_eq!(small_cost, &expected(label), "{label}: cost at 400 events");
        assert_eq!(
            large_cost,
            &expected(label),
            "{label}: cost at 1,600 events"
        );
    }
}

/// A page that starts at the log's end asks storage for nothing past the
/// log's length.
#[test]
fn a_page_past_the_end_of_the_log_scans_nothing() {
    let database = open_cache_database();
    append(&database, "default", &["light"; 10]);
    let light = event_type("light");
    for event_type in [None, Some(&light)] {
        let (page, cost) = measured(&database, || {
            database
                .event(branch(), space("default"))
                .expect("opens")
                .list_page(event_type, Some(EventSequence::new(9)), Some(5), None)
                .expect("a page past the end")
        });
        assert!(page.events().is_empty());
        assert!(!page.has_more());
        assert_eq!(
            cost,
            Cost {
                rows: 0,
                point_reads: 1,
                scans: 0
            },
            "{event_type:?}: only the log's length is read"
        );
    }
}

/// The last page of a log ends short: it holds fewer rows than it asked for,
/// and the one scan that returned them is the last it makes. A typed page
/// that asked for 41 index rows and got 20 is done; asking the index again
/// past them would only find the end.
#[test]
fn a_last_page_that_ends_short_scans_once() {
    let database = open_cache_database();
    let names = (0..100)
        .map(|index| if index % 2 == 0 { "light" } else { "temp" })
        .collect::<Vec<_>>();
    append(&database, "default", &names);
    let light = event_type("light");
    let events = || database.event(branch(), space("default")).expect("opens");
    // After sequence 59: 40 events, 20 of them `light`, all short of the 41
    // rows a 40-event page asks for.
    for (event_type, held) in [(None, 40), (Some(&light), 20)] {
        let typed = event_type.is_some();
        let expected = Cost {
            rows: held,
            point_reads: 1 + if typed { held } else { 0 },
            scans: 1,
        };
        let (page, cost) = measured(&database, || {
            events()
                .list_page(event_type, Some(EventSequence::new(59)), Some(LIMIT), None)
                .expect("the last page")
        });
        assert_eq!(page.events().len() as u64, held, "{event_type:?}: list");
        assert!(!page.has_more(), "{event_type:?}: list ends the log");
        assert_eq!(cost, expected, "{event_type:?}: list costs one scan");
        let (page, cost) = measured(&database, || {
            events()
                .range(
                    EventSequence::new(60),
                    None,
                    Some(LIMIT),
                    EventRangeDirection::Forward,
                    event_type,
                )
                .expect("the last range")
        });
        assert_eq!(page.events().len() as u64, held, "{event_type:?}: range");
        assert!(!page.has_more(), "{event_type:?}: range ends the log");
        assert_eq!(cost, expected, "{event_type:?}: range costs one scan");
    }
}

/// A forced space delete tombstones the old log's index rows, and the new log
/// rewrites only the keys it reuses. A typed page steps over the tombstones
/// in raw pages no larger than what it still wants, so it reads each
/// tombstone once and no live row past its lookahead.
#[test]
fn a_typed_page_reads_past_tombstones_without_reading_past_its_lookahead() {
    let mut database = open_cache_database();
    append(&database, "tenant", &["a"; 30]);
    database
        .spaces(branch())
        .expect("space service opens")
        .delete(&space("tenant"), true)
        .expect("forced space delete succeeds");
    // The new log's `a` events reuse the old log's index keys 10..20; keys
    // 0..10 stay tombstones, and so do 20..30, above the new log's end.
    let mut names = vec!["b"; 10];
    names.extend(["a"; 10]);
    append(&database, "tenant", &names);

    let (page, cost) = measured(&database, || {
        database
            .event(branch(), space("tenant"))
            .expect("opens")
            .list_page(Some(&event_type("a")), None, Some(5), None)
            .expect("typed page")
    });
    let sequences = page
        .events()
        .iter()
        .map(|event| event.sequence().as_u64())
        .collect::<Vec<_>>();
    assert_eq!(sequences, [10, 11, 12, 13, 14]);
    assert!(page.has_more());
    // Six wanted: a raw page of six tombstones (keys 0..6), one of four
    // tombstones and two live rows (6..12), then one of the four still
    // wanted (12..16).
    assert_eq!(cost.rows, 16, "rows scanned for a typed page of five");

    // A last page stops at the new log's end: the old log's tombstones above
    // it (keys 20..30, of the log and of the `a` index) are never read.
    let a = event_type("a");
    for (label, event_type) in [("untyped", None), ("typed", Some(&a))] {
        let (page, cost) = measured(&database, || {
            database
                .event(branch(), space("tenant"))
                .expect("opens")
                .list_page(event_type, Some(EventSequence::new(14)), Some(10), None)
                .expect("last page")
        });
        let sequences = page
            .events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>();
        assert_eq!(sequences, [15, 16, 17, 18, 19], "{label} last page");
        assert!(!page.has_more(), "{label}: the log ends with this page");
        assert_eq!(cost.rows, 5, "{label}: rows scanned for the last page");
    }
}

/// A space delete tombstones a log's events before its index rows, in
/// commits of `DELETE_CHUNK_ROWS` rows. A delete whose second chunk fails —
/// as a crash between chunks would leave it — holds index rows naming events
/// that are gone. A typed read treats those as absent, as the events are, and
/// pages past them to the events still there: the same events an untyped read
/// of that type finds (ARCH-017).
#[test]
fn a_typed_read_of_a_space_delete_part_way_through_pages_past_the_swept_events() {
    let mut database = open_cache_database();
    let names = (0..3_000)
        .map(|index| if index % 2 == 0 { "a" } else { "b" })
        .collect::<Vec<_>>();
    append(&database, "tenant", &names);
    // The delete's commits: its mark, then chunks of events, the log's
    // head and its index rows. The second chunk fails, so events 0..2048
    // are gone and every index row is still there.
    database
        .inject_commit_fault_after_for_test(2, crate::persistence::StorageFaultKind::Unavailable);
    database
        .spaces(branch())
        .expect("space service opens")
        .delete(&space("tenant"), true)
        .expect_err("the second chunk fails");

    let a = event_type("a");
    let sequences = |page: &EventRangePage| {
        page.events()
            .iter()
            .map(|event| event.sequence().as_u64())
            .collect::<Vec<_>>()
    };
    let mut events = database.event(branch(), space("tenant")).expect("opens");
    let untyped = events
        .list_page(None, None, Some(3), None)
        .expect("untyped");
    assert_eq!(
        sequences(&untyped),
        [2048, 2049, 2050],
        "the swept events are gone"
    );

    let typed = events
        .list_page(Some(&a), None, Some(3), None)
        .expect("typed page");
    assert_eq!(sequences(&typed), [2048, 2050, 2052]);
    assert!(typed.has_more());
    let forward = events
        .range(
            EventSequence::new(2040),
            None,
            Some(3),
            EventRangeDirection::Forward,
            Some(&a),
        )
        .expect("typed forward range");
    assert_eq!(sequences(&forward), [2048, 2050, 2052]);
    let reverse = events
        .range(
            EventSequence::new(0),
            Some(EventSequence::new(2060)),
            Some(10),
            EventRangeDirection::Reverse,
            Some(&a),
        )
        .expect("typed reverse range");
    assert_eq!(sequences(&reverse), [2058, 2056, 2054, 2052, 2050, 2048]);
    assert!(!reverse.has_more(), "nothing older survives");
    assert_eq!(
        events.get_by_type(&a, None, None).expect("every `a`").len(),
        476,
        "the `a` events from 2048 on"
    );
}
