//! A read operation made of several storage reads answers from one snapshot
//! (#3782, #3759, #3783).
//!
//! A paged scan goes back to storage whenever a raw page's tombstones leave
//! the visible page short, and an ordered listing probes once per value.
//! Each test holds such a read at its second scan while a writer commits,
//! then requires the read to answer exactly as the snapshot it began on.
//!
//! The fixture for the paged scans: a live `b`, then 64 deleted keys (a full
//! minimum raw page of tombstones), then live `y` and `z`. A page of two is
//! `[b, y]` before a commit that deletes `b` and `y`, and `[z]` after it. A
//! page that read its first raw scan before the commit and its refill after
//! it is `[b, z]`, which no snapshot ever held.

use std::sync::mpsc;
use std::time::Duration;

use serde_json::json;

use crate::{
    BranchName, CacheOpenOptions, Database, EventBatchAppendEntry, EventPayload, EventType,
    JsonDocumentId, JsonValue, KvKey, KvValue, ProductSpace,
};

/// Deleted keys between `b` and `y`: one full minimum raw page.
const TOMBSTONES: usize = 64;

fn branch() -> BranchName {
    BranchName::new("default").expect("valid branch name")
}

fn space() -> ProductSpace {
    ProductSpace::new("default").expect("valid product space")
}

fn open_cache_database() -> Database {
    Database::open_cache(CacheOpenOptions::new())
        .expect("cache open succeeds")
        .into_database()
}

fn key(name: &str) -> KvKey {
    KvKey::new(name).expect("valid key")
}

fn doc(name: &str) -> JsonDocumentId {
    JsonDocumentId::new(name).expect("valid document id")
}

/// The names the fixture writes, in key order: `b`, the deleted `c000..`,
/// then `y` and `z`.
fn deleted_names() -> Vec<String> {
    (0..TOMBSTONES)
        .map(|index| format!("c{index:03}"))
        .collect()
}

fn seed_kv(database: &Database) {
    let mut kv = database.kv(branch(), space()).expect("KV service opens");
    for name in ["b", "y", "z"]
        .into_iter()
        .map(str::to_owned)
        .chain(deleted_names())
    {
        kv.put(key(&name), KvValue::new(name.as_str()))
            .expect("seed put");
    }
    kv.delete_batch(deleted_names().iter().map(|name| key(name)))
        .expect("seed deletes");
}

fn seed_json(database: &Database) {
    let mut json_service = database
        .json(branch(), space())
        .expect("JSON service opens");
    for name in ["b", "y", "z"]
        .into_iter()
        .map(str::to_owned)
        .chain(deleted_names())
    {
        json_service
            .create(
                doc(&name),
                JsonValue::new(json!({ "name": name })).expect("valid JSON value"),
            )
            .expect("seed create");
    }
    json_service
        .batch_delete(deleted_names().iter().map(|name| doc(name)))
        .expect("seed deletes");
}

/// The persistence call a read is held at: its second of that kind.
#[derive(Clone, Copy)]
enum Pause {
    SecondScan,
    SecondPointRead,
}

/// Runs `read` on its own thread, holds it at `pause` while `commit` runs
/// here, and returns what `read` answered.
fn read_across_a_commit<T: Send>(
    database: &Database,
    pause: Pause,
    read: impl FnOnce() -> T + Send,
    commit: impl FnOnce(),
) -> T {
    let (paused_tx, paused_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let hook = move || {
        paused_tx.send(()).expect("the test waits for the pause");
        resume_rx.recv().expect("the test resumes the read");
    };
    match pause {
        Pause::SecondScan => database.on_scan_for_test(1, hook),
        Pause::SecondPointRead => database.on_point_read_for_test(1, hook),
    }
    std::thread::scope(|scope| {
        let reader = scope.spawn(read);
        paused_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("the read pauses between its reads");
        commit();
        resume_tx.send(()).expect("the read is waiting");
        reader.join().expect("the reader thread")
    })
}

/// The commit every paged-scan test lands mid-read: `b` and `y` go in one
/// commit, so no snapshot holds `b` without `y`.
fn delete_b_and_y_kv(database: &Database) {
    database
        .kv(branch(), space())
        .expect("KV service opens")
        .delete_batch([key("b"), key("y")])
        .expect("the commit lands");
}

fn delete_b_and_y_json(database: &Database) {
    database
        .json(branch(), space())
        .expect("JSON service opens")
        .batch_delete([doc("b"), doc("y")])
        .expect("the commit lands");
}

#[test]
fn test_a_kv_scan_page_answers_from_the_snapshot_it_began_on() {
    let database = open_cache_database();
    seed_kv(&database);
    let page = read_across_a_commit(
        &database,
        Pause::SecondScan,
        || {
            database
                .kv(branch(), space())
                .expect("KV service opens")
                .scan(None, Some(2))
                .expect("the scan reads")
                .iter()
                .map(|row| String::from_utf8_lossy(row.key().as_bytes()).into_owned())
                .collect::<Vec<_>>()
        },
        || delete_b_and_y_kv(&database),
    );
    assert_eq!(page, ["b", "y"], "one snapshot, never [b, z]");
}

#[test]
fn test_a_kv_list_page_answers_from_the_snapshot_it_began_on() {
    let database = open_cache_database();
    seed_kv(&database);
    let page = read_across_a_commit(
        &database,
        Pause::SecondScan,
        || {
            database
                .kv(branch(), space())
                .expect("KV service opens")
                .list_page(None, None, 2)
                .expect("the page reads")
                .keys()
                .iter()
                .map(|key| String::from_utf8_lossy(key.as_bytes()).into_owned())
                .collect::<Vec<_>>()
        },
        || delete_b_and_y_kv(&database),
    );
    assert_eq!(page, ["b", "y"], "one snapshot, never [b, z]");
}

#[test]
fn test_a_json_scan_page_answers_from_the_snapshot_it_began_on() {
    let database = open_cache_database();
    seed_json(&database);
    let page = read_across_a_commit(
        &database,
        Pause::SecondScan,
        || {
            database
                .json(branch(), space())
                .expect("JSON service opens")
                .scan(None, Some(2))
                .expect("the scan reads")
                .iter()
                .map(|row| row.document_id().as_str().to_owned())
                .collect::<Vec<_>>()
        },
        || delete_b_and_y_json(&database),
    );
    assert_eq!(page, ["b", "y"], "one snapshot, never [b, z]");
}

#[test]
fn test_a_json_list_page_answers_from_the_snapshot_it_began_on() {
    let database = open_cache_database();
    seed_json(&database);
    let page = read_across_a_commit(
        &database,
        Pause::SecondScan,
        || {
            database
                .json(branch(), space())
                .expect("JSON service opens")
                .list(None, None, 2)
                .expect("the page reads")
                .document_ids()
                .iter()
                .map(|id| id.as_str().to_owned())
                .collect::<Vec<_>>()
        },
        || delete_b_and_y_json(&database),
    );
    assert_eq!(page, ["b", "y"], "one snapshot, never [b, z]");
}

/// `list_types` probes the type index once per distinct type. A log of `m`
/// events gains `a` and `z` in one commit while the listing is between its
/// probes: the listing answers `{m}` or `{a, m, z}`, never `{m, z}`.
#[test]
fn test_event_types_answer_from_the_snapshot_the_listing_began_on() {
    let database = open_cache_database();
    let event = |name: &str| {
        EventBatchAppendEntry::new(
            EventType::new(name).expect("valid event type"),
            EventPayload::new(json!({ "type": name })).expect("valid payload"),
        )
    };
    database
        .event(branch(), space())
        .expect("event service opens")
        .batch_append([event("m")])
        .expect("seed append");
    let types = read_across_a_commit(
        &database,
        Pause::SecondScan,
        || {
            database
                .event(branch(), space())
                .expect("event service opens")
                .list_types()
                .expect("the types list")
                .event_types()
                .iter()
                .map(|event_type| event_type.as_str().to_owned())
                .collect::<Vec<_>>()
        },
        || {
            database
                .event(branch(), space())
                .expect("event service opens")
                .batch_append([event("a"), event("z")])
                .expect("the commit lands");
        },
    );
    assert_eq!(types, ["m"], "one snapshot, never [m, z]");
}

/// `batch_exists` reads every key from one snapshot, as `batch_get` does
/// (#3757): held between its first and second key while one commit deletes
/// both, it answers `[true, true]`, never `[true, false]`.
#[test]
fn test_a_kv_batch_exists_answers_every_key_from_one_snapshot() {
    let database = open_cache_database();
    seed_kv(&database);
    let exists = read_across_a_commit(
        &database,
        Pause::SecondPointRead,
        || {
            database
                .kv(branch(), space())
                .expect("KV service opens")
                .batch_exists(&[key("b"), key("y")])
                .expect("the batch reads")
        },
        || delete_b_and_y_kv(&database),
    );
    assert_eq!(exists, [true, true], "one snapshot, never [true, false]");
}

#[test]
fn test_a_json_batch_exists_answers_every_document_from_one_snapshot() {
    let database = open_cache_database();
    seed_json(&database);
    let exists = read_across_a_commit(
        &database,
        Pause::SecondPointRead,
        || {
            database
                .json(branch(), space())
                .expect("JSON service opens")
                .batch_exists(&[doc("b"), doc("y")])
                .expect("the batch reads")
        },
        || delete_b_and_y_json(&database),
    );
    assert_eq!(exists, [true, true], "one snapshot, never [true, false]");
}
