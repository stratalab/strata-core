//! Deleting a fork source while its children live.
//!
//! The durable runtime once refused while a layer-less (copied) fork child
//! depended on the source, because recovery rebuilt the child's rows from it
//! (#2820, #3196: `failed_precondition.engine.branch_has_children`). No fork
//! copies rows and nothing rebuilds a child from its source (#3918), so the
//! refusal and its code are gone: a child references its source's tables,
//! which stay while any branch names them, and the source deletes in a
//! durable database as in a cache one.

mod common;

use strata_engine::{Database, KvKey, KvValue};

use common::{branch, open_cache_database, open_durable_database, space};

/// The storage layer's default depth limit of inherited layers
/// (`DEFAULT_MAX_INHERITED_LAYERS`, storage `branch/config.rs`). A fork whose
/// chain would pass it materializes its source's deepest layer first.
const DEPTH_LIMIT: usize = 15;

fn put(database: &mut Database, name: &str, value: &[u8]) {
    database
        .kv(branch(name), space("default"))
        .expect("kv service")
        .put(
            KvKey::new("row").expect("key"),
            KvValue::new(value.to_vec()),
        )
        .expect("write");
}

fn read(database: &mut Database, name: &str) -> Option<Vec<u8>> {
    database
        .kv(branch(name), space("default"))
        .expect("kv service")
        .get(&KvKey::new("row").expect("key"))
        .expect("read")
        .map(|value| value.as_bytes().to_vec())
}

/// Forks a chain `DEPTH_LIMIT` deep from "parent", each link writing a row
/// (the next fork flushes it into a table of its own, one more layer), then
/// forks "child" from its tip, past the limit. Returns the tip: "child"'s
/// source.
fn seed_a_fork_past_the_depth_limit(database: &mut Database) -> String {
    database
        .branches()
        .expect("branch service")
        .create(branch("parent"))
        .expect("create the chain root");
    put(database, "parent", b"root");
    let mut source = "parent".to_owned();
    for depth in 1..=DEPTH_LIMIT {
        let link = format!("link-{depth:02}");
        database
            .branches()
            .expect("branch service")
            .fork_current(&branch(&source), branch(&link))
            .expect("fork a chain link");
        put(database, &link, link.as_bytes());
        source = link;
    }
    database
        .branches()
        .expect("branch service")
        .fork_current(&branch(&source), branch("child"))
        .expect("fork past the depth limit");
    source
}

fn seed_and_fork(database: &mut Database) {
    // The source must not be the default branch: that has its own refusal, and
    // it would mask the one under test.
    database
        .branches()
        .expect("branch service")
        .create(branch("parent"))
        .expect("create the fork source");

    let version = database
        .kv(branch("parent"), space("default"))
        .expect("kv service")
        .put(
            KvKey::new("row").expect("key"),
            KvValue::new(b"one".to_vec()),
        )
        .expect("seed write")
        .commit()
        .version();
    database
        .kv(branch("parent"), space("default"))
        .expect("kv service")
        .put(
            KvKey::new("row").expect("key"),
            KvValue::new(b"two".to_vec()),
        )
        .expect("second write");

    database
        .branches()
        .expect("branch service")
        .fork_at_version(&branch("parent"), branch("child"), version)
        .expect("historical fork");
}

/// #3917: a fork past the depth limit is a chain over its materialized
/// source, not a copy, so it does not block its source's delete: it keeps
/// reading the rows it forked with, across a reopen too. Before, the delete
/// refused with `failed_precondition.engine.branch_has_children`.
#[test]
fn durable_delete_of_the_source_of_a_fork_past_the_depth_limit_proceeds() {
    let tempdir = tempfile::tempdir().expect("tempdir");
    let mut durable = open_durable_database(tempdir.path()).expect("durable open");
    let source = seed_a_fork_past_the_depth_limit(&mut durable);
    assert_eq!(
        read(&mut durable, "child"),
        Some(source.as_bytes().to_vec())
    );

    durable
        .branches()
        .expect("branch service")
        .delete(&branch(&source))
        .expect("a fork past the depth limit does not block its source's delete");
    assert_eq!(
        read(&mut durable, "child"),
        Some(source.as_bytes().to_vec())
    );
    durable.close().expect("close");

    let mut reopened = open_durable_database(tempdir.path()).expect("reopen");
    assert_eq!(
        read(&mut reopened, "child"),
        Some(source.as_bytes().to_vec())
    );
}

/// Direction control: a copy-on-write child does not block its source's
/// delete, and keeps reading the source's rows, across a reopen too.
#[test]
fn durable_delete_of_the_source_of_a_copy_on_write_child_proceeds() {
    let tempdir = tempfile::tempdir().expect("tempdir");
    let mut durable = open_durable_database(tempdir.path()).expect("durable open");
    seed_and_fork(&mut durable);

    durable
        .branches()
        .expect("branch service")
        .delete(&branch("parent"))
        .expect("a copy-on-write child does not block its source's delete");
    assert_eq!(read(&mut durable, "child"), Some(b"one".to_vec()));
    durable.close().expect("close");

    let mut reopened = open_durable_database(tempdir.path()).expect("reopen");
    assert_eq!(read(&mut reopened, "child"), Some(b"one".to_vec()));
}

/// The cache twin: a fork source deletes while its child lives, and the
/// child keeps reading the rows it forked with.
#[test]
fn cache_delete_of_a_fork_source_is_unrestricted() {
    let mut cache = open_cache_database().expect("cache open");
    seed_and_fork(&mut cache);

    cache
        .branches()
        .expect("branch service")
        .delete(&branch("parent"))
        .expect("cache mode deletes a fork source while its child lives");
    assert_eq!(read(&mut cache, "child"), Some(b"one".to_vec()));
}
