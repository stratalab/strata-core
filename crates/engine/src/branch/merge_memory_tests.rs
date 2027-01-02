//! A merge holds a page of each side, not the space (#3904).
//!
//! Promotion and its preview compare every row of each promotable space on
//! three sides — the branch point, the source and the target — and promotion
//! asks whether a space the source deleted still holds target rows. Each of
//! those reads used to pull its whole prefix in one scan and keep it, so a
//! one-key change on a large fork peaked at several times the database. These
//! tests pin the most rows any one scan hands the engine during a merge to
//! the merge's page, whatever the space holds; the outcome the merge reports
//! is pinned beside it.
//!
//! They live in the crate, not under `tests/`, so the scan counter is built
//! under default features: the mutation lane compiles and runs them.

use serde_json::json;

use super::preview::MERGE_SCAN_PAGE;
use crate::{
    BranchName, BranchStateSelector, CacheOpenOptions, ComparedCapability, ConflictKind, Database,
    EventPayload, EventType, GraphName, KvKey, KvValue, ProductSpace, PromotionStrategy,
    VectorCollectionName, VectorConfig, VectorDistanceMetric, VectorEmbedding, VectorKey,
};

/// Far more rows than one page, so a whole-prefix scan cannot pass.
const ROWS: usize = 3 * MERGE_SCAN_PAGE;

fn branch(name: &str) -> BranchName {
    BranchName::new(name).expect("valid branch name")
}

fn space(name: &str) -> ProductSpace {
    ProductSpace::new(name).expect("valid product space")
}

fn key(index: usize) -> KvKey {
    KvKey::new(format!("k{index:05}")).expect("valid key")
}

fn open_cache_database() -> Database {
    Database::open_cache(CacheOpenOptions::new())
        .expect("cache open succeeds")
        .into_database()
}

fn fork_feature(database: &mut Database) {
    database
        .branches()
        .expect("branch service opens")
        .fork_current(&branch("default"), branch("feature"))
        .expect("fork succeeds");
}

fn page() -> u64 {
    u64::try_from(MERGE_SCAN_PAGE).expect("page fits")
}

#[test]
fn a_merge_and_its_preview_read_each_side_a_page_at_a_time() {
    let mut database = open_cache_database();
    {
        let mut kv = database
            .kv(branch("default"), space("default"))
            .expect("KV opens");
        for index in 0..ROWS {
            kv.put(key(index), KvValue::new(b"base".to_vec()))
                .expect("base put");
        }
    }
    fork_feature(&mut database);
    database
        .kv(branch("feature"), space("default"))
        .expect("KV opens")
        .put(key(1_500), KvValue::new(b"feature".to_vec()))
        .expect("feature change");
    database
        .kv(branch("default"), space("default"))
        .expect("KV opens")
        .put(key(7), KvValue::new(b"default".to_vec()))
        .expect("default change");

    database.reset_scanned_rows_for_test();
    let preview = database
        .branches()
        .expect("branch service opens")
        .preview(
            &branch("feature"),
            &branch("default"),
            PromotionStrategy::Strict,
        )
        .expect("preview succeeds");
    assert!(
        preview.conflicts().is_empty(),
        "the two changes do not meet"
    );
    assert_eq!(
        database.largest_scan_for_test(),
        page(),
        "the most rows preview pulled in one scan: a merge reads a page"
    );

    database.reset_scanned_rows_for_test();
    let outcome = database
        .branches()
        .expect("branch service opens")
        .promote(
            &branch("feature"),
            &branch("default"),
            PromotionStrategy::Strict,
        )
        .expect("promote succeeds");
    let applied = outcome
        .applied()
        .iter()
        .map(|entity| entity.identity().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(applied, [b"k01500".to_vec()], "the one source change lands");
    assert_eq!(
        database.largest_scan_for_test(),
        page(),
        "the most rows promote pulled in one scan: a merge reads a page"
    );
}

/// Identities on and around page boundaries, on one side or both, meet
/// their own states on every side: the three sides page independently, and
/// a side that holds fewer keys pages differently from the others.
#[test]
fn a_merge_pairs_each_identity_across_page_boundaries() {
    let page = MERGE_SCAN_PAGE;
    let put = |database: &mut Database, on: &str, index: usize, value: &str| {
        database
            .kv(branch(on), space("default"))
            .expect("KV opens")
            .put(key(index), KvValue::new(value.as_bytes().to_vec()))
            .expect("put");
    };
    let delete = |database: &mut Database, on: &str, index: usize| {
        database
            .kv(branch(on), space("default"))
            .expect("KV opens")
            .delete(key(index))
            .expect("delete");
    };
    let mut database = open_cache_database();
    // Every other key, so the two sides' additions interleave the base.
    for index in (0..ROWS).step_by(2) {
        put(&mut database, "default", index, "base");
    }
    fork_feature(&mut database);
    // The source changes, deletes and adds across the first page boundaries;
    // the target adds keys between them and changes one the source changed.
    for index in [page - 2, page, 2 * page] {
        put(&mut database, "feature", index, "feature");
    }
    delete(&mut database, "feature", page + 2);
    put(&mut database, "feature", page + 1, "feature-added");
    for index in [page - 1, page + 3, 2 * page + 1] {
        put(&mut database, "default", index, "default-added");
    }
    put(&mut database, "default", 2 * page, "default");

    let ids = |indices: &[usize]| {
        indices
            .iter()
            .map(|index| format!("k{index:05}").into_bytes())
            .collect::<Vec<_>>()
    };
    let preview = database
        .branches()
        .expect("branch service opens")
        .preview(
            &branch("feature"),
            &branch("default"),
            PromotionStrategy::Strict,
        )
        .expect("preview succeeds");
    let conflicts = preview
        .conflicts()
        .iter()
        .map(|conflict| conflict.identity().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(
        conflicts,
        ids(&[2 * page]),
        "only the key both sides changed"
    );

    let outcome = database
        .branches()
        .expect("branch service opens")
        .promote(
            &branch("feature"),
            &branch("default"),
            PromotionStrategy::SourceWins,
        )
        .expect("promote succeeds");
    let identities = |entities: &[crate::PromotedEntity]| {
        entities
            .iter()
            .map(|entity| entity.identity().to_vec())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        identities(outcome.applied()),
        ids(&[page - 2, page, page + 1, 2 * page]),
        "every source change and addition lands, in key order"
    );
    assert_eq!(
        identities(outcome.deleted()),
        ids(&[page + 2]),
        "the source's delete lands"
    );
    let mut target = database
        .kv(branch("default"), space("default"))
        .expect("KV opens");
    for index in [page - 1, page + 3, 2 * page + 1] {
        assert!(
            target.get(&key(index)).expect("get").is_some(),
            "the target keeps its own addition k{index:05}"
        );
    }
}

/// A space the source deleted stays registered on the target while the
/// target still holds an event in it. Finding that out takes one live row,
/// not the log.
#[test]
fn a_source_deleted_space_is_kept_on_the_first_live_target_row() {
    let mut database = open_cache_database();
    {
        let mut events = database
            .event(branch("default"), space("tenant"))
            .expect("event service opens");
        for index in 0..ROWS {
            events
                .append(
                    EventType::new("tick").expect("valid type"),
                    EventPayload::new(json!({ "index": index })).expect("valid payload"),
                )
                .expect("append");
        }
    }
    fork_feature(&mut database);
    database
        .spaces(branch("feature"))
        .expect("space service opens")
        .delete(&space("tenant"), true)
        .expect("the fork deletes the space");

    database.reset_scanned_rows_for_test();
    database
        .branches()
        .expect("branch service opens")
        .promote(
            &branch("feature"),
            &branch("default"),
            PromotionStrategy::Strict,
        )
        .expect("promote succeeds");
    assert_eq!(
        database.largest_scan_for_test(),
        page(),
        "the most rows promote pulled in one scan: a merge reads a page"
    );
    assert_eq!(
        database
            .event(branch("default"), space("tenant"))
            .expect("the space is still registered on the target")
            .len()
            .expect("len")
            .count(),
        u64::try_from(ROWS).expect("rows fit"),
        "the target keeps its events"
    );
}

/// Whether `space` is registered on `on`.
fn registered(database: &mut Database, on: &str, name: &str) -> bool {
    database
        .spaces(branch(on))
        .expect("space service opens")
        .list()
        .expect("spaces list")
        .contains(&space(name))
}

/// A space the source deleted stays on the target while the target holds a
/// graph the promotion never carries, however many of the target's graph
/// rows before it are tombstones; with only tombstones there, it goes.
#[test]
fn a_source_deleted_space_is_kept_past_target_tombstones_and_only_for_a_live_row() {
    for keep_a_live_graph in [true, false] {
        let mut database = open_cache_database();
        database
            .kv(branch("default"), space("tenant"))
            .expect("KV opens")
            .put(key(0), KvValue::new(b"base".to_vec()))
            .expect("the space exists at the branch point");
        fork_feature(&mut database);
        database
            .spaces(branch("feature"))
            .expect("space service opens")
            .delete(&space("tenant"), true)
            .expect("the fork deletes the space");
        {
            let mut graphs = database
                .graph(branch("default"), space("tenant"))
                .expect("graph service opens");
            let dropped = GraphName::new("a-dropped").expect("valid graph");
            graphs.create_graph(dropped.clone()).expect("create graph");
            graphs.delete_graph(&dropped, true).expect("delete graph");
            if keep_a_live_graph {
                graphs
                    .create_graph(GraphName::new("b-kept").expect("valid graph"))
                    .expect("create graph");
            }
        }

        database
            .branches()
            .expect("branch service opens")
            .promote(
                &branch("feature"),
                &branch("default"),
                PromotionStrategy::Strict,
            )
            .expect("promote succeeds");
        assert_eq!(
            registered(&mut database, "default", "tenant"),
            keep_a_live_graph,
            "the target keeps the space exactly when a live graph holds it"
        );
    }
}

fn collection() -> VectorCollectionName {
    VectorCollectionName::new("emb").expect("valid collection")
}

fn create_collection(database: &mut Database, on: &str, dimension: usize) {
    database
        .vector(branch(on), space("default"))
        .expect("vector service opens")
        .create_collection(
            collection(),
            VectorConfig::new(dimension, VectorDistanceMetric::Cosine).expect("valid config"),
        )
        .expect("create collection");
}

fn upsert_vectors(
    database: &mut Database,
    on: &str,
    keys: std::ops::Range<usize>,
    dimension: usize,
) {
    let mut vectors = database
        .vector(branch(on), space("default"))
        .expect("vector service opens");
    for index in keys {
        vectors
            .upsert(
                collection(),
                VectorKey::new(format!("v{index:05}")).expect("valid key"),
                VectorEmbedding::new(vec![1.0; dimension]).expect("valid embedding"),
                None,
            )
            .expect("upsert");
    }
}

/// A collection larger than a page, at the branch point.
fn vectors_at_the_branch_point() -> Database {
    let mut database = open_cache_database();
    create_collection(&mut database, "default", 2);
    upsert_vectors(&mut database, "default", 0..ROWS, 2);
    fork_feature(&mut database);
    database
}

/// A source that deleted a collection the target still holds: whether a
/// target vector survives is decided a page of each side at a time.
#[test]
fn a_collection_the_source_deleted_is_planned_a_page_at_a_time() {
    let mut database = vectors_at_the_branch_point();
    database
        .vector(branch("feature"), space("default"))
        .expect("vector service opens")
        .delete_collection(&collection(), true)
        .expect("the fork deletes the collection");

    database.reset_scanned_rows_for_test();
    database
        .branches()
        .expect("branch service opens")
        .promote(
            &branch("feature"),
            &branch("default"),
            PromotionStrategy::Strict,
        )
        .expect("promote succeeds");
    assert_eq!(
        database.largest_scan_for_test(),
        page(),
        "the most rows promote pulled in one scan: a merge reads a page"
    );
    assert!(
        database
            .vector(branch("default"), space("default"))
            .expect("vector service opens")
            .list_collections()
            .expect("collections list")
            .is_empty(),
        "no target vector survives, so the collection goes with them"
    );
}

/// A target that reshaped a collection the source adds to: whether the
/// source carries an old-shape vector is decided a page of each side at a
/// time, and the one addition past the base's last page is found.
#[test]
fn a_reshaped_collection_the_source_adds_to_is_planned_a_page_at_a_time() {
    let incompatible = |database: &mut Database| {
        database
            .branches()
            .expect("branch service opens")
            .preview(
                &branch("feature"),
                &branch("default"),
                PromotionStrategy::Strict,
            )
            .expect("preview succeeds")
            .conflicts()
            .iter()
            .any(|conflict| conflict.kind() == ConflictKind::IncompatibleCollection)
    };
    let mut database = vectors_at_the_branch_point();
    database
        .vector(branch("default"), space("default"))
        .expect("vector service opens")
        .delete_collection(&collection(), true)
        .expect("the target drops the collection");
    create_collection(&mut database, "default", 3);
    assert!(
        !incompatible(&mut database),
        "a source that carries no vector clashes with no reshape"
    );
    upsert_vectors(&mut database, "feature", ROWS..ROWS + 1, 2);

    database.reset_scanned_rows_for_test();
    let preview = database
        .branches()
        .expect("branch service opens")
        .preview(
            &branch("feature"),
            &branch("default"),
            PromotionStrategy::Strict,
        )
        .expect("preview succeeds");
    assert_eq!(
        database.largest_scan_for_test(),
        page(),
        "the most rows preview pulled in one scan: a merge reads a page"
    );
    assert!(
        preview
            .conflicts()
            .iter()
            .any(|conflict| conflict.kind() == ConflictKind::IncompatibleCollection),
        "the source's old-shape vector would land in the reshaped collection"
    );
}

/// A comparison and its summary hold a page of each side too, and the summary
/// counts the entities the comparison lists (#3168).
#[test]
fn a_comparison_and_its_summary_read_each_side_a_page_at_a_time() {
    let mut database = open_cache_database();
    {
        let mut kv = database
            .kv(branch("default"), space("default"))
            .expect("KV opens");
        for index in 0..ROWS {
            kv.put(key(index), KvValue::new(b"base".to_vec()))
                .expect("base put");
        }
    }
    fork_feature(&mut database);
    {
        let mut kv = database
            .kv(branch("feature"), space("default"))
            .expect("KV opens");
        kv.put(key(1_500), KvValue::new(b"feature".to_vec()))
            .expect("modify");
        kv.delete(key(7)).expect("remove");
        kv.put(key(9_999), KvValue::new(b"feature".to_vec()))
            .expect("add");
    }

    database.reset_scanned_rows_for_test();
    let comparison = database
        .branches()
        .expect("branch service opens")
        .compare(
            &branch("default"),
            &branch("feature"),
            BranchStateSelector::Current,
        )
        .expect("compare succeeds");
    assert_eq!(
        database.largest_scan_for_test(),
        page(),
        "the most rows compare pulled in one scan: a comparison reads a page"
    );
    let [kv] = comparison.comparisons() else {
        panic!("one capability differs: {comparison:?}");
    };
    let identities = |entities: &[crate::ComparedEntity]| {
        entities
            .iter()
            .map(|entity| entity.identity().to_vec())
            .collect::<Vec<_>>()
    };
    assert_eq!(identities(kv.added()), [b"k09999".to_vec()]);
    assert_eq!(identities(kv.removed()), [b"k00007".to_vec()]);
    assert_eq!(identities(kv.modified()), [b"k01500".to_vec()]);

    database.reset_scanned_rows_for_test();
    let summary = database
        .branches()
        .expect("branch service opens")
        .compare_summary(
            &branch("default"),
            &branch("feature"),
            BranchStateSelector::Current,
        )
        .expect("summary succeeds");
    assert_eq!(
        database.largest_scan_for_test(),
        page(),
        "the most rows the summary pulled in one scan: a comparison reads a page"
    );
    let [counts] = summary.comparisons() else {
        panic!("one capability differs: {summary:?}");
    };
    assert_eq!(counts.space(), &space("default"));
    assert_eq!(counts.capability(), ComparedCapability::Kv);
    assert_eq!(
        (counts.added(), counts.removed(), counts.modified()),
        (1, 1, 1)
    );
}
