//! Read paths C2 moved onto `RowReads` (#3782), held to their answers under
//! default features, where the mutation lane runs: their other tests are
//! `testkit`-gated integration tests.

use serde_json::json;

use crate::{
    BranchName, CacheOpenOptions, Database, GraphName, GraphNodeData, GraphNodeId, JsonDocumentId,
    JsonIndexName, JsonIndexType, JsonValue, ProductSpace,
};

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

/// `sample_nodes` reports the live node total and takes an even stride over
/// the nodes in id order.
#[test]
fn test_sample_nodes_reports_the_total_and_an_even_stride_of_the_nodes() {
    let database = open_cache_database();
    let graph = GraphName::new("g").expect("valid graph name");
    let mut service = database
        .graph(branch(), space())
        .expect("graph service opens");
    service.create_graph(graph.clone()).expect("graph created");
    for id in ["n0", "n1", "n2", "n3"] {
        service
            .upsert_node(
                &graph,
                GraphNodeId::new(id).expect("valid node id"),
                GraphNodeData::default(),
            )
            .expect("node written");
    }

    let (total, sample) = service.sample_nodes(&graph, 2).expect("the sample reads");

    assert_eq!(total, 4, "the live node total");
    let ids = sample
        .iter()
        .map(|node| node.node_id().as_str().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["n0", "n2"], "every second node in id order");
}

/// A new JSON index is backfilled from the documents already stored: one
/// entry for each document that has the indexed field.
#[test]
fn test_a_new_json_index_is_backfilled_from_the_stored_documents() {
    let mut database = open_cache_database();
    let index = JsonIndexName::new("by_a").expect("valid index name");
    {
        let mut service = database
            .json(branch(), space())
            .expect("JSON service opens");
        for (id, document) in [
            ("p", json!({ "a": 1 })),
            ("q", json!({ "a": 2 })),
            ("r", json!({ "b": 3 })),
        ] {
            service
                .create(
                    JsonDocumentId::new(id).expect("valid document id"),
                    JsonValue::new(document).expect("valid JSON value"),
                )
                .expect("document created");
        }
        service
            .create_index(
                index.clone(),
                "$.a".parse().expect("valid JSON path"),
                JsonIndexType::Numeric,
            )
            .expect("index created");
    }

    assert_eq!(
        database
            .json_index_entry_count_for_test(&branch(), &space(), &index)
            .expect("the entries count"),
        2,
        "the two documents with `a` are indexed, the one without is not"
    );
}
