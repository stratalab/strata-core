//! Canonical registry of engine error codes.
//!
//! Every engine error code is listed here exactly once, grouped by its stable
//! [`EngineErrorClass`]. This is the single source of truth that keeps codes
//! from drifting: every `EngineError` resolves its row here (`registry_row`),
//! a debug assertion rejects an unregistered code, and the tests below prove
//! the registry stays complete and free of dead entries.

use super::{CommitOutcomeStatus, EngineErrorClass, ErrorClass, RetryPolicy};

/// Public metadata for one stable error code.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ErrorCodeRegistryEntry {
    /// Stable public code.
    pub code: &'static str,
    /// Public class exposed at command and SDK boundaries.
    pub class: ErrorClass,
    /// Reviewed retry policy for this code.
    pub retry_policy: RetryPolicy,
    /// Reviewed commit outcome for failures with this code.
    pub commit_outcome: CommitOutcomeStatus,
    /// Stable user-facing message template for generated docs and SDKs.
    pub message_template: &'static str,
    /// Actionable suggested fix shown to users.
    pub suggested_fix: &'static str,
    /// Stable docs slug. The public docs URL appends this slug as an anchor on
    /// the registry page.
    pub docs_slug: &'static str,
    /// Versioned schema identifier for details attached to this error.
    pub details_schema: &'static str,
}

/// What the registry says about one code: its message template and remedy.
///
/// Every row declares it (#3223). The text used to be derived from the code's
/// spelling — `code.contains(".kv_")` and so on — so a new code got guidance
/// by accident: right when its name happened to contain a keyword, the class's
/// generic sentence when it did not. 30 codes landed on the generic text that
/// way, among them `conflict.engine.promotion`, whose hint told a caller to
/// reload and retry a merge that no reload changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CodeText {
    /// The code's own message and remedy.
    Own {
        message: &'static str,
        fix: &'static str,
    },
    /// Deliberately the class's message and remedy. Only for the
    /// storage-boundary codes (`*.engine.persistence`, `data_loss.*`,
    /// `internal.*`), whose per-instance message carries the detail.
    ClassGeneric,
}

const fn own(message: &'static str, fix: &'static str) -> CodeText {
    CodeText::Own { message, fix }
}

const GENERIC: CodeText = CodeText::ClassGeneric;

// Texts several codes share; each row names the one it uses.
const GRAPH_INPUT: CodeText = own(
    "The graph request is invalid.",
    "Use valid graph, node, edge, and binding identifiers and keep graph properties within limits.",
);
const VECTOR_INPUT: CodeText = own(
    "The vector request is invalid.",
    "Use the collection dimension, valid vector keys, and metadata/filter values supported by the collection.",
);
const VECTOR_ARTIFACT: CodeText = own(
    "The vector index artifact or manifest cannot be used.",
    "Rebuild vector index artifacts or fall back to exact search before retrying indexed queries.",
);
const EVENT_INPUT: CodeText = own(
    "The event request is invalid.",
    "Use a valid event type, payload, and metadata within the documented event limits.",
);
const JSON_DOCUMENT_INPUT: CodeText = own(
    "The JSON document request is invalid.",
    "Use a valid JSON document id and a JSON value within the configured size and depth limits.",
);
const SPACE_OPERATION: CodeText = own(
    "The requested space operation cannot be completed.",
    "Use an existing non-reserved space, or delete/move contained data before deleting the space.",
);
const JSON_PATH: CodeText = own(
    "The JSON path is invalid or cannot be applied to the selected value.",
    "Use a valid JSON path that points to an existing value of the expected type.",
);
const JSON_INDEX_INPUT: CodeText = own(
    "The JSON index request is invalid.",
    "Use a non-reserved JSON index name and definition compatible with the indexed field.",
);
const BRANCH_NAME: CodeText = own(
    "The branch name is invalid.",
    "Use a non-empty branch name that does not use reserved prefixes or invalid characters.",
);
const KV_INPUT: CodeText = own(
    "The KV request is invalid.",
    "Use non-empty KV keys and keep batch structure within the documented limits.",
);
const CONTROL_RECORD: CodeText = own(
    "The database layout is incompatible with this runtime.",
    "Open the database with the Strata version that wrote it, or a newer one; this version cannot read that record.",
);

/// One class and the codes that map to it, each with its text.
struct CodeGroup {
    class: EngineErrorClass,
    codes: &'static [(&'static str, CodeText)],
}

const INVALID_INPUT_CODES: &[(&str, CodeText)] = &[
    (
        "invalid_argument.engine.branch_catalog",
        own(
            "The branch catalog has more entries than it can record.",
            "Delete branches you no longer need; the catalog records at most 65,535 branch names.",
        ),
    ),
    (
        "invalid_argument.engine.branch_delete",
        own(
            "This branch cannot be deleted.",
            "Neither the default branch nor the last active branch can be deleted; delete a different branch.",
        ),
    ),
    ("invalid_argument.engine.branch_name", BRANCH_NAME),
    ("invalid_argument.engine.branch_name_reserved", BRANCH_NAME),
    (
        "invalid_argument.engine.branch_point",
        own(
            "The two branches have no branch point, so one cannot be previewed or merged into the other.",
            "Preview and merge work between a branch and its direct parent or child; `branch diff` compares any two branches. To get a branch you can merge back, use `branch fork <source> <name>`: `branch create` makes an unrelated root branch.",
        ),
    ),
    (
        "invalid_argument.engine.config_key",
        own(
            "The config key is empty.",
            "Name a config key, such as `default_branch` or `durable`.",
        ),
    ),
    ("invalid_argument.engine.event_batch", EVENT_INPUT),
    ("invalid_argument.engine.event_payload", EVENT_INPUT),
    ("invalid_argument.engine.event_payload_too_large", EVENT_INPUT),
    ("invalid_argument.engine.event_record", EVENT_INPUT),
    ("invalid_argument.engine.event_type", EVENT_INPUT),
    ("invalid_argument.engine.graph_binding", GRAPH_INPUT),
    ("invalid_argument.engine.graph_cursor", GRAPH_INPUT),
    ("invalid_argument.engine.graph_edge_endpoint", GRAPH_INPUT),
    ("invalid_argument.engine.graph_edge_type", GRAPH_INPUT),
    ("invalid_argument.engine.graph_edge_type_reserved", GRAPH_INPUT),
    ("invalid_argument.engine.graph_edge_weight", GRAPH_INPUT),
    ("invalid_argument.engine.graph_name", GRAPH_INPUT),
    ("invalid_argument.engine.graph_name_reserved", GRAPH_INPUT),
    ("invalid_argument.engine.graph_node_id", GRAPH_INPUT),
    ("invalid_argument.engine.graph_pagerank_options", GRAPH_INPUT),
    ("invalid_argument.engine.graph_personalization", GRAPH_INPUT),
    ("invalid_argument.engine.graph_properties", GRAPH_INPUT),
    ("invalid_argument.engine.graph_properties_too_large", GRAPH_INPUT),
    ("invalid_argument.engine.graph_property_name", GRAPH_INPUT),
    ("invalid_argument.engine.graph_type_hint", GRAPH_INPUT),
    ("invalid_argument.engine.graph_type_name", GRAPH_INPUT),
    ("invalid_argument.engine.graph_type_name_reserved", GRAPH_INPUT),
    (
        "invalid_argument.engine.json_array_too_large",
        own(
            "A JSON array in the document is larger than the maximum array size.",
            "Keep each JSON array to at most 1,000,000 elements, or split the data across documents.",
        ),
    ),
    (
        "invalid_argument.engine.json_batch",
        own(
            "The JSON batch is empty.",
            "Include at least one document in the batch.",
        ),
    ),
    (
        "invalid_argument.engine.json_batch_duplicate_document",
        own(
            "The JSON batch contains duplicate document ids.",
            "Remove duplicate document ids from the batch so each document appears once.",
        ),
    ),
    ("invalid_argument.engine.json_document", JSON_DOCUMENT_INPUT),
    ("invalid_argument.engine.json_document_id", JSON_DOCUMENT_INPUT),
    ("invalid_argument.engine.json_document_too_deep", JSON_DOCUMENT_INPUT),
    ("invalid_argument.engine.json_document_too_large", JSON_DOCUMENT_INPUT),
    ("invalid_argument.engine.json_index", JSON_INDEX_INPUT),
    ("invalid_argument.engine.json_index_name", JSON_INDEX_INPUT),
    ("invalid_argument.engine.json_index_name_reserved", JSON_INDEX_INPUT),
    ("invalid_argument.engine.json_path", JSON_PATH),
    ("invalid_argument.engine.json_path_not_found", JSON_PATH),
    ("invalid_argument.engine.json_path_too_long", JSON_PATH),
    ("invalid_argument.engine.json_path_type", JSON_PATH),
    ("invalid_argument.engine.json_value", JSON_DOCUMENT_INPUT),
    ("invalid_argument.engine.kv_batch", KV_INPUT),
    (
        "invalid_argument.engine.kv_batch_duplicate_key",
        own(
            "The KV batch contains duplicate keys.",
            "Remove duplicate keys from the batch so each key appears once.",
        ),
    ),
    ("invalid_argument.engine.kv_key", KV_INPUT),
    ("invalid_argument.engine.persistence", GENERIC),
    ("invalid_argument.engine.product_space", SPACE_OPERATION),
    ("invalid_argument.engine.product_space_reserved", SPACE_OPERATION),
    ("invalid_argument.engine.space_catalog", SPACE_OPERATION),
    ("invalid_argument.engine.space_delete_default", SPACE_OPERATION),
    ("invalid_argument.engine.vector_artifact", VECTOR_ARTIFACT),
    ("invalid_argument.engine.vector_artifact_budget", VECTOR_ARTIFACT),
    ("invalid_argument.engine.vector_batch", VECTOR_INPUT),
    ("invalid_argument.engine.vector_collection", VECTOR_INPUT),
    ("invalid_argument.engine.vector_collection_reserved", VECTOR_INPUT),
    (
        "invalid_argument.engine.embedding_model",
        own(
            "The embedding model id is invalid.",
            "Use a non-empty model id such as `openai:text-embedding-3-small` or `miniLM`.",
        ),
    ),
    ("invalid_argument.engine.vector_dimension", VECTOR_INPUT),
    ("invalid_argument.engine.vector_embedding", VECTOR_INPUT),
    ("invalid_argument.engine.vector_filter", VECTOR_INPUT),
    ("invalid_argument.engine.vector_index_manifest", VECTOR_ARTIFACT),
    ("invalid_argument.engine.vector_key", VECTOR_INPUT),
    ("invalid_argument.engine.vector_metadata", VECTOR_INPUT),
    ("invalid_argument.engine.vector_metadata_field", VECTOR_INPUT),
    ("invalid_argument.engine.vector_metadata_patch", VECTOR_INPUT),
    ("invalid_argument.engine.vector_metadata_too_large", VECTOR_INPUT),
    ("invalid_argument.engine.vector_record", VECTOR_INPUT),
];

const NOT_FOUND_CODES: &[(&str, CodeText)] = &[
    (
        "not_found.engine.branch",
        own(
            "The requested branch was not found.",
            "List branches or use the default branch, then retry with an existing branch name.",
        ),
    ),
    (
        "not_found.engine.graph",
        own(
            "The requested graph was not found.",
            "List graphs, then retry with an existing graph name.",
        ),
    ),
    (
        "not_found.engine.graph_node",
        own(
            "The requested graph node was not found.",
            "List the graph's nodes, then retry with an existing node id.",
        ),
    ),
    (
        "not_found.engine.json_document",
        own(
            "The requested JSON document was not found.",
            "List documents or create the document before reading it.",
        ),
    ),
    ("not_found.engine.persistence", GENERIC),
    (
        "not_found.engine.vector_collection",
        own(
            "The requested vector collection was not found.",
            "List vector collections or create the collection before issuing vector operations.",
        ),
    ),
];

const ALREADY_EXISTS_CODES: &[(&str, CodeText)] = &[
    // Fires only for a storage branch the control plane does not know
    // (`BranchAlreadyExists` is storage's sole `AlreadyExists` variant);
    // retrying cannot help under `Never`, so the remedy is the resource one.
    (
        "already_exists.engine.persistence",
        own(
            "The resource already exists.",
            "Use the existing branch or choose a different branch name.",
        ),
    ),
];

const CONFLICT_CODES: &[(&str, CodeText)] = &[
    (
        "conflict.engine.artifact_import",
        own(
            "The import target branch already holds content.",
            "Import into a new or empty branch; an import never merges into existing content.",
        ),
    ),
    (
        "already_exists.engine.branch",
        own(
            "A branch with this name already exists.",
            "Choose a different branch name or delete the existing branch first.",
        ),
    ),
    (
        "already_exists.engine.graph",
        own(
            "A graph with this name already exists.",
            "Choose a different graph name or delete the existing graph first.",
        ),
    ),
    (
        "already_exists.engine.json_document",
        own(
            "A JSON document already exists at this id.",
            "Update the existing document, or use a different document id.",
        ),
    ),
    (
        "already_exists.engine.json_index",
        own(
            "A JSON index with this name already exists.",
            "Drop the existing index or choose a different index name.",
        ),
    ),
    (
        "already_exists.engine.vector_collection",
        own(
            "A vector collection with this name already exists.",
            "Use the existing collection, or choose a different collection name.",
        ),
    ),
    (
        "conflict.engine.branch_generation",
        own(
            "The branch was deleted or recreated before the write could commit.",
            "Re-read the branch and retry the write against the branch as it is now.",
        ),
    ),
    ("conflict.engine.persistence", GENERIC),
    (
        "conflict.engine.promotion",
        own(
            "The merge found conflicts, so nothing was applied.",
            "Run `branch preview <source> <target>` to see the conflicts, then resolve them on the source branch, or merge with `--strategy source-wins` to take the source side. A conflicting vector collection refuses under every strategy.",
        ),
    ),
    ("failed_precondition.engine.graph_negative_weight", GRAPH_INPUT),
    ("failed_precondition.engine.graph_ontology_edge_type", GRAPH_INPUT),
    ("failed_precondition.engine.graph_ontology_endpoint_type", GRAPH_INPUT),
    ("failed_precondition.engine.graph_ontology_freeze", GRAPH_INPUT),
    ("failed_precondition.engine.graph_ontology_frozen", GRAPH_INPUT),
    ("failed_precondition.engine.graph_ontology_node_type", GRAPH_INPUT),
    ("failed_precondition.engine.graph_ontology_required_property", GRAPH_INPUT),
    (
        "failed_precondition.engine.embedding_model_mismatch",
        own(
            "The embedding model does not match the one this vector collection records.",
            "Embed with the model the collection records (see `vector collection stats`), or create a separate collection for the other model.",
        ),
    ),
    (
        "failed_precondition.engine.embedding_model_missing",
        own(
            "This vector collection records no embedding model, so text cannot be embedded for it.",
            "Declare the collection's model with `vector collection set-embedding-model <collection> <model>`, or pass a vector instead of text.",
        ),
    ),
    ("failed_precondition.engine.space_not_empty", SPACE_OPERATION),
    ("failed_precondition.engine.vector_collection_not_empty", VECTOR_INPUT),
    ("failed_precondition.engine.graph_not_empty", GRAPH_INPUT),
];

const HISTORY_UNAVAILABLE_CODES: &[(&str, CodeText)] = &[
    (
        "history_unavailable.engine.after_latest_commit",
        own(
            "The requested time or version is after the branch's latest commit.",
            "Request a time or version at or before the branch's latest commit, or use the latest state instead (omit `as_of` and `as_of_time` on a read, or fork without a version); a later point does not clamp to it.",
        ),
    ),
    (
        "history_unavailable.engine.before_first_commit",
        own(
            "The requested time or version is before the branch's first commit.",
            "Request a time or version at or after the branch's first commit. `as_of_time` is the wall-clock time a commit was made, not a time inside your data; to replay history, pass `as_of` set to a commit's `timestamp`.",
        ),
    ),
    (
        "history_unavailable.engine.persistence_history",
        own(
            "The requested time or version is outside the branch's retained history.",
            "Request history inside the retained window.",
        ),
    ),
    (
        "history_unavailable.engine.undated_history",
        own(
            "The requested wall-clock time falls among commits that record no wall-clock time.",
            "Pass `as_of` set to a commit's `timestamp` instead; these commits have no recorded wall-clock time (they predate its recording, or a crash lost it), so `as_of_time` cannot place them.",
        ),
    ),
];

const UNSUPPORTED_CODES: &[(&str, CodeText)] = &[
    (
        "unsupported.engine.persistence_capability",
        own(
            "The selected persistence backend does not support the requested capability.",
            "Open the database with a backend that supports the requested persistence capability.",
        ),
    ),
    (
        "unsupported.engine.graph_binding_cross_branch",
        own(
            "Cross-branch graph relationship bindings are not supported.",
            "Bind graph relationships to targets on the node's own branch; cross-branch bindings are not supported in V1.",
        ),
    ),
];

const RESOURCE_EXHAUSTED_CODES: &[(&str, CodeText)] = &[
    (
        "resource_exhausted.engine.graph_analytics_budget",
        own(
            "The graph request is invalid.",
            "Lower the graph analytics workload (fewer nodes, lower iteration count) or raise the configured analytics budget.",
        ),
    ),
    (
        "resource_exhausted.engine.persistence_budget",
        own(
            "The operation exceeded a configured persistence resource budget.",
            "Reduce memory or disk pressure, lower the workload size, or raise the configured resource budget.",
        ),
    ),
];

const CORRUPTION_CODES: &[(&str, CodeText)] = &[
    (
        "corruption.engine.artifact_payload",
        own(
            "The branch artifact's payload failed validation.",
            "The artifact is damaged or was not written by Strata's exporter; fetch or export it again.",
        ),
    ),
    ("corruption.engine.persistence_recovery", GENERIC),
    ("data_loss.engine.branch_catalog", GENERIC),
    ("data_loss.engine.branch_id", GENERIC),
    ("data_loss.engine.control_name", GENERIC),
    ("data_loss.engine.control_plane", GENERIC),
    ("data_loss.engine.control_plane_missing", GENERIC),
    ("data_loss.engine.event_index_key", GENERIC),
    ("data_loss.engine.event_key", GENERIC),
    ("data_loss.engine.event_metadata", GENERIC),
    ("data_loss.engine.event_record", GENERIC),
    ("data_loss.engine.graph_binding_key", GENERIC),
    ("data_loss.engine.graph_binding_record", GENERIC),
    ("data_loss.engine.graph_edge_key", GENERIC),
    ("data_loss.engine.graph_edge_record", GENERIC),
    ("data_loss.engine.graph_index", GENERIC),
    ("data_loss.engine.graph_key", GENERIC),
    ("data_loss.engine.graph_metadata", GENERIC),
    ("data_loss.engine.graph_node_key", GENERIC),
    ("data_loss.engine.graph_node_record", GENERIC),
    ("data_loss.engine.graph_ontology_record", GENERIC),
    ("data_loss.engine.graph_reverse_edge_key", GENERIC),
    ("data_loss.engine.graph_type_index_key", GENERIC),
    ("data_loss.engine.graph_type_index_record", GENERIC),
    ("data_loss.engine.json_document", GENERIC),
    ("data_loss.engine.json_index", GENERIC),
    ("data_loss.engine.json_index_key", GENERIC),
    ("data_loss.engine.json_key", GENERIC),
    ("data_loss.engine.kv_key", GENERIC),
    ("data_loss.engine.kv_value", GENERIC),
    ("data_loss.engine.space_catalog", GENERIC),
    ("data_loss.engine.vector_artifact", GENERIC),
    ("data_loss.engine.vector_artifacts", GENERIC),
    ("data_loss.engine.vector_collection", GENERIC),
    ("data_loss.engine.vector_collection_key", GENERIC),
    ("data_loss.engine.vector_index_manifest", GENERIC),
    ("data_loss.engine.vector_index_manifest_key", GENERIC),
    ("data_loss.engine.vector_key", GENERIC),
    ("data_loss.engine.vector_record", GENERIC),
];

const AMBIGUOUS_COMMIT_CODES: &[(&str, CodeText)] =
    &[("ambiguous_commit.engine.persistence", GENERIC)];

const UNAVAILABLE_CODES: &[(&str, CodeText)] = &[
    ("failed_precondition.engine.persistence", GENERIC),
    // #3393 gave lock contention its own code; its remedy is a different
    // process, not a wait (#3403).
    (
        "failed_precondition.engine.writer_lock",
        own(
            "Another process has this database open for writing.",
            "Another process holds this database's writer lock. Connect to the running owner, or close it before opening the database for writing.",
        ),
    ),
    (
        "unavailable.engine.control_plane",
        own(
            "A branch operation failed partway, so this database handle refuses further commands.",
            "Close and reopen the database; reopening recovers the branch catalog from its last durable state.",
        ),
    ),
    ("unavailable.engine.persistence", GENERIC),
    ("unavailable.engine.vector_artifacts", VECTOR_ARTIFACT),
];

const INCOMPATIBLE_LAYOUT_CODES: &[(&str, CodeText)] = &[
    (
        "failed_precondition.engine.branch_status",
        own(
            "A branch records a status this version of Strata does not know.",
            "Open the database with the Strata version that wrote it, or a newer one; this version cannot read that record.",
        ),
    ),
    ("failed_precondition.engine.capability_registry", CONTROL_RECORD),
    ("failed_precondition.engine.control_payload_version", CONTROL_RECORD),
    (
        "failed_precondition.engine.default_branch",
        own(
            "The requested default branch is not the one this database records.",
            "Open the database without a default-branch option, or pass the default branch it records.",
        ),
    ),
    // #3659: only a build that reads the newer format can open it.
    (
        "failed_precondition.engine.format_version",
        own(
            "A newer version of Strata wrote this database.",
            "Open the database with the Strata version that wrote it or a newer one; downgrades are not supported.",
        ),
    ),
    // #3275: a pre-V1 directory is rejected, never migrated (hard rule 41).
    (
        "failed_precondition.engine.layout_version",
        own(
            "The database layout is incompatible with this runtime.",
            "Point Strata at an empty directory or an existing V1 database; pre-V1 databases are not migrated.",
        ),
    ),
    ("failed_precondition.engine.migration_registry", CONTROL_RECORD),
    ("failed_precondition.engine.storage_registry", CONTROL_RECORD),
    ("failed_precondition.engine.vector_artifact", VECTOR_ARTIFACT),
    ("failed_precondition.engine.vector_index_manifest", VECTOR_ARTIFACT),
];

const CLOSED_RUNTIME_CODES: &[(&str, CodeText)] = &[(
    "failed_precondition.engine.runtime_closed",
    own(
        "This database handle is closed.",
        "Open the database again to get a new handle.",
    ),
)];

const INTERNAL_CODES: &[(&str, CodeText)] = &[("internal.engine.persistence", GENERIC)];

const GROUPS: &[CodeGroup] = &[
    CodeGroup {
        class: EngineErrorClass::InvalidInput,
        codes: INVALID_INPUT_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::NotFound,
        codes: NOT_FOUND_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::Conflict,
        codes: ALREADY_EXISTS_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::Conflict,
        codes: CONFLICT_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::NotFound,
        codes: HISTORY_UNAVAILABLE_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::Unavailable,
        codes: UNSUPPORTED_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::Unavailable,
        codes: RESOURCE_EXHAUSTED_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::Corruption,
        codes: CORRUPTION_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::AmbiguousCommit,
        codes: AMBIGUOUS_COMMIT_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::Unavailable,
        codes: UNAVAILABLE_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::IncompatibleLayout,
        codes: INCOMPATIBLE_LAYOUT_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::ClosedRuntime,
        codes: CLOSED_RUNTIME_CODES,
    },
    CodeGroup {
        class: EngineErrorClass::Internal,
        codes: INTERNAL_CODES,
    },
];

/// The registered row for `code`: its class, its `'static` spelling and its text.
fn row_for_code(code: &str) -> Option<(EngineErrorClass, &'static str, CodeText)> {
    GROUPS.iter().find_map(|group| {
        group
            .codes
            .iter()
            .find(|(registered, _)| *registered == code)
            .map(|(registered, text)| (group.class, *registered, *text))
    })
}

/// Returns the registered class for `code`, or `None` if it is not registered.
pub(crate) fn class_for_code(code: &str) -> Option<EngineErrorClass> {
    row_for_code(code).map(|(class, _, _)| class)
}

/// Returns the public registry entry for `code`.
#[must_use]
pub fn error_code_registry_entry(code: &str) -> Option<ErrorCodeRegistryEntry> {
    row_for_code(code)
        .map(|(legacy_class, registered, text)| registry_entry(legacy_class, registered, text))
}

/// The row a live `EngineError` for `code` carries, with the legacy class the
/// code is grouped under. The registry is the single authority for a code's
/// class, retry policy, commit outcome and suggested fix (#3280): every
/// constructor resolves its code here and has no channel to override the row.
///
/// An unregistered code is a programming error: `every_source_code_is_registered`
/// keeps one out of the engine tree (the named constructors are `pub`, but
/// their only out-of-crate caller passes a registered literal), and debug
/// builds fail here. A release build classifies it as an internal failure
/// rather than panic inside a database.
pub(crate) fn registry_row(code: &'static str) -> (EngineErrorClass, ErrorCodeRegistryEntry) {
    let row = row_for_code(code);
    debug_assert!(row.is_some(), "engine error code `{code}` is unregistered");
    // Rationale: see above — unreachable for any code literal in the tree.
    let (class, text) = row.map_or((EngineErrorClass::Internal, GENERIC), |(class, _, text)| {
        (class, text)
    });
    (class, registry_entry(class, code, text))
}

/// Returns every public engine error-code registry entry.
pub fn error_code_registry_entries() -> impl Iterator<Item = ErrorCodeRegistryEntry> {
    GROUPS.iter().flat_map(|group| {
        group
            .codes
            .iter()
            .map(move |(code, text)| registry_entry(group.class, code, *text))
    })
}

fn registry_entry(
    legacy_class: EngineErrorClass,
    code: &'static str,
    text: CodeText,
) -> ErrorCodeRegistryEntry {
    ErrorCodeRegistryEntry {
        code,
        class: public_class_for_code(legacy_class, code),
        retry_policy: retry_policy_for_code(code, legacy_class),
        commit_outcome: commit_outcome_for_code(code, legacy_class),
        message_template: message_template(text, legacy_class),
        suggested_fix: suggested_fix(text, legacy_class),
        docs_slug: code,
        details_schema: details_schema_for_code(code),
    }
}

fn public_class_for_code(legacy_class: EngineErrorClass, code: &str) -> ErrorClass {
    match code.split('.').next() {
        Some("not_found") => ErrorClass::NotFound,
        Some("already_exists") => ErrorClass::AlreadyExists,
        Some("invalid_argument") => ErrorClass::InvalidArgument,
        Some("failed_precondition") => ErrorClass::FailedPrecondition,
        Some("access_denied") => ErrorClass::AccessDenied,
        Some("conflict") => ErrorClass::Conflict,
        Some("ambiguous_commit") => ErrorClass::AmbiguousCommit,
        Some("history_unavailable") => ErrorClass::HistoryUnavailable,
        Some("unsupported") => ErrorClass::Unsupported,
        Some("resource_exhausted") => ErrorClass::ResourceExhausted,
        Some("unavailable") => ErrorClass::Unavailable,
        Some("io") => ErrorClass::Io,
        Some("corruption") => ErrorClass::Corruption,
        Some("data_loss") => ErrorClass::DataLoss,
        Some("serialization") => ErrorClass::Serialization,
        Some("internal") => ErrorClass::Internal,
        _ => match legacy_class {
            EngineErrorClass::InvalidInput => ErrorClass::InvalidArgument,
            EngineErrorClass::NotFound => ErrorClass::NotFound,
            EngineErrorClass::Conflict => ErrorClass::Conflict,
            EngineErrorClass::Unavailable => ErrorClass::Unavailable,
            EngineErrorClass::AmbiguousCommit => ErrorClass::AmbiguousCommit,
            EngineErrorClass::IncompatibleLayout | EngineErrorClass::ClosedRuntime => {
                ErrorClass::FailedPrecondition
            }
            EngineErrorClass::Corruption => ErrorClass::Corruption,
            EngineErrorClass::Internal => ErrorClass::Internal,
        },
    }
}

fn retry_policy_for_code(code: &str, class: EngineErrorClass) -> RetryPolicy {
    match code {
        // A conflict means the world moved, not that the request was malformed:
        // reloading and retrying is the remedy, and every one of these carries a
        // hint that says exactly that. `artifact_import` and `promotion` were
        // absent from this list and fell to the class default of `Never`, so two
        // of the four conflict codes told the caller that the reload their own
        // hint prescribed would not help (#3403).
        "conflict.engine.artifact_import"
        | "conflict.engine.branch_generation"
        | "conflict.engine.persistence"
        | "conflict.engine.promotion"
        | "failed_precondition.engine.persistence"
        | "failed_precondition.engine.writer_lock"
        // A later commit can cover a time or version past the newest one;
        // nothing makes a point before the first commit, or an undated commit's
        // time, readable, so those two keep the class default of `Never`
        // (#3588, #3767).
        | "history_unavailable.engine.after_latest_commit"
        | "history_unavailable.engine.persistence_history"
        | "resource_exhausted.engine.persistence_budget"
        | "unsupported.engine.persistence_capability" => return RetryPolicy::AfterStateChange,
        "unavailable.engine.persistence" => return RetryPolicy::SameRequest,
        // Not a transient capability gap: cross-branch bindings are a V1 format
        // rule. No configuration, branch, backend, model or permission change
        // makes one legal, which is why the other two permanent "unsupported"
        // conditions (`inference.unsupported_operation`,
        // `inference.unsupported_provider`) are already `Never` (#3403).
        "unsupported.engine.graph_binding_cross_branch" => return RetryPolicy::Never,
        _ => {}
    }
    match class {
        EngineErrorClass::Unavailable => RetryPolicy::AfterStateChange,
        EngineErrorClass::AmbiguousCommit | EngineErrorClass::Internal => RetryPolicy::Unknown,
        _ => RetryPolicy::Never,
    }
}

fn commit_outcome_for_code(code: &str, class: EngineErrorClass) -> CommitOutcomeStatus {
    match code {
        "conflict.engine.branch_generation"
        | "conflict.engine.persistence"
        | "failed_precondition.engine.persistence"
        | "resource_exhausted.engine.persistence_budget" => {
            return CommitOutcomeStatus::DefinitelyNotCommitted;
        }
        _ => {}
    }
    match class {
        EngineErrorClass::InvalidInput | EngineErrorClass::ClosedRuntime => {
            CommitOutcomeStatus::NotStarted
        }
        EngineErrorClass::Conflict => CommitOutcomeStatus::NotStarted,
        EngineErrorClass::AmbiguousCommit => CommitOutcomeStatus::MaybeCommitted,
        _ => CommitOutcomeStatus::NotApplicable,
    }
}

fn message_template(text: CodeText, class: EngineErrorClass) -> &'static str {
    match text {
        CodeText::Own { message, .. } => message,
        CodeText::ClassGeneric => class_message(class),
    }
}

/// The single authority for a code's remediation hint: what `strata agents
/// errors` documents and what a live `EngineError` carries (#3237). Reached
/// only through the row (`registry_entry`); no site calls it directly (#3280).
fn suggested_fix(text: CodeText, class: EngineErrorClass) -> &'static str {
    match text {
        CodeText::Own { fix, .. } => fix,
        CodeText::ClassGeneric => class_suggested_fix(class),
    }
}

const fn class_message(class: EngineErrorClass) -> &'static str {
    match class {
        EngineErrorClass::InvalidInput => "The request contains invalid input.",
        EngineErrorClass::NotFound => "The requested resource was not found.",
        EngineErrorClass::Conflict => "The request conflicts with current state.",
        EngineErrorClass::Unavailable => "The required engine capability is unavailable.",
        EngineErrorClass::AmbiguousCommit => "The commit outcome could not be proven.",
        EngineErrorClass::IncompatibleLayout => {
            "The stored layout is incompatible with this runtime."
        }
        EngineErrorClass::Corruption => "Stored data failed validation.",
        EngineErrorClass::ClosedRuntime => "The runtime is closed.",
        EngineErrorClass::Internal => "An internal engine error occurred.",
    }
}

const fn class_suggested_fix(class: EngineErrorClass) -> &'static str {
    match class {
        EngineErrorClass::InvalidInput => {
            "Correct the invalid field named by the error message and retry the operation."
        }
        EngineErrorClass::NotFound => {
            "List the requested resource type, then retry with an existing resource id."
        }
        EngineErrorClass::Conflict => {
            "Reload current state and retry against the latest branch, space, or collection version."
        }
        EngineErrorClass::Unavailable => {
            "Retry after the required backend, control plane, or persistence capability is available."
        }
        EngineErrorClass::AmbiguousCommit => {
            "Re-open or inspect database state before assuming whether the write committed."
        }
        // No arm says "migrate": pre-V1 databases are never migrated (hard rule 41).
        EngineErrorClass::IncompatibleLayout => {
            "Open the database with a compatible Strata version."
        }
        EngineErrorClass::Corruption => {
            "Stop writing to the database and inspect recovery diagnostics before continuing."
        }
        EngineErrorClass::ClosedRuntime => {
            "Open a new database handle before issuing more commands."
        }
        EngineErrorClass::Internal => {
            "Capture the reference id and report this as a Strata internal error."
        }
    }
}

fn details_schema_for_code(code: &str) -> &'static str {
    if code.contains(".vector_") {
        "strata.error.details.vector.v1"
    } else if code.contains(".json_") {
        "strata.error.details.json.v1"
    } else if code.contains(".kv_") {
        "strata.error.details.kv.v1"
    } else if code.contains(".event_") {
        "strata.error.details.event.v1"
    } else if code.contains(".graph_") {
        "strata.error.details.graph.v1"
    } else if code.contains(".branch") {
        "strata.error.details.branch.v1"
    } else if code.contains(".space") {
        "strata.error.details.space.v1"
    } else if code.contains("persistence") {
        "strata.error.details.persistence.v1"
    } else if code.contains("control") || code.contains("registry") || code.contains("layout") {
        "strata.error.details.control_plane.v1"
    } else {
        "strata.error.details.common.v1"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::{Path, PathBuf};

    /// The remedy the registry row for `code` carries, asserting the class the
    /// caller names is the registered one.
    fn suggested_fix_for_code(code: &str, class: EngineErrorClass) -> &'static str {
        let (registered, _, text) = row_for_code(code).expect("code is registered");
        assert_eq!(
            registered, class,
            "{code} is registered under another class"
        );
        suggested_fix(text, class)
    }

    const LEGACY_CLASSES: [EngineErrorClass; 9] = [
        EngineErrorClass::InvalidInput,
        EngineErrorClass::NotFound,
        EngineErrorClass::Conflict,
        EngineErrorClass::Unavailable,
        EngineErrorClass::AmbiguousCommit,
        EngineErrorClass::IncompatibleLayout,
        EngineErrorClass::Corruption,
        EngineErrorClass::ClosedRuntime,
        EngineErrorClass::Internal,
    ];

    /// #3223: a code's text is declared on its row, and a user-facing code
    /// never borrows a class's generic sentence. The generic text is a
    /// deliberate marker, allowed only on the storage-boundary codes, whose
    /// per-instance message carries the detail: marking a user-facing code
    /// generic to quiet this test fails it too.
    #[test]
    fn a_user_facing_code_has_its_own_message_and_remedy() {
        let generic_messages: BTreeSet<_> =
            LEGACY_CLASSES.iter().map(|c| class_message(*c)).collect();
        let generic_fixes: BTreeSet<_> = LEGACY_CLASSES
            .iter()
            .map(|c| class_suggested_fix(*c))
            .collect();
        let storage_boundary = |code: &str| {
            code.starts_with("data_loss.")
                || code.starts_with("internal.")
                || code.ends_with(".engine.persistence")
                || code == "corruption.engine.persistence_recovery"
        };
        let mut generic = 0;
        for group in GROUPS {
            for (code, text) in group.codes {
                match text {
                    CodeText::Own { message, fix } => {
                        assert!(
                            !generic_messages.contains(message),
                            "{code} carries a class's generic message: {message:?}"
                        );
                        assert!(
                            !generic_fixes.contains(fix),
                            "{code} carries a class's generic remedy: {fix:?}"
                        );
                    }
                    CodeText::ClassGeneric => {
                        generic += 1;
                        assert!(
                            storage_boundary(code),
                            "{code} is user-facing and must have its own text"
                        );
                    }
                }
            }
        }
        assert!(
            generic > 0,
            "the storage-boundary codes take the generic text"
        );
    }

    /// #3223: the three remedies that were wrong, and the branch-point hint
    /// that sends a `branch create` user to `branch fork` (#3203, #3178).
    #[test]
    fn the_merge_and_batch_remedies_name_what_fixes_them() {
        let entry = |code| error_code_registry_entry(code).expect("registered");

        let promotion = entry("conflict.engine.promotion");
        assert!(promotion.suggested_fix.contains("--strategy source-wins"));
        assert!(promotion.suggested_fix.contains("branch preview"));
        assert!(!promotion.suggested_fix.contains("Reload"));

        let duplicate = entry("invalid_argument.engine.json_batch_duplicate_document");
        assert!(duplicate.suggested_fix.contains("duplicate document ids"));

        let history = entry("history_unavailable.engine.persistence_history");
        assert_ne!(
            history.message_template,
            entry("not_found.engine.persistence").message_template
        );
        assert!(history.message_template.contains("retained history"));

        let branch_point = entry("invalid_argument.engine.branch_point");
        assert!(branch_point
            .suggested_fix
            .contains("`branch fork <source> <name>`"));
        assert!(branch_point.suggested_fix.contains("direct parent"));
    }

    /// #3223: a storage-boundary code reads as stored-data trouble, not as a
    /// bad request: `data_loss.engine.graph_node_record` used to say "The
    /// graph request is invalid." because its name contains `.graph_`.
    #[test]
    fn a_data_loss_code_reports_stored_data_not_an_invalid_request() {
        let mut data_loss = 0;
        for entry in error_code_registry_entries().filter(|e| e.code.starts_with("data_loss.")) {
            data_loss += 1;
            assert_eq!(
                (entry.message_template, entry.suggested_fix),
                (
                    "Stored data failed validation.",
                    "Stop writing to the database and inspect recovery diagnostics before \
                     continuing."
                ),
                "{}",
                entry.code
            );
        }
        assert!(data_loss > 0);
        let internal =
            error_code_registry_entry("internal.engine.persistence").expect("registered");
        assert_eq!(
            (internal.message_template, internal.suggested_fix),
            (
                "An internal engine error occurred.",
                "Capture the reference id and report this as a Strata internal error."
            )
        );
    }

    const CLASS_PREFIXES: &[&str] = &[
        "invalid_argument",
        "not_found",
        "already_exists",
        "conflict",
        "failed_precondition",
        "history_unavailable",
        "unsupported",
        "resource_exhausted",
        "data_loss",
        "corruption",
        "ambiguous_commit",
        "unavailable",
        "internal",
    ];

    /// The engine-owned rows #3405 re-classified, asserted HERE rather than
    /// only in executor's error-contract suite.
    ///
    /// The mutation gate mutates a crate and runs that crate's tests, so an
    /// engine row covered only by an executor test is covered by nothing as far
    /// as the gate is concerned — deleting the arm below survived exactly that
    /// way. Same shape as the storage rows that were covered only by engine
    /// tests in #3392 and #3393.
    #[test]
    fn reclassified_engine_retry_policies_hold_in_engine() {
        let registered = registered_codes();
        let policy_of = |code: &'static str| {
            let Some((_, class)) = registered
                .iter()
                .find(|(registered_code, _)| *registered_code == code)
            else {
                panic!("{code} is not registered");
            };
            retry_policy_for_code(code, *class)
        };

        // A conflict means the world moved: reloading and retrying is the
        // remedy all four of these share.
        assert_eq!(
            policy_of("conflict.engine.artifact_import"),
            RetryPolicy::AfterStateChange
        );
        assert_eq!(
            policy_of("conflict.engine.promotion"),
            RetryPolicy::AfterStateChange
        );
        assert_eq!(
            policy_of("conflict.engine.branch_generation"),
            RetryPolicy::AfterStateChange
        );
        assert_eq!(
            policy_of("conflict.engine.persistence"),
            RetryPolicy::AfterStateChange
        );

        // A V1 format rule, not a transient capability gap.
        assert_eq!(
            policy_of("unsupported.engine.graph_binding_cross_branch"),
            RetryPolicy::Never
        );
    }

    /// Every remedy that is condition-specific rather than input advice is
    /// pinned here.
    ///
    /// These rows exist because gating the substring chain on class would
    /// otherwise have flattened them to their class default — "retry after the
    /// required backend is available" for a vector artifact that needs
    /// rebuilding, for a budget that needs raising, for a binding the format
    /// does not support. Each is a remedy the caller can act on, and none is
    /// derivable from the code's spelling, so each needs its own assertion or
    /// it silently reverts to the generic advice (#3403).
    ///
    /// The class comes from the registry rather than being restated here: a
    /// hand-copied class would be one more thing that can drift from what the
    /// code actually resolves to.
    #[test]
    fn condition_specific_remedies_are_pinned_to_their_codes() {
        let cases = [
            ("failed_precondition.engine.writer_lock", "writer lock"),
            (
                "failed_precondition.engine.vector_artifact",
                "Rebuild vector index artifacts",
            ),
            (
                "failed_precondition.engine.vector_index_manifest",
                "Rebuild vector index artifacts",
            ),
            (
                "unavailable.engine.vector_artifacts",
                "Rebuild vector index artifacts",
            ),
            (
                "resource_exhausted.engine.persistence_budget",
                "raise the configured resource budget",
            ),
            (
                "resource_exhausted.engine.graph_analytics_budget",
                "analytics budget",
            ),
            (
                "unsupported.engine.persistence_capability",
                "backend that supports",
            ),
            (
                "unsupported.engine.graph_binding_cross_branch",
                "not supported in V1",
            ),
        ];
        let registered = registered_codes();

        for (code, expected) in cases {
            let Some((_, class)) = registered
                .iter()
                .find(|(registered_code, _)| *registered_code == code)
            else {
                panic!("{code} is not registered");
            };
            let class = *class;
            let remedy = suggested_fix_for_code(code, class);

            assert!(
                remedy.contains(expected),
                "{code} lost its condition-specific remedy (expected it to mention \
                 {expected:?}, got {remedy:?}) — it has fallen back to a class default"
            );
            assert_ne!(
                remedy,
                class_suggested_fix(class),
                "{code} resolves to its class default, so its own row is doing nothing"
            );
        }
    }

    /// A remedy may not be shared between a data-integrity condition and a
    /// caller-input one.
    ///
    /// `suggested_fix_for_code` picks a remedy by substring-matching the code
    /// name, and every code names the primitive it belongs to — so
    /// `data_loss.engine.graph_node_record` matched `.graph_` and told the
    /// caller to "use valid graph, node, edge and binding identifiers" for a
    /// record that had failed to decode. 31 of the 37 `data_loss` codes
    /// carried input-validation advice that way, which does not merely fail to
    /// help: it points a user whose stored data is unreadable back at their own
    /// keystrokes (#3403).
    ///
    /// Sharing a remedy is fine in itself — `corruption` and `data_loss` want
    /// the same one. Sharing it ACROSS that boundary is the defect.
    #[test]
    fn no_remedy_is_shared_between_data_integrity_and_caller_input_codes() {
        use std::collections::BTreeMap;

        let mut by_remedy: BTreeMap<&'static str, (Vec<&'static str>, Vec<&'static str>)> =
            BTreeMap::new();
        for (code, class) in registered_codes() {
            let remedy = suggested_fix_for_code(code, class);
            let entry = by_remedy.entry(remedy).or_default();
            let public = code.split('.').next().expect("code has a class prefix");
            match public {
                "corruption" | "data_loss" => entry.0.push(code),
                "invalid_argument" | "not_found" => entry.1.push(code),
                _ => {}
            }
        }

        let collisions: Vec<String> = by_remedy
            .iter()
            .filter(|(_, (integrity, input))| !integrity.is_empty() && !input.is_empty())
            .map(|(remedy, (integrity, input))| {
                format!("{remedy:?}\n    integrity: {integrity:?}\n    caller-input: {input:?}")
            })
            .collect();

        assert!(
            collisions.is_empty(),
            "a remedy is shared between data-integrity and caller-input codes — one of the two \
             is being told to fix the wrong thing:\n  {}",
            collisions.join("\n  ")
        );
    }

    /// Every `data_loss` and `corruption` code tells the reader to stop and
    /// look at the database, not to change what they sent.
    #[test]
    fn data_integrity_remedies_never_ask_the_caller_to_correct_input() {
        let input_shaped = [
            "use valid",
            "use non-empty",
            "use a valid",
            "use an existing",
            "use the collection",
            "use a non-reserved",
            "correct the",
            "identifiers",
            "within limits",
        ];

        let offenders: Vec<String> = registered_codes()
            .into_iter()
            .filter(|(code, _)| code.starts_with("data_loss.") || code.starts_with("corruption."))
            .filter_map(|(code, class)| {
                let remedy = suggested_fix_for_code(code, class);
                let lowered = remedy.to_lowercase();
                input_shaped
                    .iter()
                    .any(|needle| lowered.contains(needle))
                    .then(|| format!("{code}: {remedy:?}"))
            })
            .collect();

        assert!(
            offenders.is_empty(),
            "data-integrity codes must not carry input-correction advice:\n  {}",
            offenders.join("\n  ")
        );
    }

    fn registered_codes() -> Vec<(&'static str, EngineErrorClass)> {
        GROUPS
            .iter()
            .flat_map(|group| {
                group
                    .codes
                    .iter()
                    .map(move |(code, _)| (*code, group.class))
            })
            .collect()
    }

    fn is_code_char(byte: u8) -> bool {
        byte == b'_' || byte.is_ascii_lowercase()
    }

    /// Extracts every `<class>.engine.<detail>` string-literal code from a body.
    fn extract_codes(body: &str) -> Vec<String> {
        let bytes = body.as_bytes();
        let needle = b".engine.";
        let mut found = Vec::new();
        let mut index = 0;
        while index + needle.len() <= bytes.len() {
            if &bytes[index..index + needle.len()] != needle {
                index += 1;
                continue;
            }
            let mut prefix_start = index;
            while prefix_start > 0 && is_code_char(bytes[prefix_start - 1]) {
                prefix_start -= 1;
            }
            let mut detail_end = index + needle.len();
            while detail_end < bytes.len() && is_code_char(bytes[detail_end]) {
                detail_end += 1;
            }
            let has_prefix = prefix_start < index;
            let has_detail = detail_end > index + needle.len();
            let delimited = prefix_start > 0
                && bytes[prefix_start - 1] == b'"'
                && detail_end < bytes.len()
                && bytes[detail_end] == b'"';
            let known_prefix = has_prefix && CLASS_PREFIXES.contains(&&body[prefix_start..index]);
            if has_detail && delimited && known_prefix {
                found.push(body[prefix_start..detail_end].to_string());
            }
            index = detail_end;
        }
        found
    }

    fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).expect("read source directory") {
            let path = entry.expect("directory entry").path();
            if path.is_dir() {
                collect_rs_files(&path, out);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }

    /// All codes emitted as string literals anywhere under `src`, except this
    /// registry file itself (so the reverse test cannot self-justify).
    fn scanned_source_codes() -> BTreeSet<String> {
        let src = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
        let registry = src.join("diagnostics").join("registry.rs");
        let mut files = Vec::new();
        collect_rs_files(&src, &mut files);
        let mut codes = BTreeSet::new();
        for file in files {
            if file == registry {
                continue;
            }
            let body = fs::read_to_string(&file).expect("read source file");
            for code in extract_codes(&body) {
                codes.insert(code);
            }
        }
        codes
    }

    #[test]
    fn public_class_for_code_splits_data_loss_from_corruption() {
        // #2749: the public wire class segment IS the code's own class. A
        // `data_loss.*` code must surface `DataLoss`, distinct from
        // `corruption.*`, so an SDK can tell unrecoverable loss from a detected
        // integrity violation.
        assert_eq!(
            public_class_for_code(EngineErrorClass::Corruption, "data_loss.engine.kv_value"),
            ErrorClass::DataLoss,
        );
        assert_eq!(
            public_class_for_code(
                EngineErrorClass::Corruption,
                "corruption.engine.persistence_recovery",
            ),
            ErrorClass::Corruption,
        );
        // Direction control: the prefix wins over the legacy class. Feeding a
        // non-corruption legacy class proves each prefix arm is load-bearing —
        // deleting it would fall through to the legacy fallback and change the
        // result.
        assert_eq!(
            public_class_for_code(
                EngineErrorClass::Internal,
                "corruption.engine.persistence_recovery",
            ),
            ErrorClass::Corruption,
        );
        assert_eq!(
            public_class_for_code(EngineErrorClass::Internal, "data_loss.engine.kv_value"),
            ErrorClass::DataLoss,
        );
        // The `io` arm rides into the same diff hunk as the split; cover it so
        // its deletion is caught. A `.engine.`-free string keeps it out of the
        // source-registration scanner.
        assert_eq!(
            public_class_for_code(EngineErrorClass::Internal, "io.probe"),
            ErrorClass::Io,
        );
    }

    /// Hand plants anchoring the parity sweep in `error.rs`: that sweep proves
    /// runtime == registry, these prove the registry side is per-code rather
    /// than class-generic, so the pair cannot pass by both being generic.
    #[test]
    fn suggested_fix_for_code_prefers_per_code_rows_over_class_fallback() {
        assert!(
            suggested_fix_for_code("already_exists.engine.branch", EngineErrorClass::Conflict)
                .contains("different branch name"),
            "per-code row wins over the class fallback"
        );
        assert!(
            suggested_fix_for_code(
                "invalid_argument.engine.branch_name",
                EngineErrorClass::InvalidInput,
            )
            .contains("non-empty branch name"),
            "keyword row wins over the class fallback"
        );
        // Codes without a row of their own fall back to the class hint, which
        // differs per class.
        assert_ne!(
            suggested_fix_for_code(
                "unavailable.engine.persistence",
                EngineErrorClass::Unavailable
            ),
            suggested_fix_for_code("internal.engine.persistence", EngineErrorClass::Internal),
        );
    }

    /// #3659: a newer-format database cannot be retried or migrated into
    /// readability — only a build that reads its format opens it — so its row
    /// carries its own remedy, not the class's compatible-version arm.
    #[test]
    fn newer_format_row_says_open_with_a_newer_build() {
        let fix = suggested_fix_for_code(
            "failed_precondition.engine.format_version",
            EngineErrorClass::IncompatibleLayout,
        );
        assert!(fix.contains("newer"), "{fix}");
        assert!(fix.contains("downgrades are not supported"), "{fix}");
        assert!(!fix.contains("migration"), "{fix}");
        assert_ne!(
            fix,
            suggested_fix_for_code(
                "failed_precondition.engine.migration_registry",
                EngineErrorClass::IncompatibleLayout,
            )
        );
    }

    /// #3275: two rows were hidden behind adapter site text and carried the
    /// wrong remedy. `layout_version` rejects a pre-V1 directory, which is never
    /// migrated (hard rule 41), so its row must not share the "run the required
    /// migration" arm of the control-plane registry codes; `persistence_history`
    /// is a retained-window error, not the `NotFound` class fallback.
    #[test]
    fn pre_v1_layout_and_history_window_rows_carry_their_own_remedy() {
        let layout = suggested_fix_for_code(
            "failed_precondition.engine.layout_version",
            EngineErrorClass::IncompatibleLayout,
        );
        assert!(
            !layout.contains("migration"),
            "pre-V1 databases are not migrated: {layout}"
        );
        assert!(
            layout.contains("pre-V1"),
            "names the pre-V1 rejection: {layout}"
        );
        // The control-plane record codes name the version that wrote the
        // record; none says "migrate" (#3223).
        let record = suggested_fix_for_code(
            "failed_precondition.engine.migration_registry",
            EngineErrorClass::IncompatibleLayout,
        );
        assert!(record.contains("version that wrote it"), "{record}");
        assert!(!record.contains("migrat"), "{record}");

        let history = suggested_fix_for_code(
            "history_unavailable.engine.persistence_history",
            EngineErrorClass::NotFound,
        );
        assert!(
            history.contains("retained"),
            "a history-window remedy, not the NotFound fallback: {history}"
        );
        assert_ne!(
            history,
            suggested_fix_for_code("not_found.engine.persistence", EngineErrorClass::NotFound)
        );
    }

    /// #3588: nothing was pruned when a time falls before the first commit,
    /// after the latest, or among undated commits, so each of those rows has a
    /// remedy and message of its own rather than the retained-window row's.
    /// Only a time past the latest commit can become readable, so only it is
    /// retryable.
    #[test]
    fn out_of_timeline_history_rows_carry_their_own_remedy() {
        let row = |code| error_code_registry_entry(code).expect("registered");
        let retained = row("history_unavailable.engine.persistence_history");
        let rows = [
            (
                row("history_unavailable.engine.before_first_commit"),
                RetryPolicy::Never,
            ),
            (
                row("history_unavailable.engine.after_latest_commit"),
                RetryPolicy::AfterStateChange,
            ),
            (
                row("history_unavailable.engine.undated_history"),
                RetryPolicy::Never,
            ),
        ];
        for (entry, retry_policy) in &rows {
            assert_eq!(
                entry.class,
                ErrorClass::HistoryUnavailable,
                "{}",
                entry.code
            );
            assert_eq!(entry.retry_policy, *retry_policy, "{}", entry.code);
            assert_ne!(
                entry.message_template, retained.message_template,
                "{}",
                entry.code
            );
        }
        let distinct_fixes: BTreeSet<_> = rows
            .iter()
            .map(|(entry, _)| entry.suggested_fix)
            .chain([retained.suggested_fix])
            .collect();
        assert_eq!(
            distinct_fixes.len(),
            4,
            "each history row has its own remedy"
        );
        // Each remedy is the row's own, not a class fallback that happens to
        // differ from its neighbours.
        for entry in rows.iter().map(|(entry, _)| entry).chain([&retained]) {
            assert!(
                matches!(row_for_code(entry.code), Some((_, _, CodeText::Own { .. }))),
                "{}",
                entry.code
            );
        }
    }

    /// `already_exists.engine.persistence` is an `already_exists` row under
    /// `Never`: its remedy names the existing resource, not a retry (#3278).
    #[test]
    fn persistence_already_exists_row_carries_the_resource_remedy_not_a_retry() {
        let code = "already_exists.engine.persistence";
        let class = class_for_code(code).expect("registered");
        assert_eq!(retry_policy_for_code(code, class), RetryPolicy::Never);
        let fix = suggested_fix_for_code(code, class);
        assert!(!fix.contains("retry"), "a retry remedy under Never: {fix}");
        assert!(fix.contains("name"), "names the existing resource: {fix}");
    }

    #[test]
    fn registry_has_no_duplicate_codes() {
        let mut seen = BTreeSet::new();
        for (code, _class) in registered_codes() {
            assert!(seen.insert(code), "duplicate registry code: {code}");
        }
    }

    #[test]
    fn registered_classes_follow_prefix_convention() {
        for (code, class) in registered_codes() {
            let prefix = code.split('.').next().expect("code has a prefix");
            let expected = match prefix {
                "invalid_argument" => Some(EngineErrorClass::InvalidInput),
                "not_found" | "history_unavailable" => Some(EngineErrorClass::NotFound),
                "already_exists" | "conflict" => Some(EngineErrorClass::Conflict),
                "corruption" | "data_loss" => Some(EngineErrorClass::Corruption),
                "ambiguous_commit" => Some(EngineErrorClass::AmbiguousCommit),
                "unavailable" | "unsupported" | "resource_exhausted" => {
                    Some(EngineErrorClass::Unavailable)
                }
                "internal" => Some(EngineErrorClass::Internal),
                // These V1 classes are represented by the closest legacy class
                // until `EngineErrorClass` is retired as the public surface.
                // `failed_precondition` intentionally maps to several classes.
                "failed_precondition" => None,
                other => panic!("unknown class prefix: {other}"),
            };
            if let Some(expected) = expected {
                assert_eq!(class, expected, "code {code} has an unexpected class");
            } else {
                assert!(
                    matches!(
                        class,
                        EngineErrorClass::IncompatibleLayout
                            | EngineErrorClass::Conflict
                            | EngineErrorClass::Unavailable
                            | EngineErrorClass::ClosedRuntime
                    ),
                    "failed_precondition code {code} has unexpected class {class:?}"
                );
            }
        }
    }

    #[test]
    fn not_found_and_already_exists_codes_get_class_appropriate_guidance() {
        // U19: these must not render the invalid-argument "…request is invalid"
        // phrasing or its "correct the invalid field" fix.
        for code in [
            "not_found.engine.json_document",
            "already_exists.engine.json_document",
            "already_exists.engine.json_index",
            "already_exists.engine.vector_collection",
        ] {
            let entry = error_code_registry_entry(code).expect("code registered");
            assert!(
                !entry.message_template.contains("is invalid"),
                "{code} still reports an invalid-argument message: {}",
                entry.message_template
            );
            assert!(
                !entry.suggested_fix.contains("invalid field")
                    && !entry.suggested_fix.contains("within the configured size"),
                "{code} still reports invalid-argument remediation: {}",
                entry.suggested_fix
            );
        }
        assert_eq!(
            error_code_registry_entry("not_found.engine.json_document")
                .unwrap()
                .message_template,
            "The requested JSON document was not found."
        );
        assert_eq!(
            error_code_registry_entry("already_exists.engine.json_index")
                .unwrap()
                .message_template,
            "A JSON index with this name already exists."
        );
    }

    #[test]
    fn every_source_code_is_registered() {
        let registered: BTreeSet<&'static str> = registered_codes()
            .into_iter()
            .map(|(code, _)| code)
            .collect();
        let unregistered: Vec<String> = scanned_source_codes()
            .into_iter()
            .filter(|code| !registered.contains(code.as_str()))
            .collect();
        assert!(
            unregistered.is_empty(),
            "source emits unregistered engine error codes: {unregistered:?}"
        );
    }

    #[test]
    fn every_registered_code_appears_in_source() {
        let scanned = scanned_source_codes();
        let dead: Vec<&str> = registered_codes()
            .into_iter()
            .map(|(code, _)| code)
            .filter(|code| !scanned.contains(*code))
            .collect();
        assert!(
            dead.is_empty(),
            "registry has codes not emitted by source: {dead:?}"
        );
    }
}
