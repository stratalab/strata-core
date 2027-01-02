//! Branch preview promotion — the engine workflow behind `BranchService::preview`.
//!
//! Preview derives the branch point from lineage, runs a three-way comparison
//! (branch point → source, branch point → target), and reports the conflicts a
//! promotion would hit — without mutating either branch (contract §Preview
//! Promotion, conformance #5).
//!
//! M12C1 supports a direct fork lineage: one branch forked from the other. The
//! branch point is the ancestor's state at the fork. Sibling, transitive, and
//! unrelated lineages are rejected here and land in a follow-on; per the
//! contract, callers may never inject a synthetic branch point.

use std::collections::VecDeque;

use strata_core::{BranchId, CommitVersion, Timestamp};

use crate::api::{
    BranchPreview, BranchWorkflowCoverage, ComparedCapability, ConflictKind,
    ConflictStrategyResult, DerivedStateDisposition, DerivedStateReport, PreviewConflict,
    PromotionStrategy,
};
use crate::branch::adapter::{CapabilityBranchAdapter, DerivedDisposition, EntitySummary};
use crate::branch::catalog::BranchCatalogRecord;
use crate::control::space::{read_space_index_at, registered_spaces};
use crate::data::event::EventBranchAdapter;
use crate::data::graph::{
    GraphEdgeBranchAdapter, GraphMetadataBranchAdapter, GraphNodeBranchAdapter,
    GraphOntologyBranchAdapter,
};
use crate::data::json::JsonBranchAdapter;
use crate::data::kv::{KvBranchAdapter, ProductSpace};
use crate::data::vector::{
    plan_collection_promotion, VectorBranchAdapter, VectorCollectionBranchAdapter,
};
use crate::diagnostics::EngineError;
use crate::persistence::{
    exclusive_after_key, next_prefix, PersistenceReadRow, ReadSelector, RowClass, RowReads,
    StoragePersistence,
};

/// The authored capabilities a branch workflow enumerates, in report order.
/// Comparison covers all of them; promotion additionally filters to those whose
/// adapter reports `supports_promotion` (see `three_way`).
const AUTHORED_CAPABILITIES: [ComparedCapability; 9] = [
    ComparedCapability::Kv,
    ComparedCapability::Json,
    ComparedCapability::Vector,
    ComparedCapability::VectorCollection,
    ComparedCapability::Event,
    ComparedCapability::GraphMetadata,
    ComparedCapability::GraphNode,
    ComparedCapability::GraphEdge,
    ComparedCapability::GraphOntology,
];

/// The branch adapter for one capability. Single source of truth for the
/// capability→adapter mapping, shared by compare, preview, and promotion.
pub(crate) fn adapter_for(capability: ComparedCapability) -> Box<dyn CapabilityBranchAdapter> {
    match capability {
        ComparedCapability::Kv => Box::new(KvBranchAdapter),
        ComparedCapability::Json => Box::new(JsonBranchAdapter),
        ComparedCapability::Vector => Box::new(VectorBranchAdapter),
        ComparedCapability::VectorCollection => Box::new(VectorCollectionBranchAdapter),
        ComparedCapability::Event => Box::new(EventBranchAdapter),
        ComparedCapability::GraphMetadata => Box::new(GraphMetadataBranchAdapter),
        ComparedCapability::GraphNode => Box::new(GraphNodeBranchAdapter),
        ComparedCapability::GraphEdge => Box::new(GraphEdgeBranchAdapter),
        ComparedCapability::GraphOntology => Box::new(GraphOntologyBranchAdapter),
    }
}

/// The authored capabilities in report order, each with its adapter. The single
/// registry shared by compare, preview, and promotion — register a capability
/// once here and all three cover it.
pub(crate) fn capability_adapters() -> Vec<(ComparedCapability, Box<dyn CapabilityBranchAdapter>)> {
    AUTHORED_CAPABILITIES
        .iter()
        .map(|&capability| (capability, adapter_for(capability)))
        .collect()
}

/// Splits the authored capabilities into those a promotion carries (promotable)
/// and those it does not (compare-only), in report order (contract §Promotion
/// rule 9 / §Preview rule 4).
fn capability_coverage() -> (Vec<ComparedCapability>, Vec<ComparedCapability>) {
    let mut covered = Vec::new();
    let mut unsupported = Vec::new();
    for &capability in &AUTHORED_CAPABILITIES {
        if adapter_for(capability).supports_promotion() {
            covered.push(capability);
        } else {
            unsupported.push(capability);
        }
    }
    (covered, unsupported)
}

/// The derived-state disposition a promotion carrying `promoted` capabilities
/// triggers (contract §Promotion rule 9 / §Preview rule 5). JSON secondary index
/// rows are not maintained by the document carry, so a promoted JSON capability
/// leaves them stale; vector search stays correct via its query-time
/// full-collection fallback, so its index needs no rebuild.
fn derived_state_reports(promoted: &[ComparedCapability]) -> Vec<DerivedStateReport> {
    let mut reports = Vec::new();
    if promoted.contains(&ComparedCapability::Json) {
        reports.push(DerivedStateReport::new(
            ComparedCapability::Json,
            DerivedStateDisposition::RebuildRequired,
        ));
    }
    if promoted.contains(&ComparedCapability::Vector) {
        reports.push(DerivedStateReport::new(
            ComparedCapability::Vector,
            DerivedStateDisposition::Current,
        ));
    }
    reports
}

/// Assembles the coverage facts a promotion outcome and its preview share: the
/// spaces spanned (source ∪ target), the static promotable/compare-only capability
/// split, and the derived-state disposition for the `promoted` capabilities.
pub(crate) fn branch_workflow_coverage(
    persistence: &mut StoragePersistence,
    source: &BranchCatalogRecord,
    target: &BranchCatalogRecord,
    promoted: &[ComparedCapability],
) -> Result<BranchWorkflowCoverage, EngineError> {
    let (capabilities_covered, capabilities_unsupported) = capability_coverage();
    let mut spaces_covered = registered_spaces(persistence, source)?;
    for space in registered_spaces(persistence, target)? {
        if !spaces_covered.contains(&space) {
            spaces_covered.push(space);
        }
    }
    spaces_covered.sort();
    Ok(BranchWorkflowCoverage {
        spaces_covered,
        capabilities_covered,
        capabilities_unsupported,
        derived_state: derived_state_reports(promoted),
    })
}

/// The branch point of a direct fork lineage: the ancestor's storage branch and
/// the read selector that reproduces its state at the fork.
struct BasePoint {
    storage_branch_id: BranchId,
    selector: ReadSelector,
    version: CommitVersion,
}

/// Derives the branch point for a direct fork lineage (M12C1): the target
/// forked from the source, or the source forked from the target, with an
/// intact generation edge. Any other relationship is rejected.
fn resolve_base_point(
    source: &BranchCatalogRecord,
    target: &BranchCatalogRecord,
) -> Result<BasePoint, EngineError> {
    // A prior promotion of `source` into `target` advances the branch point past
    // the fork: the target's post-merge state already incorporates the source, so
    // a repeated promotion diffed against the fork would re-surface already-merged
    // changes as false conflicts. The recorded merge edge is a valid branch-point
    // source (contract §Branch Point). The base is the SOURCE's frontier at that
    // merge (the LCA of source-now and target-now), read by version on the
    // source's own timeline — NOT the target's post-merge commit, which also
    // holds target-only rows and would re-surface them as spurious source
    // deletions on the next promote.
    if let Some(merge) = target.merge_parent() {
        if merge.source_branch_id() == source.branch_id()
            && merge.source_generation() == source.generation()
        {
            if let Some(source_version) = merge.source_merged_version() {
                return Ok(base_point_from(source, source_version, None));
            }
            // A merge edge written before the source frontier was recorded falls
            // through to the fork base — non-destructive (it may re-surface
            // already-merged changes, but never deletes target-only rows).
        }
    }
    if let Some(parent) = target.parent() {
        if parent.branch_id() == source.branch_id() && parent.generation() == source.generation() {
            return Ok(base_point_from(
                source,
                parent.fork_version(),
                parent.fork_timestamp(),
            ));
        }
    }
    if let Some(parent) = source.parent() {
        if parent.branch_id() == target.branch_id() && parent.generation() == target.generation() {
            return Ok(base_point_from(
                target,
                parent.fork_version(),
                parent.fork_timestamp(),
            ));
        }
    }
    Err(EngineError::invalid_input(
        "invalid_argument.engine.branch_point",
        "no branch point: the two branches are not in a direct fork lineage",
    ))
}

/// The promotion base point as a `(storage_branch, selector)` pair — the read
/// coordinates for any base-leg three-way (spaces, vector collections) that
/// needs to see the branch state at the point the two branches diverged.
pub(crate) fn base_point_for(
    source: &BranchCatalogRecord,
    target: &BranchCatalogRecord,
) -> Result<(BranchId, ReadSelector), EngineError> {
    let base = resolve_base_point(source, target)?;
    Ok((base.storage_branch_id, base.selector))
}

/// The spaces registered at the promotion base point — the third leg of the
/// space three-way. It distinguishes a source-side deletion (present in the
/// base, gone from the source) from a space the target merely added (absent
/// from the base), so promotion never removes a genuinely target-only space.
pub(crate) fn base_registered_spaces(
    persistence: &mut StoragePersistence,
    source: &BranchCatalogRecord,
    target: &BranchCatalogRecord,
) -> Result<Vec<ProductSpace>, EngineError> {
    let base = resolve_base_point(source, target)?;
    read_space_index_at(persistence, base.storage_branch_id, base.selector)
}

fn base_point_from(
    ancestor: &BranchCatalogRecord,
    fork_version: CommitVersion,
    fork_timestamp: Option<Timestamp>,
) -> BasePoint {
    let selector = fork_timestamp.map_or(
        ReadSelector::AtVersion(fork_version),
        ReadSelector::AtTimestamp,
    );
    BasePoint {
        storage_branch_id: ancestor.storage_branch_id(),
        selector,
        version: fork_version,
    }
}

/// The most rows a merge reads in one scan of one side (#3904).
pub(crate) const MERGE_SCAN_PAGE: usize = 512;

/// One side's rows of one capability in one space — tombstones included, so
/// a three-way diff can see deletions — in key order, read a page of
/// [`MERGE_SCAN_PAGE`] rows at a time. A merge holds a page of each side, not
/// the space (#3904).
pub(crate) struct PrefixCursor<'a> {
    reads: RowReads<'a>,
    branch: BranchId,
    class: RowClass,
    end: Vec<u8>,
    selector: ReadSelector,
    /// Where the next page starts; `None` once a short page was read.
    next: Option<Vec<u8>>,
    page: VecDeque<PersistenceReadRow>,
}

impl<'a> PrefixCursor<'a> {
    pub(crate) fn new(
        reads: RowReads<'a>,
        branch: BranchId,
        class: RowClass,
        prefix: Vec<u8>,
        selector: ReadSelector,
    ) -> Self {
        Self {
            reads,
            branch,
            class,
            end: next_prefix(&prefix),
            selector,
            next: Some(prefix),
            page: VecDeque::new(),
        }
    }

    /// The next row in key order, reading the next page when this one is
    /// spent; `None` when the prefix holds no more rows.
    pub(crate) fn peek(&mut self) -> Result<Option<&PersistenceReadRow>, EngineError> {
        if self.page.is_empty() {
            let Some(start) = &self.next else {
                return Ok(None);
            };
            let rows = self.reads.scan_range(
                self.branch,
                self.class,
                Some(start.clone()),
                Some(self.end.clone()),
                self.selector,
                Some(MERGE_SCAN_PAGE),
            )?;
            // Only a page read moves the cursor on, so a failed read leaves
            // it where it was. A short page is the last one.
            self.next = if rows.len() == MERGE_SCAN_PAGE {
                rows.last().map(|row| exclusive_after_key(row.key()))
            } else {
                None
            };
            self.page = rows.into();
        }
        Ok(self.page.front())
    }

    /// Takes the next row if its key is `key`.
    fn take_at(&mut self, key: &[u8]) -> Result<Option<PersistenceReadRow>, EngineError> {
        if self.peek()?.is_some_and(|row| row.key() == key) {
            return Ok(self.page.pop_front());
        }
        Ok(None)
    }
}

/// Each side's row at the next key any side holds, in key order — `None` for a
/// side that holds no row there — or `None` once every side is spent. Rows of
/// one identity share one key on every side, so a walk meets each identity
/// once, with whatever state each side holds for it.
pub(crate) fn next_rows<const N: usize>(
    sides: &mut [PrefixCursor<'_>; N],
) -> Result<Option<[Option<PersistenceReadRow>; N]>, EngineError> {
    let Some(key) = next_key(sides)? else {
        return Ok(None);
    };
    let mut rows = [const { None }; N];
    for (row, side) in rows.iter_mut().zip(sides.iter_mut()) {
        *row = side.take_at(&key)?;
    }
    // The key is a side's next row, so that side takes it. Were none to, the
    // walk would meet the same key forever.
    if rows.iter().all(Option::is_none) {
        return Err(EngineError::new(
            "internal.engine.persistence",
            "no side of a paged walk holds the row it reported next",
        ));
    }
    Ok(Some(rows))
}

/// The smallest key any side holds next.
fn next_key(sides: &mut [PrefixCursor<'_>]) -> Result<Option<Vec<u8>>, EngineError> {
    let mut heads = Vec::with_capacity(sides.len());
    for side in sides.iter_mut() {
        if let Some(row) = side.peek()? {
            heads.push(row.key());
        }
    }
    Ok(heads.into_iter().min().map(<[u8]>::to_vec))
}

/// A side's value as the caller wrote it, for anything reported to a caller.
///
/// This replaced a `value_of` that answered with the stored row. Every one of
/// its callers was building something a caller reads -- an applied entity, a
/// conflict side -- so answering with the stored row leaked each capability's
/// storage envelope (#3202), and once they all asked the right question there
/// was nothing left to ask the wrong one. Promotion still writes the stored
/// row to the target: that path reads `EntitySummary` directly and must stay
/// exact.
pub(crate) fn authored_value_of(
    adapter: &dyn CapabilityBranchAdapter,
    summary: Option<&EntitySummary>,
) -> Result<Option<Vec<u8>>, EngineError> {
    match summary {
        Some(EntitySummary::Present(bytes)) => adapter.authored_value(bytes).map(Some),
        _ => Ok(None),
    }
}

/// Whether a side's state differs from the branch-point state for an entity. An
/// entity absent from a side's map is absent on that side (its inherited rows
/// are visible in the scan, so a missing key is a genuine absence).
pub(crate) fn changed(side: Option<&EntitySummary>, base: Option<&EntitySummary>) -> bool {
    normalized(side) != normalized(base)
}

pub(crate) fn normalized(summary: Option<&EntitySummary>) -> &EntitySummary {
    summary.unwrap_or(&EntitySummary::Absent)
}

/// One entity's three-way state across a promotion's branch point, source, and
/// target — emitted for every identity that changed on at least one side since
/// the branch point. Shared by preview (which reports conflicts) and promotion
/// (which turns source changes into target mutations).
pub(crate) struct ThreeWayEntity {
    pub(crate) capability: ComparedCapability,
    pub(crate) space: ProductSpace,
    pub(crate) identity: Vec<u8>,
    pub(crate) base: Option<EntitySummary>,
    pub(crate) source: Option<EntitySummary>,
    pub(crate) target: Option<EntitySummary>,
}

/// Runs the three-way scan (branch point → source, branch point → target) over
/// every authored capability and space, returning the branch-point version and,
/// for each identity that changed on at least one side, its three summaries.
///
/// The branch point is derived from lineage (a direct fork edge in M12C1);
/// unrelated branches are rejected with `invalid_argument.engine.branch_point`.
pub(crate) fn three_way(
    persistence: &mut StoragePersistence,
    source: &BranchCatalogRecord,
    target: &BranchCatalogRecord,
) -> Result<(CommitVersion, Vec<ThreeWayEntity>), EngineError> {
    let base = resolve_base_point(source, target)?;

    let mut spaces = registered_spaces(persistence, source)?;
    for space in registered_spaces(persistence, target)? {
        if !spaces.contains(&space) {
            spaces.push(space);
        }
    }
    spaces.sort();

    // Each side reads from one snapshot, so a commit that lands while the
    // three-way pages through a side is in all of that side or in none of it.
    let base_view = persistence.read_view(base.storage_branch_id)?;
    let source_view = persistence.read_view(source.storage_branch_id())?;
    let target_view = persistence.read_view(target.storage_branch_id())?;
    let adapters = capability_adapters();
    let mut entities = Vec::new();
    for space in &spaces {
        for (capability, adapter) in &adapters {
            // The three-way scan drives promotion and its preview, so it covers
            // only capabilities that support promotion. Comparison (compare.rs)
            // uses the same registry but includes every authored capability, so
            // compare-only capabilities such as event streams still diff.
            if adapter.derived_disposition() != DerivedDisposition::Authored
                || !adapter.supports_promotion()
            {
                continue;
            }
            let side = |view, branch, selector| {
                PrefixCursor::new(
                    RowReads::View(view),
                    branch,
                    adapter.row_class(),
                    adapter.space_prefix(space),
                    selector,
                )
            };
            let mut sides = [
                side(&base_view, base.storage_branch_id, base.selector),
                side(
                    &source_view,
                    source.storage_branch_id(),
                    ReadSelector::Latest,
                ),
                side(
                    &target_view,
                    target.storage_branch_id(),
                    ReadSelector::Latest,
                ),
            ];
            while let Some(rows) = next_rows(&mut sides)? {
                let mut identity = None;
                let mut states = [None, None, None];
                for (state, row) in states.iter_mut().zip(&rows) {
                    if let Some(row) = row {
                        let entity = adapter.interpret_row(space, row)?;
                        identity.get_or_insert_with(|| entity.identity().to_vec());
                        *state = Some(entity.summary().clone());
                    }
                }
                let [base_value, source_value, target_value] = states;
                if !(changed(source_value.as_ref(), base_value.as_ref())
                    || changed(target_value.as_ref(), base_value.as_ref()))
                {
                    continue;
                }
                entities.push(ThreeWayEntity {
                    capability: *capability,
                    space: space.clone(),
                    identity: identity.expect("`next_rows` returns a row on some side"),
                    base: base_value,
                    source: source_value,
                    target: target_value,
                });
            }
        }
    }

    Ok((base.version, entities))
}

/// Previews promoting `source` into `target`: derives the branch point and runs
/// the three-way comparison, reporting conflicts without mutating either branch.
pub(crate) fn preview_branches(
    persistence: &mut StoragePersistence,
    source: &BranchCatalogRecord,
    target: &BranchCatalogRecord,
    strategy: PromotionStrategy,
) -> Result<BranchPreview, EngineError> {
    let strategy_result = match strategy {
        PromotionStrategy::Strict => ConflictStrategyResult::Refused,
        PromotionStrategy::SourceWins => ConflictStrategyResult::SourceWins,
    };
    let (branch_point, entities) = three_way(persistence, source, target)?;

    let mut conflicts = Vec::new();
    let mut promoted = Vec::new();
    for entity in &entities {
        let source_value = entity.source.as_ref();
        let target_value = entity.target.as_ref();
        let base_value = entity.base.as_ref();

        // A source-side change is what a promotion would carry — the capabilities
        // whose derived state it would disposition. Duplicates are harmless:
        // `branch_workflow_coverage` tests membership, not multiplicity.
        if changed(source_value, base_value) {
            promoted.push(entity.capability);
        }

        if !(changed(source_value, base_value) && changed(target_value, base_value)) {
            continue;
        }
        if normalized(source_value) == normalized(target_value) {
            continue; // both sides converged on the same change
        }

        let source_present = matches!(entity.source, Some(EntitySummary::Present(_)));
        let target_present = matches!(entity.target, Some(EntitySummary::Present(_)));
        let kind = if source_present && target_present {
            ConflictKind::ValueDivergence
        } else {
            ConflictKind::ModifyDeleteDivergence
        };

        let adapter = adapter_for(entity.capability);
        conflicts.push(PreviewConflict::new(
            entity.capability,
            entity.space.clone(),
            entity.identity.clone(),
            authored_value_of(adapter.as_ref(), source_value)?,
            authored_value_of(adapter.as_ref(), target_value)?,
            kind,
            strategy_result,
        ));
    }

    // Fold in the collection-config conflicts a promotion would hit (incompatible
    // dimension/metric, or a source-side delete of a collection the target
    // reshaped) — the generic three-way scans only vector data rows, not the
    // config metadata, so without this a preview reports clean on a promotion the
    // service would refuse. Read-only: the carry mutations are discarded.
    let source_spaces = registered_spaces(persistence, source)?;
    // Preview reports conflicts only and discards the carry mutations, so the
    // deregistered-space config cleanup (#2972, a mutation-only concern with no
    // conflict) does not apply here: pass an empty set so every space keeps its
    // full three-way conflict scan.
    let (_, collection_conflicts) = plan_collection_promotion(
        persistence,
        source,
        target,
        &source_spaces,
        &[],
        strategy_result,
    )?;
    conflicts.extend(collection_conflicts);

    let coverage = branch_workflow_coverage(persistence, source, target, &promoted)?;
    Ok(BranchPreview::new(
        source.name().clone(),
        target.name().clone(),
        branch_point,
        strategy,
        conflicts,
        coverage,
    ))
}
