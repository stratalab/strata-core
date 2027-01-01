//! Fork and inherited-layer attachment helpers for branch-local state.

use super::BranchLocalState;
use crate::branch::error::{BranchRuntimeError, BranchRuntimeResult};
use crate::branch::facts::{InheritedLayerDescriptor, InheritedLayerStatus};
use crate::branch::read::{inherited_table_count, BranchInheritedLayer, BranchOwnedTable};
use std::collections::BTreeSet;
use strata_core::{BranchId, CommitVersion};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct BranchForkOutcome {
    source_branch_id: BranchId,
    destination_branch_id: BranchId,
    fork_version: CommitVersion,
    inherited_layer_count: usize,
    inherited_table_count: usize,
}

impl BranchForkOutcome {
    pub(crate) const fn source_branch_id(self) -> BranchId {
        self.source_branch_id
    }

    pub(crate) const fn destination_branch_id(self) -> BranchId {
        self.destination_branch_id
    }

    pub(crate) const fn fork_version(self) -> CommitVersion {
        self.fork_version
    }

    pub(crate) const fn inherited_layer_count(self) -> usize {
        self.inherited_layer_count
    }

    pub(crate) const fn inherited_table_count(self) -> usize {
        self.inherited_table_count
    }
}

impl BranchLocalState {
    /// #3515: the retained-history floor a fork child inherits from its source.
    /// A child references the source's `<= V` tables (and a materialization
    /// later copies them), which the source may have pruned below its floor — so the child
    /// inherits that floor verbatim (pre-floor history is unavailable to it
    /// too). The one place this policy lives; a future rule (e.g. bounding by
    /// the fork version) changes here.
    pub(crate) const fn fork_child_retained_floor(
        source_floor: Option<CommitVersion>,
    ) -> Option<CommitVersion> {
        source_floor
    }

    /// #3515/#3794: a fork child inherits its source's retained history — the
    /// floor ([`Self::fork_child_retained_floor`]) and the timestamp coverage
    /// that attests it. A manifest records a floor only together with that
    /// coverage (the retained-history extension), so a child that took the
    /// floor alone lost it at the next reopen and then answered reads of
    /// versions its source had pruned (MVCC-009).
    pub(crate) fn inherit_retained_history(&mut self, source: &Self) {
        self.set_retained_history_floor(Self::fork_child_retained_floor(
            source.retained_history_floor(),
        ));
        self.set_timestamp_coverage(source.timestamp_coverage());
    }

    pub(crate) fn attach_inherited_layers(
        &mut self,
        layers: Vec<BranchInheritedLayer>,
    ) -> BranchRuntimeResult<BranchForkOutcome> {
        self.validate_inherited_attach(&layers)?;
        let inherited_layer_count = layers.len();
        let inherited_table_count = inherited_table_count(&layers);
        self.inherited_layers = layers;
        self.refresh_observed_row_facts();
        Ok(BranchForkOutcome {
            source_branch_id: self
                .inherited_layers
                .first()
                .map_or(self.branch_id, BranchInheritedLayer::source_branch_id),
            destination_branch_id: self.branch_id,
            fork_version: self
                .inherited_layers
                .first()
                .map_or(CommitVersion::ZERO, BranchInheritedLayer::fork_version),
            inherited_layer_count,
            inherited_table_count,
        })
    }

    /// A test convenience over the one fork shape: forks this branch at its
    /// newest row through [`Self::fork_chain_at`] and
    /// [`Self::fork_into_empty_child_with_chain`]. Product forks go through
    /// the lifecycle's `fork_at_retained_version`.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn fork_into_empty_child(
        &self,
        destination_branch_id: BranchId,
    ) -> BranchRuntimeResult<(Self, BranchForkOutcome)> {
        if destination_branch_id == self.branch_id {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "fork source and destination branches must differ",
            });
        }
        if !self.active.is_empty() || !self.frozen.is_empty() {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "fork source must flush active and frozen rows before inheritance capture",
            });
        }
        let observed_rows = self.observe_rows();
        if observed_rows.max_commit_version.is_none() {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "fork source must contain at least one retained row",
            });
        }

        let fork_version = observed_rows
            .max_commit_version
            .expect("fork source retained-row precondition checked");
        let layers = self.fork_chain_at(fork_version)?;
        self.fork_into_empty_child_with_chain(destination_branch_id, fork_version, layers)
    }

    /// Copy-on-write fork at `fork_version = V`: a child that references this
    /// branch's tables through `layers`, the chain [`Self::fork_chain_at`]
    /// built for V, instead of copying its `<= V` rows. The caller
    /// (`fork_at_retained_version`) gates this on every `<= V` row of this
    /// branch being in a table (the source may hold `> V` active or frozen
    /// rows; they are outside the fork), so the chain's version-capped reads
    /// reproduce `source as_of V`.
    pub(crate) fn fork_into_empty_child_with_chain(
        &self,
        destination_branch_id: BranchId,
        fork_version: CommitVersion,
        layers: Vec<BranchInheritedLayer>,
    ) -> BranchRuntimeResult<(Self, BranchForkOutcome)> {
        if destination_branch_id == self.branch_id {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "fork source and destination branches must differ",
            });
        }
        if layers.is_empty() {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "fork source must contain at least one retained row at or before the fork version",
            });
        }
        let mut child = Self::new(destination_branch_id, self.config)?;
        // #3515: the chain references this branch's tables, which it may have
        // pruned below its retained-history floor, so the child inherits that
        // floor too. Without it a legal fork (at/above the floor) yields a child
        // that serves discarded pre-floor history and can fork grandchildren
        // below it (MVCC-009).
        child.inherit_retained_history(self);
        let attach_outcome = child.attach_inherited_layers(layers)?;
        let outcome = BranchForkOutcome {
            source_branch_id: self.branch_id,
            destination_branch_id,
            fork_version,
            inherited_layer_count: attach_outcome.inherited_layer_count(),
            inherited_table_count: attach_outcome.inherited_table_count(),
        };
        Ok((child, outcome))
    }

    /// #3913: the inherited layers a child forked from this branch at
    /// `fork_version = V` reads, nearest-first: this branch's owned tables as a
    /// layer at V, then each of this branch's own inherited layers capped at
    /// the earlier of V and that layer's fork version. Each layer keeps only
    /// the tables holding a row at or below its cap (a table straddling the cap
    /// is read capped), and a layer left with no table is dropped. A
    /// materialized layer is skipped: its rows are in this branch's owned
    /// tables. A copied layer keeps its readable status (a materializing layer
    /// stays materializing). The one definition of a fork's chain: the fork,
    /// its fit test and recovery's reattach all read it.
    pub(crate) fn fork_chain_at(
        &self,
        fork_version: CommitVersion,
    ) -> BranchRuntimeResult<Vec<BranchInheritedLayer>> {
        let mut layers = Vec::with_capacity(self.inherited_layers.len() + 1);
        if let Some(layer) = capped_fork_layer(
            self.branch_id,
            fork_version,
            InheritedLayerStatus::Active,
            self.owned_levels(),
        )? {
            layers.push(layer);
        }
        for layer in &self.inherited_layers {
            let status = layer.status();
            match status {
                InheritedLayerStatus::Active | InheritedLayerStatus::Materializing => {}
                InheritedLayerStatus::Materialized => continue,
                InheritedLayerStatus::Unavailable => {
                    return Err(BranchRuntimeError::InvalidInheritedLayer {
                        reason: "unavailable inherited layers cannot be forked",
                    });
                }
            }
            let cap = layer.fork_version().min(fork_version);
            if let Some(capped) =
                capped_fork_layer(layer.source_branch_id(), cap, status, layer.owned_levels())?
            {
                layers.push(capped);
            }
        }
        Ok(layers)
    }

    /// #3913: whether `chain` (from [`Self::fork_chain_at`]) can attach to a
    /// fresh child of this branch: the chain-shape rules and the depth limit.
    /// A product fork whose chain cannot materializes its source until it
    /// does (#3917).
    pub(crate) fn fork_chain_attaches(&self, chain: &[BranchInheritedLayer]) -> bool {
        chain.len() <= self.config.max_inherited_layers()
            && validate_inherited_chain_shape(chain).is_ok()
    }

    /// #3917: the inherited layer a fork at `fork_version` materializes
    /// before it can reference this branch's chain: the deepest one in the
    /// chain (a `Materialized` layer is not: [`Self::fork_chain_at`] skips
    /// it), while the chain does not fit a child (the depth limit or the
    /// shape rules). `None` when it fits, when it is empty, or when no such
    /// layer is left. Each materialization removes the layer, so a fork that
    /// repeats this until `None` ends.
    pub(crate) fn layer_to_materialize_for_fork(
        &self,
        fork_version: CommitVersion,
    ) -> BranchRuntimeResult<Option<usize>> {
        let chain = self.fork_chain_at(fork_version)?;
        if chain.is_empty() || self.fork_chain_attaches(&chain) {
            return Ok(None);
        }
        Ok(self
            .inherited_layers
            .iter()
            .rposition(|layer| layer.status() != InheritedLayerStatus::Materialized))
    }

    fn validate_inherited_attach(
        &self,
        layers: &[BranchInheritedLayer],
    ) -> BranchRuntimeResult<()> {
        if !self.inherited_layers.is_empty() {
            return Err(BranchRuntimeError::InvalidBranchState {
                reason: "branch already has inherited layers",
            });
        }
        if !self.active.is_empty() || !self.frozen.is_empty() || self.owned_table_count() != 0 {
            return Err(BranchRuntimeError::InvalidBranchState {
                reason: "inherited layers can only attach to an empty own branch state",
            });
        }
        if layers.is_empty() {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "inherited layer attach must include at least one layer",
            });
        }
        if layers.len() > self.config.max_inherited_layers() {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "inherited layer count exceeds branch runtime configuration",
            });
        }
        validate_inherited_chain_shape(layers)
    }
}

/// The layer over `levels` that a fork at `cap` inherits from `source`, with
/// `status`: the tables holding at least one row at or below `cap` (a table
/// entirely above it has no in-fork row, and a layer would reject it). `None`
/// when no table qualifies.
fn capped_fork_layer(
    source: BranchId,
    cap: CommitVersion,
    status: InheritedLayerStatus,
    levels: &[Vec<BranchOwnedTable>],
) -> BranchRuntimeResult<Option<BranchInheritedLayer>> {
    let levels: Vec<Vec<BranchOwnedTable>> = levels
        .iter()
        .map(|level| {
            level
                .iter()
                .filter(|table| table.facts().commit_range().min() <= cap)
                .cloned()
                .collect()
        })
        .collect();
    let table_count: usize = levels.iter().map(Vec::len).sum();
    if table_count == 0 {
        return Ok(None);
    }
    BranchInheritedLayer::new(
        InheritedLayerDescriptor::new(source, cap, status, table_count),
        levels,
    )
    .map(Some)
}

/// #3913: the shape every inherited-layer chain keeps, at fork, at attach and
/// at table-manifest recovery: nearest-first by fork version, no unavailable
/// layer, and no two layers from one source at one fork version (the table
/// manifest format's own rule). A source may appear more than once, even with
/// the child's own id: a deleted name re-created as a fork of its descendant
/// inherits its earlier generation's tables, and each layer keeps its own
/// tables and its own fork-version cap.
pub(crate) fn validate_inherited_chain_shape(
    layers: &[BranchInheritedLayer],
) -> BranchRuntimeResult<()> {
    let mut previous_fork_version = None::<CommitVersion>;
    let mut sources = BTreeSet::<([u8; BranchId::BYTE_LEN], u64)>::new();
    for layer in layers {
        if !sources.insert((
            *layer.source_branch_id().as_bytes(),
            layer.fork_version().as_u64(),
        )) {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "inherited layers must not repeat a source at one fork version",
            });
        }
        if previous_fork_version.is_some_and(|previous| layer.fork_version() > previous) {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "inherited layers must be ordered nearest-first by fork version",
            });
        }
        previous_fork_version = Some(layer.fork_version());
        if layer.status() == InheritedLayerStatus::Unavailable {
            return Err(BranchRuntimeError::InvalidInheritedLayer {
                reason: "an inherited-layer chain must not hold an unavailable layer",
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::BranchLocalState;
    use crate::branch::config::BranchRuntimeConfig;
    use crate::branch::error::BranchRuntimeError;
    use crate::branch::facts::{InheritedLayerDescriptor, InheritedLayerStatus};
    use crate::branch::read::{BranchInheritedLayer, BranchTimestampCoverage};
    use strata_core::{BranchId, CommitVersion, Timestamp};

    fn state(byte: u8) -> BranchLocalState {
        BranchLocalState::new(
            BranchId::from_bytes([byte; BranchId::BYTE_LEN]),
            BranchRuntimeConfig::default(),
        )
        .expect("branch state")
    }

    /// #3794: a fork child takes its source's floor AND the coverage that
    /// attests it, which is what lets its manifest carry the floor; an
    /// unpruned source passes on no floor and its own coverage.
    #[test]
    fn a_fork_child_inherits_the_source_floor_with_its_coverage() {
        let mut pruned = state(1);
        pruned.set_retained_history_floor(Some(CommitVersion::new(5)));
        pruned.set_timestamp_coverage(BranchTimestampCoverage::complete_since(
            Timestamp::from_micros(50),
        ));
        let mut child = state(2);
        child.inherit_retained_history(&pruned);
        assert_eq!(child.retained_history_floor(), Some(CommitVersion::new(5)));
        assert_eq!(
            child.timestamp_coverage(),
            BranchTimestampCoverage::complete_since(Timestamp::from_micros(50))
        );

        let mut unpruned = state(3);
        unpruned.set_timestamp_coverage(BranchTimestampCoverage::complete());
        let mut child = state(4);
        child.inherit_retained_history(&unpruned);
        assert_eq!(child.retained_history_floor(), None);
        assert_eq!(
            child.timestamp_coverage(),
            BranchTimestampCoverage::complete()
        );
    }

    /// #3913: a fork refuses a source holding an unavailable layer, and skips
    /// a materialized one (its rows are in the source's own tables). Attach
    /// and manifest recovery both refuse an unavailable layer, so only a state
    /// built past them can hold one.
    #[test]
    fn a_fork_chain_refuses_an_unavailable_layer_and_skips_a_materialized_one() {
        let layer_source = BranchId::from_bytes([9; BranchId::BYTE_LEN]);
        let table = crate::branch::tests::branch_owned_table(
            layer_source,
            crate::branch::facts::BranchLevel::ZERO,
            "fork-chain-status-table",
            vec![crate::branch::tests::storage_row_with(
                layer_source,
                b"k".to_vec(),
                1,
                10,
                Timestamp::EPOCH,
                b"v".to_vec(),
            )],
        );
        let layer = |status| {
            BranchInheritedLayer::new_unchecked_for_test(
                InheritedLayerDescriptor::new(layer_source, CommitVersion::new(1), status, 1),
                vec![vec![table.clone()]],
            )
        };
        let mut source = state(5);
        source.inherited_layers = vec![layer(InheritedLayerStatus::Unavailable)];
        assert_eq!(
            source
                .fork_chain_at(CommitVersion::new(1))
                .expect_err("an unavailable layer refuses the fork"),
            BranchRuntimeError::InvalidInheritedLayer {
                reason: "unavailable inherited layers cannot be forked",
            }
        );
        source.inherited_layers = vec![layer(InheritedLayerStatus::Materialized)];
        assert!(source
            .fork_chain_at(CommitVersion::new(1))
            .expect("a materialized layer is skipped")
            .is_empty());
        // Direction control: the same layer, active, is in the chain.
        source.inherited_layers = vec![layer(InheritedLayerStatus::Active)];
        assert_eq!(
            source
                .fork_chain_at(CommitVersion::new(1))
                .expect("an active layer is kept")
                .len(),
            1
        );
    }

    /// #3917: a fork materializes its source's deepest layer while the
    /// source's chain does not fit a child: past the depth limit (here 2), or
    /// against the shape rules (one source twice at one fork version). A chain
    /// that fits, or an empty one, asks for nothing.
    #[test]
    fn a_fork_materializes_its_sources_deepest_layer_only_while_the_chain_does_not_fit() {
        let layer = |byte: u8, version: u64| {
            let layer_source = BranchId::from_bytes([byte; BranchId::BYTE_LEN]);
            BranchInheritedLayer::new_unchecked_for_test(
                InheritedLayerDescriptor::new(
                    layer_source,
                    CommitVersion::new(version),
                    InheritedLayerStatus::Active,
                    1,
                ),
                vec![vec![crate::branch::tests::branch_owned_table(
                    layer_source,
                    crate::branch::facts::BranchLevel::ZERO,
                    &format!("fork-materialize-{byte}-{version}"),
                    vec![crate::branch::tests::storage_row_with(
                        layer_source,
                        b"k".to_vec(),
                        1,
                        1,
                        Timestamp::EPOCH,
                        b"v".to_vec(),
                    )],
                )]],
            )
        };
        let mut source = BranchLocalState::new(
            BranchId::from_bytes([6; BranchId::BYTE_LEN]),
            BranchRuntimeConfig::new(3, 2, 8).expect("a depth limit of 2"),
        )
        .expect("branch state");
        let fork_version = CommitVersion::new(9);
        assert_eq!(
            source.layer_to_materialize_for_fork(fork_version),
            Ok(None),
            "an empty chain"
        );
        source.inherited_layers = vec![layer(7, 8), layer(8, 7)];
        assert_eq!(
            source.layer_to_materialize_for_fork(fork_version),
            Ok(None),
            "a chain at the limit fits"
        );
        source.inherited_layers = vec![layer(7, 8), layer(8, 7), layer(9, 6)];
        assert_eq!(
            source.layer_to_materialize_for_fork(fork_version),
            Ok(Some(2)),
            "past the limit: the deepest"
        );
        source.inherited_layers = vec![layer(7, 8), layer(7, 8)];
        assert_eq!(
            source.layer_to_materialize_for_fork(fork_version),
            Ok(Some(1)),
            "against the shape rules: the deepest"
        );
        // A `Materialized` layer is not in the chain: the deepest one that is.
        let materialized = layer(9, 6)
            .with_status(InheritedLayerStatus::Materialized)
            .expect("a materialized layer");
        source.inherited_layers = vec![layer(7, 8), layer(8, 7), layer(5, 5), materialized];
        assert_eq!(
            source.layer_to_materialize_for_fork(fork_version),
            Ok(Some(2)),
            "the deepest layer the chain holds"
        );
    }

    /// #3913: a chain attaches to a fork child only within the depth limit
    /// and the shape rules; a product fork whose chain does not materializes
    /// its source first (#3917). A source may
    /// repeat at different fork versions, never at one.
    #[test]
    fn a_fork_chain_attaches_only_within_the_depth_limit_and_the_shape_rules() {
        let layer = |byte: u8, version: u64| {
            BranchInheritedLayer::new_unchecked_for_test(
                InheritedLayerDescriptor::new(
                    BranchId::from_bytes([byte; BranchId::BYTE_LEN]),
                    CommitVersion::new(version),
                    InheritedLayerStatus::Active,
                    0,
                ),
                Vec::new(),
            )
        };
        let source = state(6);
        let limit = BranchRuntimeConfig::default().max_inherited_layers();
        let mut chain: Vec<BranchInheritedLayer> = (0..limit)
            .map(|index| {
                let index = u8::try_from(index).expect("a small depth limit");
                layer(10 + index, 100 - u64::from(index))
            })
            .collect();
        assert!(source.fork_chain_attaches(&chain), "at the limit");
        chain.push(layer(200, 1));
        assert!(!source.fork_chain_attaches(&chain), "past the limit");

        assert!(source.fork_chain_attaches(&[layer(7, 5), layer(7, 4)]));
        assert!(
            !source.fork_chain_attaches(&[layer(7, 5), layer(7, 5)]),
            "one source at one fork version twice"
        );
        assert!(
            !source.fork_chain_attaches(&[layer(7, 4), layer(8, 5)]),
            "not nearest-first"
        );
        assert!(
            !source.fork_chain_attaches(&[layer(7, 5)
                .with_status(InheritedLayerStatus::Unavailable)
                .expect("status")]),
            "an unavailable layer"
        );
    }

    /// #3515: a fork child inherits the source's retained-history floor
    /// verbatim (`None` stays unbounded; a floor carries through unchanged).
    #[test]
    fn fork_child_inherits_the_source_floor_verbatim() {
        assert_eq!(BranchLocalState::fork_child_retained_floor(None), None);
        assert_eq!(
            BranchLocalState::fork_child_retained_floor(Some(CommitVersion::new(7))),
            Some(CommitVersion::new(7))
        );
        assert_eq!(
            BranchLocalState::fork_child_retained_floor(Some(CommitVersion::ZERO)),
            Some(CommitVersion::ZERO)
        );
    }
}
