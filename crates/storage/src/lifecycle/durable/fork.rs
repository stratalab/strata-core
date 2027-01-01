//! The durable fork (fork redesign steps 2 and 3, #3475, #3917, #3915).
//!
//! A fork flushes its source first, so every row the child can read is in a
//! sealed table the source's manifest lists, and the child is a chain of
//! references to those tables: no row is copied and no table is written for
//! the child. A source whose chain would not fit a child materializes its
//! deepest layers first, so the chain the child references fits (#3917). The
//! durable order is the source's manifest, the branch catalog, then the
//! child's manifest; a failure at any step fails the fork
//! and leaves no child. A crash between the catalog and the child's manifest
//! leaves a catalog record with no manifest, which the next open reattaches
//! (`reattach_fork_children`, `bootstrap.rs`).
//!
//! The fork lives outside `bootstrap.rs`, which the source guards keep free of
//! maintenance: flushing and materializing the source are maintenance.

use super::maintenance::publish_table_manifest_after_flush;
use super::publish_slots::BranchPublishGuard;
use super::{branch_error, commit_error, require_admitted, LifecycleDurableLocalRuntime};
use crate::branch::read::BranchInheritedLayer;
use crate::commit::{CommitBranchGeneration, CommitBranchGenerationGuard};
use crate::lifecycle::flush::{install_prepared_durable_flush, prepare_durable_flush_with_budget};
use crate::lifecycle::rewrite_publication::verify_output_objects_not_swept;
use crate::lifecycle::table_manifest::publish_table_manifest_for_branch_with_budget;
use crate::lifecycle::{
    fork_source_materialization_request, require_fork_source_layer_materialized,
    telemetry_health_debt, FlushFrozenRequest, FlushTableIdentitySeed, FlushTableObjectId,
    LifecycleBranchForkOutcome, LifecycleError, LifecycleForkDestinationRecord,
    LifecycleMaterializationStatus, LifecycleOperationKind, MaintenanceTaskRequest,
    BRANCH_FLUSH_BUILDING, BRANCH_MATERIALIZATION_BUILDING, BRANCH_PUBLISH_IN_FLIGHT,
    BRANCH_SWEEP_DELETING_OUTPUT,
};
use strata_core::{BranchId, CommitVersion};

impl<S> LifecycleDurableLocalRuntime<'_, S> {
    /// The production fork: every API fork action (current, at a version, at
    /// a timestamp the API resolves) reaches it.
    pub(crate) fn fork_at_retained_version(
        &mut self,
        source: BranchId,
        destination: BranchId,
        destination_generation: CommitBranchGeneration,
        fork_version: CommitVersion,
        retained_floor: CommitVersion,
        created_at: Option<CommitVersion>,
    ) -> Result<LifecycleBranchForkOutcome, LifecycleError> {
        require_admitted(self.state, LifecycleOperationKind::OrdinaryMaintenance)?;
        let _quiesce = self.guard_set.try_begin_quiesce().map_err(commit_error)?;
        let _publish_guard = self.claim_fork_destination_publish_slot(destination)?;
        // Before anything durable changes: a destination the fork would
        // refuse must not cost the source a flush or lose a manifest.
        self.branch_catalog
            .require_destination_available(destination, destination_generation)?;
        let _source_guard = self.prepare_fork_source(source, fork_version)?;
        let previous = self.branch_catalog.fork_destination_record(destination);
        let mut published_tables = Vec::new();
        let outcome = {
            let services = &self.services;
            let budget = &self.budget;
            let sweep_staged = &self.sweep_staged_names;
            let data_block_bytes = self.open_plan.lifecycle_config().data_block_bytes();
            let compression = self.open_plan.lifecycle_config().table_compression();
            let published_tables = &mut published_tables;
            let mut builder = |child: BranchId,
                               fork_version: CommitVersion,
                               rows: Vec<crate::row::StorageRow>| {
                super::bootstrap::build_and_publish_fork_table(
                    services,
                    budget,
                    data_block_bytes,
                    compression,
                    sweep_staged,
                    child,
                    destination_generation,
                    fork_version,
                    &rows,
                    published_tables,
                )
            };
            // #2855: COW only over durably cataloged tables — a volatile
            // layer target guarantees the child-manifest publish fails.
            let table_catalog = &self.table_catalog;
            let is_durable = |identity: &crate::table::TableIdentity| {
                table_catalog.object_for_identity(identity).is_some()
            };
            self.branch_catalog
                .fork_at_retained_version_with_unsealed_builder(
                    source,
                    destination,
                    destination_generation,
                    fork_version,
                    retained_floor,
                    created_at,
                    Some(&mut builder),
                    Some(&is_durable),
                )?
        };
        // After the fork validates in memory: one it refuses there leaves a
        // dead generation's manifest, which is that generation's only record
        // of its tables while its tombstone may not be durable.
        if let Err(error) = self.remove_stale_fork_child_manifest(destination) {
            self.branch_catalog.undo_fork(destination, previous);
            return Err(error);
        }
        self.record_fork_tables(&outcome, published_tables);
        if let Err(error) = self.publish_branch_catalog() {
            self.undo_failed_fork(destination, previous, FailedForkPublish::BranchCatalog);
            return Err(error);
        }
        if let Err(error) = self.publish_fork_child_table_manifest(&outcome) {
            self.undo_failed_fork(destination, previous, FailedForkPublish::ChildManifest);
            return Err(error);
        }
        self.republish_all_branch_snapshots(); // BS2.3: publish the new/forked branch snapshot.
        Ok(outcome)
    }

    /// #3475: flush `source` so every row a fork can read from it is in a
    /// sealed table its durable manifest lists, materialize its deepest layers
    /// while its chain at `fork_version` does not fit a child (#3917), and
    /// return its publish slot.
    /// The slot is claimed first and held until the fork returns, so no
    /// background publish of the source lands between this one and the
    /// child's. A background flush of the source building off the lock, or a
    /// background publish holding its slot, refuses the fork with
    /// [`LifecycleError::BranchBusyOffLock`], which the storage API waits
    /// out. A failed flush or publish fails the fork before the catalog names
    /// a child.
    fn prepare_fork_source(
        &mut self,
        source: BranchId,
        fork_version: CommitVersion,
    ) -> Result<BranchPublishGuard, LifecycleError> {
        // A background flush building off the lock installs over the frozen
        // table it read: flushing that table here would orphan its output.
        if self.has_active_flush_for_branch(source) {
            return Err(LifecycleError::BranchBusyOffLock {
                branch_id: source,
                reason: BRANCH_FLUSH_BUILDING,
            });
        }
        let guard = self.try_acquire_branch_publish_guard(source).ok_or(
            LifecycleError::BranchBusyOffLock {
                branch_id: source,
                reason: BRANCH_PUBLISH_IN_FLIGHT,
            },
        )?;
        // A table the catalog does not record (a volatile eager copy, #3795)
        // keeps every manifest of its branch from publishing until a reopen
        // rebuilds the copy. A fork of such a source copies: a chain naming
        // that table is not durable, so the child references none of the
        // source's tables and needs none of them flushed or published.
        if self.holds_uncatalogued_table(source)? {
            return Ok(guard);
        }
        // A flush seals one frozen table; drain the pool, then seal the
        // active table the same way. A rotation the budget refuses fails the
        // fork with the budget's typed error.
        let frozen = self
            .branch_catalog
            .branch_state(source)?
            .frozen_table_count();
        for _ in 0..frozen {
            self.flush_fork_source_frozen(source)?;
        }
        if self.branch_catalog.branch_state(source)?.active_row_count() > 0 {
            self.rotate_active_for_flush_unadmitted(source)?;
            self.flush_fork_source_frozen(source)?;
        }
        self.materialize_fork_source_to_fit(source, fork_version)?;
        self.publish_fork_source_manifest_debt(source)?;
        Ok(guard)
    }

    /// #3917: materialize `source`'s deepest inherited layer, one at a time,
    /// until its chain at `fork_version` fits a child. The fork then
    /// references the shorter chain instead of copying it, and the source and
    /// every later fork of it share that chain. Each is the foreground
    /// `Materialize`: it writes the layer's rows into tables the source owns
    /// and publishes the source's manifest, under the slot the fork holds. A
    /// publish that fails leaves debt, which the fork pays at once by
    /// publishing again, and fails on if that fails too: the catalog cannot
    /// always see the debt (a materialization that wrote no table). One that
    /// fails fails the fork before the catalog names a child; the layers it
    /// already materialized stay, each its own install, which no read can
    /// tell from the layer. Each records the replaced layer's tables as
    /// reclaim debt and queues the table-object mark, as the task does. A
    /// materialization of the source building off the lock refuses the fork
    /// with [`LifecycleError::BranchBusyOffLock`], which the storage API
    /// waits out: its install would find its layer gone, its work wasted.
    fn materialize_fork_source_to_fit(
        &mut self,
        source: BranchId,
        fork_version: CommitVersion,
    ) -> Result<(), LifecycleError> {
        while let Some(layer_index) = self
            .branch_catalog
            .branch_state(source)?
            .layer_to_materialize_for_fork(fork_version)
            .map_err(branch_error)?
        {
            if self.has_active_materialization_for_branch(source) {
                return Err(LifecycleError::BranchBusyOffLock {
                    branch_id: source,
                    reason: BRANCH_MATERIALIZATION_BUILDING,
                });
            }
            let branch = self.branch_catalog.branch_state(source)?;
            let layers = branch.inherited_layers().len();
            let replaced_tables = branch
                .inherited_layers()
                .get(layer_index)
                .map_or(0, BranchInheritedLayer::table_count);
            let request = fork_source_materialization_request(branch, layer_index)?;
            // #2553, #3823: a materialization's outputs have positional names
            // that a retried fork derives again, so it derives its crashed
            // attempt's orphans, which a sweep stage may be deleting off the
            // lock. The fork waits the stage out, as it does for its flush.
            let outcome = self
                .materialize_inherited_layer(&request)
                .map_err(|error| fork_source_busy_while_swept(source, error))?;
            self.publish_branch_snapshot(source);
            require_fork_source_layer_materialized(
                layers,
                self.branch_catalog
                    .branch_state(source)?
                    .inherited_layers()
                    .len(),
            )?;
            if outcome.status() == LifecycleMaterializationStatus::CompletedManifestDebt {
                self.publish_fork_source_manifest(source)?;
            }
            self.maintenance
                .note_reclaim_debt(u64::try_from(replaced_tables).unwrap_or(u64::MAX).max(1));
            // Rationale: best-effort, as after a `Materialize` task; a refused
            // enqueue only defers the reclaim to the next cycle.
            let _ =
                self.enqueue_maintenance(MaintenanceTaskRequest::table_object_retention(source));
        }
        Ok(())
    }

    fn holds_uncatalogued_table(&self, source: BranchId) -> Result<bool, LifecycleError> {
        let catalog = &self.table_catalog;
        Ok(self
            .branch_catalog
            .branch_state(source)?
            .owned_levels()
            .iter()
            .flatten()
            .any(|table| {
                catalog
                    .object_for_identity(table.descriptor().identity())
                    .is_none()
            }))
    }

    /// One flush of `source`'s frozen tables, published with the source's
    /// manifest; the caller holds the source's publish slot.
    fn flush_fork_source_frozen(&mut self, source: BranchId) -> Result<(), LifecycleError> {
        let generation = self
            .branch_catalog
            .registry()
            .lookup(source)
            .map_err(commit_error)?
            .generation();
        let request = fork_source_flush_request(source)?;
        let Some(prepared) = prepare_durable_flush_with_budget(
            self.branch_catalog.branch_state(source)?,
            self.services.table_object(),
            self.services.table_reader(),
            &request,
            Some(&self.budget),
            self.open_plan.lifecycle_config().data_block_bytes(),
            self.open_plan.lifecycle_config().table_compression(),
            // Publish and install share this lock hold: the mark cannot
            // interleave, so no in-flight pin is needed.
            None,
        )?
        else {
            return Ok(());
        };
        // #2553, #3823: a flush names its tables by their content, so a retried
        // fork derives the names of its crashed attempt's orphans, which a
        // sweep stage may be deleting off the lock. Adopting one would have the
        // child's manifest name a deleted object. The fork waits the stage out
        // instead (the API retries), and the orphan stays for the sweep.
        if let Err(error) = verify_output_objects_not_swept(
            &prepared.output_object_names(),
            &self.sweep_staged_names,
            self.services.table_object(),
        ) {
            return Err(fork_source_busy_while_swept(source, error));
        }
        let outcome = {
            let branch = self
                .branch_catalog
                .branch_state_mut(source, CommitBranchGenerationGuard::exact(generation))?;
            install_prepared_durable_flush(branch, prepared)
        };
        if let Some(failure) = outcome.failure() {
            return Err(failure.clone());
        }
        let publish_error = publish_table_manifest_after_flush(
            self.branch_catalog.branch_state(source)?,
            self.services.table_manifest(),
            &mut self.table_catalog,
            Some(&self.budget),
            &outcome,
        );
        // BS2.3: the flush installed a table whether or not its publish landed.
        self.publish_branch_snapshot(source);
        self.note_cache_preheat_trigger();
        publish_error.map_or(Ok(()), Err)
    }

    /// Publish `source`'s manifest when it holds a table the catalog records
    /// that no confirmed manifest lists (an earlier flush whose publish was
    /// deferred or failed, #3741): the child's manifest will name it.
    fn publish_fork_source_manifest_debt(
        &mut self,
        source: BranchId,
    ) -> Result<(), LifecycleError> {
        let branch = self.branch_catalog.branch_state(source)?;
        let catalog = &self.table_catalog;
        let indebted = super::close::close_publishes_branch_manifest(
            branch.owned_levels().iter().flatten().map(|table| {
                let identity = table.descriptor().identity();
                (
                    catalog.object_for_identity(identity).is_some(),
                    catalog.is_durable_base(identity),
                )
            }),
        );
        if !indebted {
            return Ok(());
        }
        self.publish_fork_source_manifest(source)
    }

    /// Publish `source`'s manifest under the slot the fork holds.
    fn publish_fork_source_manifest(&mut self, source: BranchId) -> Result<(), LifecycleError> {
        publish_table_manifest_for_branch_with_budget(
            self.branch_catalog.branch_state(source)?,
            self.services.table_manifest(),
            &mut self.table_catalog,
            Some(&self.budget),
        )
        .map(|_| ())
    }

    /// #3475: undo a fork one of whose publishes failed. A failed publish
    /// can still have landed (a rename whose directory sync failed reports
    /// failure with the bytes in place), so the undo removes what the fork
    /// may have written, newest first: the child's manifest, then the child's
    /// catalog entry, by republishing the catalog without it.
    ///
    /// A manifest that cannot be removed keeps the child, in memory and in
    /// the catalog: dropping it would leave a manifest naming a branch the
    /// catalog does not, which every later open refuses. A republish that
    /// fails leaves the disk naming the child until the next catalog publish,
    /// and an open before then reattaches it. Either way the fork records
    /// health debt, which stops pruning, so the source keeps the tables the
    /// next open recovers the child over.
    fn undo_failed_fork(
        &mut self,
        destination: BranchId,
        previous: LifecycleForkDestinationRecord,
        failed: FailedForkPublish,
    ) {
        if failed == FailedForkPublish::ChildManifest
            && self.remove_stale_fork_child_manifest(destination).is_err()
        {
            self.republish_all_branch_snapshots();
            self.record_failed_fork_debt(
                "a failed fork's child manifest could not be removed; the child stays",
            );
            return;
        }
        self.branch_catalog.undo_fork(destination, previous);
        if self.publish_branch_catalog().is_err() {
            self.record_failed_fork_debt(
                "a failed fork's child is still in the durable branch catalog; \
                 the next open reattaches it",
            );
        }
    }

    fn record_failed_fork_debt(&mut self, reason: &'static str) {
        // A reason this crate writes is always a valid fault, so the health
        // builds; there is nothing to record if it does not.
        if let Ok(health) = telemetry_health_debt(reason) {
            self.record_recovery_health(Some(&health));
        }
    }
}

/// Which of a fork's durable publishes failed (#3475).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailedForkPublish {
    /// The branch catalog that names the child.
    BranchCatalog,
    /// The child's table manifest, after its catalog landed.
    ChildManifest,
}

/// The flush request a fork's source flush issues for `source`.
fn fork_source_flush_request(source: BranchId) -> Result<FlushFrozenRequest, LifecycleError> {
    FlushFrozenRequest::new(
        source,
        None,
        FlushTableIdentitySeed::new(format!("source-flush-at-fork-{source}"))?,
        FlushTableObjectId::new(format!("source-flush-at-fork-{source}"))?,
    )
}

/// #2553, #3823: an error a fork's source flush or materialization returns,
/// with a race against a sweep stage deleting its outputs turned into
/// [`LifecycleError::BranchBusyOffLock`], which the storage API waits out.
fn fork_source_busy_while_swept(source: BranchId, error: LifecycleError) -> LifecycleError {
    if error.is_rewrite_output_sweep_race() {
        LifecycleError::BranchBusyOffLock {
            branch_id: source,
            reason: BRANCH_SWEEP_DELETING_OUTPUT,
        }
    } else {
        error
    }
}

#[cfg(test)]
mod tests {
    use super::fork_source_busy_while_swept;
    use crate::lifecycle::{LifecycleError, BRANCH_SWEEP_DELETING_OUTPUT};
    use strata_core::BranchId;

    // A fork waits out a sweep deleting its source's outputs, and fails on
    // anything else with the error it got.
    #[test]
    fn a_fork_source_error_is_busy_only_when_it_raced_a_sweep() {
        let source = BranchId::from_bytes([0x31; BranchId::BYTE_LEN]);
        let raced = LifecycleError::RewriteOutputRacedSweep {
            object: crate::object::ObjectName::new("tables/raced").expect("object name"),
        };
        assert!(matches!(
            fork_source_busy_while_swept(source, raced),
            LifecycleError::BranchBusyOffLock { branch_id, reason }
                if branch_id == source && reason == BRANCH_SWEEP_DELETING_OUTPUT
        ));
        let other = LifecycleError::MaintenanceTaskFailed { reason: "other" };
        assert!(matches!(
            fork_source_busy_while_swept(source, other),
            LifecycleError::MaintenanceTaskFailed { reason: "other" }
        ));
    }
}
