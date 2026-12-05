//! #3856 test seam: a table-object sweep held between its phases, so the
//! whole-database simulator can run other actions while the sweep's names are
//! staged for deletion.
//!
//! The inline scheduler sweeps in one lock hold
//! (`run_quarantine_maintenance_task`), so no other operation ever meets a
//! staged name there. A background worker sweeps in three phases instead
//! (`drain_durable_background_round`): the mark under the lock registers its
//! candidates as staged, the quarantine publishes and source deletes run off
//! the lock, and the fold-back runs under the lock and forgets the names. This
//! seam runs those same phases, one per call, so an action can land in either
//! window: names staged but not yet deleted (#3823, #3845), or deleted but not
//! yet folded back (#3619).

use super::{map_lifecycle_error, StorageApiResult, StorageRuntime, StorageRuntimeInner};
use crate::lifecycle::{
    DurableBackgroundMaintenanceStep, MaintenanceTaskRequest as LifecycleMaintenanceTaskRequest,
    SweepStageInputs, SweepStaged,
};
use crate::object::ObjectName;

/// A sweep the seam holds between phases.
pub(super) enum HeldTableObjectSweep {
    /// Marked under the lock: the candidates are staged, nothing is deleted.
    Started(Box<SweepStageInputs>),
    /// Quarantined and the sources deleted off the lock; not yet folded back.
    Staged(Box<SweepStaged>),
}

impl std::fmt::Debug for HeldTableObjectSweep {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Started(_) => "HeldTableObjectSweep::Started",
            Self::Staged(_) => "HeldTableObjectSweep::Staged",
        })
    }
}

/// Where the held sweep stands after a seam call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HeldSweepPhase {
    /// No sweep is held: nothing was unreferenced, the sweep deferred, or the
    /// runtime is not durable.
    Idle,
    /// Marked: the candidates are staged, and nothing is deleted yet.
    Started,
    /// Quarantined and the sources deleted; the fold-back is pending.
    Staged,
    /// Folded back under the lock: the names are forgotten.
    Released,
}

impl StorageRuntime<'_> {
    /// Starts a table-object sweep the way a background worker does, and
    /// holds it after the mark. A sweep already held stays as it is.
    pub(crate) fn hold_table_object_sweep_for_test(&mut self) -> StorageApiResult<HeldSweepPhase> {
        if self.held_sweep.is_some() {
            return Ok(self.held_sweep_phase());
        }
        let StorageRuntimeInner::DurableOwned(slot) = &self.inner else {
            return Ok(HeldSweepPhase::Idle);
        };
        let step = {
            let mut runtime = slot.lock();
            // Rationale: a coalesced or refused enqueue only means a sweep is
            // already queued or cannot run; the start below finds out which.
            let _ = runtime.enqueue_maintenance(LifecycleMaintenanceTaskRequest::quarantine());
            runtime
                .start_next_background_quarantine_sweep()
                .map_err(map_lifecycle_error)?
        };
        match step {
            Some(DurableBackgroundMaintenanceStep::SweepStage(inputs)) => {
                self.held_sweep = Some(HeldTableObjectSweep::Started(inputs));
                Ok(self.held_sweep_phase())
            }
            // The mark found nothing to sweep or deferred; the start already
            // finished its task.
            _ => Ok(HeldSweepPhase::Idle),
        }
    }

    /// Runs the held sweep's next phase: the quarantine publishes and source
    /// deletes off the lock, then the fold-back under it.
    pub(crate) fn advance_held_table_object_sweep_for_test(
        &mut self,
    ) -> StorageApiResult<HeldSweepPhase> {
        match self.held_sweep.take() {
            None => Ok(HeldSweepPhase::Idle),
            Some(HeldTableObjectSweep::Started(inputs)) => {
                self.held_sweep = Some(HeldTableObjectSweep::Staged(Box::new(inputs.stage())));
                Ok(HeldSweepPhase::Staged)
            }
            Some(HeldTableObjectSweep::Staged(staged)) => {
                let StorageRuntimeInner::DurableOwned(slot) = &self.inner else {
                    return Ok(HeldSweepPhase::Idle);
                };
                let mut runtime = slot.lock();
                let swept = runtime
                    .finish_quarantine_sweep(*staged)
                    .map_err(map_lifecycle_error)?;
                runtime.forget_swept_table_objects(&swept);
                Ok(HeldSweepPhase::Released)
            }
        }
    }

    /// The names the runtime's sweep registry holds as staged: every name a
    /// sweep has marked and not yet folded back (NAME-002).
    pub(crate) fn sweep_staged_names_for_test(&self) -> Vec<ObjectName> {
        match &self.inner {
            StorageRuntimeInner::DurableOwned(slot) => {
                slot.lock().sweep_staged_table_outputs().snapshot()
            }
            StorageRuntimeInner::Cache(_) | StorageRuntimeInner::Closed => Vec::new(),
        }
    }

    fn held_sweep_phase(&self) -> HeldSweepPhase {
        match &self.held_sweep {
            None => HeldSweepPhase::Idle,
            Some(HeldTableObjectSweep::Started(_)) => HeldSweepPhase::Started,
            Some(HeldTableObjectSweep::Staged(_)) => HeldSweepPhase::Staged,
        }
    }
}
