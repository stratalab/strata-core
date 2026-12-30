//! Per-branch table-manifest publish slots (#3747).
//!
//! A background publish claims its branch's slot under the runtime lock,
//! persists the manifest with the lock released, and gives the slot back only
//! after recording the result under the lock again (`finish_publish_phase`).
//! Every other holder claims and releases its slot within one lock hold. So
//! every claim happens under the runtime lock, and a slot seen held from
//! outside it is always an off-lock publish in flight. A second publish for
//! the branch defers instead of waiting. The close joins every background
//! worker before it takes the runtime lock, so it never finds a slot held
//! (DUR-022).

use crate::sync::{Arc, Mutex};
use std::collections::HashSet;
use std::sync::PoisonError;
use strata_core::BranchId;

/// The branches whose publish slot is held.
#[derive(Debug)]
pub(crate) struct BranchPublishSlots {
    held: Mutex<HashSet<BranchId>>,
}

/// A claim on one branch's publish slot. Dropping it releases the slot,
/// including on early return or panic.
pub(crate) struct BranchPublishGuard {
    slots: Arc<BranchPublishSlots>,
    branch_id: BranchId,
}

impl BranchPublishSlots {
    pub(crate) fn new() -> Self {
        Self {
            held: Mutex::new(HashSet::new()),
        }
    }

    /// Claim `branch_id`'s slot, or `None` when another publish for the branch
    /// holds it. Never waits: callers hold the runtime lock, which must never
    /// block on a slot.
    pub(crate) fn try_acquire(
        slots: &Arc<Self>,
        branch_id: BranchId,
    ) -> Option<BranchPublishGuard> {
        let mut held = slots.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.insert(branch_id).then(|| BranchPublishGuard {
            slots: Arc::clone(slots),
            branch_id,
        })
    }
}

impl Drop for BranchPublishGuard {
    fn drop(&mut self) {
        self.slots
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.branch_id);
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use super::BranchPublishSlots;
    use std::sync::Arc;
    use strata_core::BranchId;

    fn branch(byte: u8) -> BranchId {
        BranchId::from_bytes([byte; 16])
    }

    #[test]
    fn a_held_slot_refuses_a_second_claim_until_it_is_released() {
        let slots = Arc::new(BranchPublishSlots::new());
        let guard = BranchPublishSlots::try_acquire(&slots, branch(1)).expect("free slot");
        assert!(BranchPublishSlots::try_acquire(&slots, branch(1)).is_none());
        assert!(
            BranchPublishSlots::try_acquire(&slots, branch(2)).is_some(),
            "another branch's slot is independent"
        );
        drop(guard);
        assert!(BranchPublishSlots::try_acquire(&slots, branch(1)).is_some());
    }

    /// A publish whose persist panics gives its slot back as it unwinds, so
    /// the branch's next publish is not refused forever.
    #[test]
    fn a_slot_holder_that_panics_releases_its_slot() {
        let slots = Arc::new(BranchPublishSlots::new());
        let guard = BranchPublishSlots::try_acquire(&slots, branch(1)).expect("free slot");
        let holder = std::thread::spawn(move || {
            let _guard = guard;
            // `resume_unwind` skips the panic hook, which keeps the test output quiet.
            std::panic::resume_unwind(Box::new("publish panicked"));
        });
        assert!(holder.join().is_err(), "the holder panicked");
        assert!(BranchPublishSlots::try_acquire(&slots, branch(1)).is_some());
    }
}
