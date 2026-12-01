//! Recovery replay for already-durable commit records.

use super::{
    CommitBranchApplyTarget, CommitDurabilityClass, CommitFactAllocator, CommitLowerLayer,
    CommitMutationCounts, CommitOutcome, CommitOutcomeKind, CommitPhase, CommitRuntimeConfig,
    CommitRuntimeError, CommitRuntimeResult, CommitStamp, CommitTimelineEntry, CommitTimelineFact,
    CommitTimelineRowKind, CommitUnresolvedDurable, CommitUnresolvedDurableGate,
    CommitVisibilityFacts, CommitVisiblePublisher,
};
use crate::branch::read::{BranchHistoryOptions, BranchOwnRowMatch, BranchReadView};
use crate::format::WalRecord;
use crate::observability::perf_trace;
use crate::row::{StorageRow, StorageSpaceId};

#[derive(Debug)]
pub(crate) struct CommitReplayRuntime<'a, S, B, V> {
    config: &'a CommitRuntimeConfig,
    allocator: &'a mut CommitFactAllocator<S>,
    branch: &'a mut B,
    visible: &'a mut V,
    durable_gate: &'a CommitUnresolvedDurableGate,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CommitReplayRequest {
    record: WalRecord,
    durability: CommitDurabilityClass,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommitReplayAction {
    Applied,
    AlreadyApplied,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CommitReplayReport {
    action: CommitReplayAction,
    outcome: CommitOutcome,
    rows_checked: usize,
    rows_applied: usize,
    gate_cleared: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReplayDuplicateState {
    Absent,
    Exact,
    Mismatch,
    Partial,
}

impl<'a, S, B, V> CommitReplayRuntime<'a, S, B, V> {
    pub(crate) fn new(
        config: &'a CommitRuntimeConfig,
        allocator: &'a mut CommitFactAllocator<S>,
        branch: &'a mut B,
        visible: &'a mut V,
        durable_gate: &'a CommitUnresolvedDurableGate,
    ) -> Self {
        Self {
            config,
            allocator,
            branch,
            visible,
            durable_gate,
        }
    }
}

impl<S, B, V> CommitReplayRuntime<'_, S, B, V>
where
    B: CommitBranchApplyTarget,
    V: CommitVisiblePublisher,
{
    pub(crate) fn replay(
        &mut self,
        request: &CommitReplayRequest,
    ) -> CommitRuntimeResult<CommitReplayReport> {
        let read_view = self.branch.capture_read_view()?;
        self.replay_with_view(request, &read_view)
    }

    /// [`replay`](Self::replay) with a caller-provided read view. Capturing a
    /// view clones every owned-table reader handle plus construction
    /// validation — O(tables) per call — so a caller replaying a long WAL
    /// tail captures ONCE per branch and reuses it (replay-probe slice:
    /// per-record captures were ~169ms each at 1M scale with a table-heavy
    /// close state). A pre-replay view stays valid for every later record's
    /// duplicate classification: commit versions are unique and replayed in
    /// ascending order, so a record's (key, version) row can only already
    /// exist from a PRE-CRASH apply — never from an earlier record of this
    /// replay pass — and pre-crash state is exactly what the first capture
    /// observed.
    pub(crate) fn replay_with_view(
        &mut self,
        request: &CommitReplayRequest,
        read_view: &BranchReadView,
    ) -> CommitRuntimeResult<CommitReplayReport> {
        // Replay installs already-durable rows selected by the recovery phase.
        // It does not run normal mutating admission; callers that need
        // process-wide exclusion should quiesce normal commits before invoking
        // replay.
        self.config.validate()?;
        request.validate()?;
        if request.branch_id() != self.branch.branch_id() {
            return Err(CommitRuntimeError::BranchMismatch {
                expected: request.branch_id(),
                actual: self.branch.branch_id(),
            });
        }

        let matching_gate = self.matching_unresolved_gate(request)?;
        let rows = request.rows().to_vec();
        let version_floor = read_view.retained_history_floor();
        let timestamp_floor = read_view.timestamp_coverage().retained_timestamp_floor();
        let duplicate_state = settle_pruned_replay(
            classify_replay_rows(read_view, &rows)?,
            request.commit_version(),
            request.commit_timestamp(),
            version_floor,
            timestamp_floor,
            || match (version_floor, timestamp_floor) {
                (Some(version_floor), Some(timestamp_floor)) => {
                    missing_rows_superseded(read_view, &rows, version_floor, timestamp_floor)
                }
                _ => Ok(false),
            },
        )?;
        let stamp = request.stamp()?;
        let counts = replay_mutation_counts(&rows)?;
        let facts = replay_visibility_facts(stamp)?;

        let action = match duplicate_state {
            ReplayDuplicateState::Absent => {
                self.apply_rows_or_record_gate(
                    rows.clone(),
                    stamp,
                    request.durability(),
                    matching_gate,
                )?;
                CommitReplayAction::Applied
            }
            ReplayDuplicateState::Exact => {
                // #3792: the rows are already durable, so the apply funnel will
                // not record this commit on the retained timeline; the record
                // carries its stamp and wall-clock instant.
                self.branch.observe_already_applied_commit(
                    stamp.commit_version(),
                    stamp.commit_timestamp(),
                );
                if let Some(instant) = stamp.committed_at() {
                    self.branch
                        .observe_commit_instant(stamp.commit_version(), instant);
                }
                CommitReplayAction::AlreadyApplied
            }
            ReplayDuplicateState::Mismatch => {
                return Err(CommitRuntimeError::InvalidCommitState {
                    reason: "replay row conflicts with installed row facts",
                });
            }
            ReplayDuplicateState::Partial => {
                return Err(CommitRuntimeError::InvalidCommitState {
                    reason: "replay rows are only partially installed",
                });
            }
        };

        self.allocator
            .catch_up_to_recovered_version(stamp.commit_version());
        self.allocator
            .catch_up_to_recovered_timestamp(stamp.commit_timestamp());

        if let Err(source) = self.visible.publish_from_facts(facts) {
            self.record_applied_not_visible_if_needed(matching_gate, stamp, request.durability())?;
            return Err(CommitRuntimeError::durable_but_not_visible_with(
                request.branch_id(),
                request.commit_version(),
                "visible publication failed after replay apply",
                source,
            ));
        }

        let gate_cleared = if let Some(unresolved) = matching_gate {
            self.durable_gate.clear_exact(unresolved)?;
            true
        } else {
            false
        };

        let outcome = CommitOutcome::new(
            request.branch_id(),
            CommitOutcomeKind::Replay,
            CommitPhase::Replay,
            request.durability(),
            Some(stamp),
            counts,
            facts,
            None,
        )?;
        Ok(CommitReplayReport {
            action,
            outcome,
            rows_checked: rows.len(),
            rows_applied: if action == CommitReplayAction::Applied {
                rows.len()
            } else {
                0
            },
            gate_cleared,
        })
    }

    fn matching_unresolved_gate(
        &self,
        request: &CommitReplayRequest,
    ) -> CommitRuntimeResult<Option<CommitUnresolvedDurable>> {
        let Some(unresolved) = self.durable_gate.unresolved()? else {
            return Ok(None);
        };
        if unresolved.branch_id() == request.branch_id()
            && unresolved.commit_version() == request.commit_version()
            && unresolved.commit_timestamp() == request.commit_timestamp()
            && unresolved.durability() == request.durability()
        {
            return Ok(Some(unresolved));
        }
        // A write group's range fact (BS5.1 D1) covers first..=last: replays of the EARLIER
        // members in the range must proceed (without clearing the gate — only the range end's
        // replay clears it above), or recovery could never work through the group in version
        // order.
        if unresolved.covers_version(request.commit_version()) {
            return Ok(None);
        }
        Err(CommitRuntimeError::UnresolvedDurableCommit {
            branch_id: unresolved.branch_id(),
            commit_version: unresolved.commit_version(),
            reason: "different unresolved durable commit blocks replay",
        })
    }

    fn apply_rows_or_record_gate(
        &mut self,
        rows: Vec<StorageRow>,
        stamp: CommitStamp,
        durability: CommitDurabilityClass,
        matching_gate: Option<CommitUnresolvedDurable>,
    ) -> CommitRuntimeResult<()> {
        if let Err(source) = self.branch.append_committed_rows_atomically(rows) {
            let reason = "branch state rejected replay rows";
            if matching_gate.is_none() {
                self.durable_gate.record_unresolved(
                    CommitUnresolvedDurable::durable_not_applied_with_facts(
                        stamp, durability, reason,
                    )?,
                )?;
            }
            return Err(CommitRuntimeError::durable_but_not_visible_with(
                stamp.branch_id(),
                stamp.commit_version(),
                reason,
                source,
            ));
        }
        // #3112 S2b: restore the commit's recorded wall-clock instant (durable
        // in the WAL record since S2a) onto the timeline entry the row-driven
        // funnel just created. This is the path that carries `committed_at`
        // across a reopen, so recovered history keeps its real dates.
        if let Some(instant) = stamp.committed_at() {
            self.branch
                .observe_commit_instant(stamp.commit_version(), instant);
        }
        Ok(())
    }

    fn record_applied_not_visible_if_needed(
        &self,
        matching_gate: Option<CommitUnresolvedDurable>,
        stamp: CommitStamp,
        durability: CommitDurabilityClass,
    ) -> CommitRuntimeResult<()> {
        if matching_gate.is_none() {
            self.durable_gate
                .record_unresolved(CommitUnresolvedDurable::applied_not_visible(
                    stamp,
                    durability,
                    "visible publication failed after replay apply",
                )?)?;
        } else if let Some(unresolved) = matching_gate {
            let replacement = CommitUnresolvedDurable::applied_not_visible(
                stamp,
                durability,
                "visible publication failed after replay apply",
            )?;
            if unresolved != replacement {
                self.durable_gate.replace_exact(unresolved, replacement)?;
            }
        }
        Ok(())
    }
}

impl CommitReplayRequest {
    pub(crate) const fn new(record: WalRecord, durability: CommitDurabilityClass) -> Self {
        Self { record, durability }
    }

    pub(crate) const fn durability(&self) -> CommitDurabilityClass {
        self.durability
    }

    pub(crate) fn rows(&self) -> &[StorageRow] {
        self.record.commit_payload().rows()
    }

    pub(crate) fn branch_id(&self) -> strata_core::BranchId {
        self.record.branch_id()
    }

    pub(crate) fn commit_version(&self) -> strata_core::CommitVersion {
        self.record.commit_version()
    }

    pub(crate) fn commit_timestamp(&self) -> strata_core::Timestamp {
        self.record.commit_timestamp()
    }

    fn stamp(&self) -> CommitRuntimeResult<CommitStamp> {
        Ok(CommitStamp::new(
            self.branch_id(),
            self.commit_version(),
            self.commit_timestamp(),
        )?
        // #3112 S2b: carry the record's durable wall-clock instant onto the
        // replayed stamp. `CommitStamp::new` defaults it to unknown, so without
        // this a reopen would apply every row correctly while silently
        // downgrading each recovered commit's instant to "unknown".
        .with_committed_at(self.record.committed_at()))
    }

    fn validate(&self) -> CommitRuntimeResult<()> {
        if !matches!(
            self.durability,
            CommitDurabilityClass::Standard | CommitDurabilityClass::Always
        ) {
            return Err(CommitRuntimeError::DurabilityUnavailable {
                reason: "replay requires a durable WAL record",
            });
        }
        self.stamp()?;
        validate_replay_rows(self.rows(), self.branch_id())?;
        validate_replay_timeline_rows(self.rows(), self.stamp()?)
    }
}

impl CommitReplayReport {
    pub(crate) const fn action(&self) -> CommitReplayAction {
        self.action
    }

    pub(crate) const fn outcome(&self) -> &CommitOutcome {
        &self.outcome
    }

    pub(crate) const fn rows_checked(&self) -> usize {
        self.rows_checked
    }

    pub(crate) const fn rows_applied(&self) -> usize {
        self.rows_applied
    }

    pub(crate) const fn gate_cleared(&self) -> bool {
        self.gate_cleared
    }
}

fn validate_replay_rows(
    rows: &[StorageRow],
    branch_id: strata_core::BranchId,
) -> CommitRuntimeResult<()> {
    let mut has_user_mutation = false;
    for row in rows {
        if row.physical_key().branch_id() != branch_id {
            return Err(CommitRuntimeError::BranchMismatch {
                expected: branch_id,
                actual: row.physical_key().branch_id(),
            });
        }
        let storage_space_id = row.physical_key().storage_space_id();
        if storage_space_id == StorageSpaceId::COMMIT_TIMELINE {
            continue;
        }
        has_user_mutation = true;
        if storage_space_id.is_storage_owned() {
            return Err(CommitRuntimeError::StorageOwnedMutationSpace {
                space_id: storage_space_id,
            });
        }
    }
    if !has_user_mutation {
        return Err(CommitRuntimeError::InvalidCommitState {
            reason: "replay payload is missing user mutation rows",
        });
    }
    validate_no_duplicate_internal_rows(rows)
}

fn same_internal_row(left: &StorageRow, right: &StorageRow) -> bool {
    left.physical_key() == right.physical_key() && left.commit_version() == right.commit_version()
}

fn validate_no_duplicate_internal_rows(rows: &[StorageRow]) -> CommitRuntimeResult<()> {
    for (index, left) in rows.iter().enumerate() {
        if rows
            .iter()
            .skip(index + 1)
            .any(|right| same_internal_row(left, right))
        {
            return Err(CommitRuntimeError::InvalidCommitState {
                reason: "replay payload contains duplicate internal rows",
            });
        }
    }
    Ok(())
}

fn validate_replay_timeline_rows(
    rows: &[StorageRow],
    stamp: CommitStamp,
) -> CommitRuntimeResult<()> {
    let expected = CommitTimelineEntry::from_stamp(stamp)?;
    let mut has_timestamp_to_version = false;
    let mut has_version_to_timestamp = false;

    for row in rows
        .iter()
        .filter(|row| row.physical_key().storage_space_id() == StorageSpaceId::COMMIT_TIMELINE)
    {
        let fact = CommitTimelineFact::validate(row)?;
        if fact.entry() != expected {
            return Err(CommitRuntimeError::TimelineConflict {
                reason: "replay timeline row does not match WAL commit facts",
            });
        }
        match fact.kind() {
            CommitTimelineRowKind::TimestampToVersion => {
                if has_timestamp_to_version {
                    return Err(CommitRuntimeError::TimelineConflict {
                        reason: "replay contains duplicate timestamp timeline row",
                    });
                }
                has_timestamp_to_version = true;
            }
            CommitTimelineRowKind::VersionToTimestamp => {
                if has_version_to_timestamp {
                    return Err(CommitRuntimeError::TimelineConflict {
                        reason: "replay contains duplicate version timeline row",
                    });
                }
                has_version_to_timestamp = true;
            }
        }
    }

    // W3.1c: commits no longer materialize timeline rows, so their absence
    // is the normal case. A LONE row of the pair (only possible in a corrupt
    // pre-elision record — pairs were written atomically) still fails closed.
    if has_timestamp_to_version != has_version_to_timestamp {
        return Err(CommitRuntimeError::InvalidTimelineFact {
            reason: "replay payload has a partial commit timeline row pair",
        });
    }
    Ok(())
}

/// #3797, #3800: a commit some or all of whose rows the branch lacks. The
/// pruner could have dropped them (CMP-002) exactly when the commit is below
/// both retained-history floors — the version floor and the timestamp floor
/// its `CompleteSince` coverage records — and each missing row has a newer
/// version of its key, the survivor pruning always keeps. Then the commit is
/// already applied, and replaying it would bring pruned versions back (R4).
/// A `Partial` commit (some rows installed, so it was flushed) that fails this
/// is damage and stays `Partial`. An `Absent` one stays `Absent` and replays:
/// it may never have been flushed. A commit that meets the rule was flushed:
/// its survivors are in the tables, and flushes seal commits in version order.
/// The rule matches `DropOlderVersions`, the only pruning policy production
/// runs. The survivor probe runs only when the floors hold.
fn settle_pruned_replay(
    state: ReplayDuplicateState,
    commit_version: strata_core::CommitVersion,
    commit_timestamp: strata_core::Timestamp,
    retained_history_floor: Option<strata_core::CommitVersion>,
    retained_timestamp_floor: Option<strata_core::Timestamp>,
    missing_rows_superseded: impl FnOnce() -> CommitRuntimeResult<bool>,
) -> Result<ReplayDuplicateState, CommitRuntimeError> {
    if !matches!(
        state,
        ReplayDuplicateState::Partial | ReplayDuplicateState::Absent
    ) {
        return Ok(state);
    }
    if below_retained_floors(
        commit_version,
        commit_timestamp,
        retained_history_floor,
        retained_timestamp_floor,
    ) && missing_rows_superseded()?
    {
        Ok(ReplayDuplicateState::Exact)
    } else {
        Ok(state)
    }
}

/// #3797, #3800: whether a row or commit at `version` and `timestamp` is below
/// both retained-history floors, the only place the pruner drops rows
/// (`row_is_below_floors`). No floor means nothing was pruned.
pub(crate) fn below_retained_floors(
    version: strata_core::CommitVersion,
    timestamp: strata_core::Timestamp,
    version_floor: Option<strata_core::CommitVersion>,
    timestamp_floor: Option<strata_core::Timestamp>,
) -> bool {
    version_floor.is_some_and(|floor| version < floor)
        && timestamp_floor.is_some_and(|floor| timestamp < floor)
}

/// #3797: whether the pruner could have dropped every row of the commit the
/// branch lacks. `DropOlderVersions` keeps tombstones, and drops a below-floor
/// value only after keeping a newer one below both floors for the same key —
/// its survivor. So a missing tombstone is damage, and a missing value needs a
/// value of its key that is newer, below `version_floor`, and timestamped
/// before `timestamp_floor`. A replayed commit is the branch's own, so any newer
/// row of the key is its own too (inherited rows are no newer than the fork).
fn missing_rows_superseded(
    read_view: &BranchReadView,
    rows: &[StorageRow],
    version_floor: strata_core::CommitVersion,
    timestamp_floor: strata_core::Timestamp,
) -> CommitRuntimeResult<bool> {
    for row in rows {
        if classify_replay_row(read_view, row)?.0 == ReplayDuplicateState::Exact {
            continue;
        }
        if !pruned_row_has_survivor(read_view, row, version_floor, timestamp_floor)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// #3797, #3800: whether the pruner could have dropped `row` from a branch
/// whose state `read_view` shows. `DropOlderVersions` keeps tombstones, and
/// drops a below-floor value only after keeping a newer value of its key
/// below both floors — its survivor: newer than `row`, below `version_floor`,
/// timestamped before `timestamp_floor`. The caller has checked `row` itself
/// is below both floors.
pub(crate) fn pruned_row_has_survivor(
    read_view: &BranchReadView,
    row: &StorageRow,
    version_floor: strata_core::CommitVersion,
    timestamp_floor: strata_core::Timestamp,
) -> Result<bool, CommitRuntimeError> {
    if row.is_tombstone() {
        return Ok(false);
    }
    let below_floor_values = read_view
        .history(
            row.physical_key(),
            BranchHistoryOptions::all()
                .before_version(version_floor)
                .include_tombstones(false),
        )
        .map_err(|source| {
            CommitRuntimeError::lower_layer_with(
                CommitLowerLayer::BranchRuntime,
                "branch read view failed during the pruned-row survivor probe",
                source,
            )
        })?;
    Ok(below_floor_values
        .iter()
        .take_while(|value| value.row().commit_version() > row.commit_version())
        .any(|value| value.row().commit_timestamp() < timestamp_floor))
}

fn classify_replay_rows(
    read_view: &BranchReadView,
    rows: &[StorageRow],
) -> CommitRuntimeResult<ReplayDuplicateState> {
    let mut exact = 0usize;
    let mut absent = 0usize;
    let mut rows_classified = 0usize;
    let mut history_calls = 0usize;
    let mut source_probes = 0usize;
    for row in rows {
        rows_classified = rows_classified.saturating_add(1);
        history_calls = history_calls.saturating_add(1);
        let row_state = match classify_replay_row(read_view, row) {
            Ok((state, row_source_probes)) => {
                source_probes = source_probes.saturating_add(row_source_probes);
                state
            }
            Err(error) => {
                perf_trace::record_commit_replay_classification(
                    rows_classified,
                    history_calls,
                    source_probes,
                );
                return Err(error);
            }
        };
        match row_state {
            ReplayDuplicateState::Exact => exact += 1,
            ReplayDuplicateState::Absent => absent += 1,
            ReplayDuplicateState::Mismatch => {
                perf_trace::record_commit_replay_classification(
                    rows_classified,
                    history_calls,
                    source_probes,
                );
                return Ok(ReplayDuplicateState::Mismatch);
            }
            ReplayDuplicateState::Partial => unreachable!("single row cannot be partial"),
        }
    }
    perf_trace::record_commit_replay_classification(rows_classified, history_calls, source_probes);
    match (exact, absent) {
        (0, _) => Ok(ReplayDuplicateState::Absent),
        (_, 0) => Ok(ReplayDuplicateState::Exact),
        _ => Ok(ReplayDuplicateState::Partial),
    }
}

fn classify_replay_row(
    read_view: &BranchReadView,
    row: &StorageRow,
) -> CommitRuntimeResult<(ReplayDuplicateState, usize)> {
    // Bounded idempotence probe (replay-probe slice): an exact
    // (physical key, commit version) lookup over the branch's OWN sources
    // with a first-equal early exit, replacing the full history walk that
    // made replay O(rows × sources × key versions). Inherited layers are
    // excluded by the probe itself — replay reconciles only this branch's
    // own WAL appends, and the walk it replaces filtered them out too.
    let (matched, source_probes) = read_view.classify_own_internal_row(row).map_err(|source| {
        CommitRuntimeError::lower_layer_with(
            CommitLowerLayer::BranchRuntime,
            "branch read view failed during replay duplicate classification",
            source,
        )
    })?;
    let state = match matched {
        BranchOwnRowMatch::Equal => ReplayDuplicateState::Exact,
        BranchOwnRowMatch::SameVersionDiffers => ReplayDuplicateState::Mismatch,
        BranchOwnRowMatch::Absent => ReplayDuplicateState::Absent,
    };
    Ok((state, source_probes))
}

fn replay_mutation_counts(rows: &[StorageRow]) -> CommitRuntimeResult<CommitMutationCounts> {
    let mut puts = 0usize;
    let mut deletes = 0usize;
    let mut timeline_rows = 0usize;
    for row in rows {
        if row.physical_key().storage_space_id() == StorageSpaceId::COMMIT_TIMELINE {
            timeline_rows =
                timeline_rows
                    .checked_add(1)
                    .ok_or(CommitRuntimeError::InvalidCommitState {
                        reason: "timeline row count overflow",
                    })?;
        } else if row.is_tombstone() {
            deletes = deletes
                .checked_add(1)
                .ok_or(CommitRuntimeError::InvalidCommitState {
                    reason: "delete count overflow",
                })?;
        } else {
            puts = puts
                .checked_add(1)
                .ok_or(CommitRuntimeError::InvalidCommitState {
                    reason: "put count overflow",
                })?;
        }
    }
    Ok(CommitMutationCounts::from_replayed_rows(
        puts,
        deletes,
        timeline_rows,
    ))
}

fn replay_visibility_facts(stamp: CommitStamp) -> CommitRuntimeResult<CommitVisibilityFacts> {
    CommitVisibilityFacts::new(
        Some(stamp.commit_version()),
        Some(stamp.commit_version()),
        Some(stamp.commit_version()),
        Some(stamp.commit_version()),
        Some(stamp.commit_version()),
    )
}

#[cfg(test)]
mod tests {
    use super::ReplayDuplicateState::{Absent, Exact, Mismatch, Partial};
    use super::{below_retained_floors, settle_pruned_replay};
    use strata_core::{CommitVersion, Timestamp};

    /// #3797, #3800: a partial or absent commit below both floors whose
    /// missing rows all have a survivor settles as already applied; every
    /// other case keeps its classification, and the survivor probe runs only
    /// when the floors hold.
    #[test]
    fn settle_pruned_replay_truth_table() {
        let v = CommitVersion::new;
        let t = Timestamp::from_micros;
        let since = |micros| Some(t(micros));
        let settle = |state, version, micros, floor, timestamp_floor, superseded: bool| {
            settle_pruned_replay(state, v(version), t(micros), floor, timestamp_floor, || {
                Ok(superseded)
            })
            .expect("settle")
        };
        for state in [Partial, Absent] {
            assert_eq!(settle(state, 4, 40, Some(v(5)), since(50), true), Exact);
            assert_eq!(
                settle(state, 4, 40, Some(v(5)), since(50), false),
                state,
                "a missing row with no survivor"
            );
            assert_eq!(
                settle(state, 5, 40, Some(v(5)), since(50), true),
                state,
                "at the version floor"
            );
            assert_eq!(
                settle(state, 4, 50, Some(v(5)), since(50), true),
                state,
                "at the timestamp floor"
            );
            assert_eq!(
                settle(state, 4, 40, None, since(50), true),
                state,
                "no floor"
            );
            assert_eq!(
                settle(state, 4, 40, Some(v(5)), None, true),
                state,
                "no timestamp floor"
            );
        }
        for state in [Exact, Mismatch] {
            assert_eq!(settle(state, 4, 40, Some(v(5)), since(50), true), state);
        }
        assert!(
            settle_pruned_replay(Partial, v(4), t(40), Some(v(5)), since(50), || {
                Err(crate::commit::CommitRuntimeError::InvalidCommitState {
                    reason: "probe failed",
                })
            })
            .is_err(),
            "a failed probe fails the replay"
        );
        let probed = std::cell::Cell::new(false);
        let unprobed = settle_pruned_replay(Absent, v(5), t(40), Some(v(5)), since(50), || {
            probed.set(true);
            Ok(true)
        });
        assert_eq!(unprobed.expect("settle"), Absent);
        assert!(!probed.get(), "the probe waits for the floors");
    }

    /// #3800: below both floors, strictly; a missing floor proves nothing.
    #[test]
    fn below_retained_floors_truth_table() {
        let v = CommitVersion::new;
        let t = Timestamp::from_micros;
        assert!(below_retained_floors(v(4), t(40), Some(v(5)), Some(t(50))));
        assert!(!below_retained_floors(v(5), t(40), Some(v(5)), Some(t(50))));
        assert!(!below_retained_floors(v(4), t(50), Some(v(5)), Some(t(50))));
        assert!(!below_retained_floors(v(4), t(40), None, Some(t(50))));
        assert!(!below_retained_floors(v(4), t(40), Some(v(5)), None));
    }
}
