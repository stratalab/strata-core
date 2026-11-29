//! Recovery-contract probes for the whole-DB simulation.
//!
//! The classic oracles check that a branch's latest state is a prefix of its
//! acknowledged history and that `AtVersion` reads on the branch's own commit
//! versions answer correctly, tolerating every `RetainedHistoryUnavailable`.
//! These probes hold recovery to the rest of the read contract, every step and
//! after every reopen:
//!
//! - **Timestamp reads** (`AtTimestamp`) at a commit's exact timestamp, just
//!   after it, before the branch's first commit and after its latest. An
//!   in-window timestamp must answer with the state at the at-or-before commit
//!   (temporal contract, decision 6); a timestamp outside the window must
//!   refuse with its own label, and after-latest never clamps.
//! - **Exact versions**: a version the branch never committed at must refuse
//!   (decision 7), and one it did commit at, at or above the retained-history
//!   floor, must answer.
//! - **History reads**: every row a key's history returns is a modeled change
//!   with its value and commit timestamp; every modeled change at or above the
//!   floor is present; versions run newest first.
//! - **The retained-history floor** never moves down while a branch lives,
//!   except across a lossy crash.
//! - **Recovery health** after a zero-loss reopen is healthy.
//!
//! A mismatch is recorded as a [`SimFinding`] and the trajectory continues
//! (every probe is a read, so the model stays in step), letting one run
//! surface several distinct defects. A finding's signature names the probe,
//! the outcome, the branch's origin, and the refusal's code and reason, so a
//! sweep groups them by defect.
//!
//! The probes draw from their own rng stream, so turning them on never
//! changes the action stream a seed replays. Their reads are not passive,
//! though: like any read, one can seed a branch's retained-timeline index.
//! So a probe profile's trajectory is not the classic one plus observation,
//! and a seed's findings reproduce under its own profile only.

use strata_core::{BranchId, CommitVersion, Timestamp};

use super::{branch_label, WholeDbSim};
use crate::api::{
    CommitTimelineEdge, DiagnosticsRequest, DiagnosticsScope, HistoryReadRequest,
    PrefixScanReadRequest, ReadBound, RecoveryHealthSummary, StorageApiError, StorageRuntime,
};
use crate::testkit::recovery_oracle::model::ModelTimestampResolution;
use crate::testkit::recovery_oracle::verify::RecoveredState;
use crate::testkit::recovery_oracle::workload::{
    oracle_key, oracle_prefix_key, oracle_space, KEY_SPACE,
};
use crate::testkit::TestkitError;

/// One recovery-contract mismatch a probe observed.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SimFinding {
    pub(crate) step: usize,
    pub(crate) signature: String,
    pub(crate) detail: String,
}

/// A refusal's stable identity: its code, plus the timeline edge and reason
/// for the history refusals.
fn refusal_signature(error: &StorageApiError) -> String {
    match error {
        StorageApiError::RetainedHistoryUnavailable { reason, .. }
        | StorageApiError::TimestampHistoryUnavailable { reason, .. } => {
            format!("{}({reason})", error.code())
        }
        StorageApiError::OutsideCommitTimeline { edge, reason, .. } => {
            format!("{}[{edge:?}]({reason})", error.code())
        }
        other => other.code().to_owned(),
    }
}

/// Whether `error` is one of the history refusals a read outside retained
/// history may raise.
const fn is_history_refusal(error: &StorageApiError) -> bool {
    matches!(
        error,
        StorageApiError::RetainedHistoryUnavailable { .. }
            | StorageApiError::TimestampHistoryUnavailable { .. }
            | StorageApiError::OutsideCommitTimeline { .. }
    )
}

fn observed_state(rows: &[crate::api::StorageReadRow]) -> RecoveredState {
    let mut observed = RecoveredState::new();
    for row in rows {
        if row.is_tombstone() {
            continue;
        }
        if let Some(value) = row.value() {
            observed.insert(
                (row.storage_space().clone(), row.key().clone()),
                (value.clone(), row.commit_version()),
            );
        }
    }
    observed
}

/// A compact account of how an observed state differs from the expected one,
/// for a wrong-answer finding: per key, the observed and expected commit
/// versions (`-` for absent), at most four keys.
fn state_diff(observed: &RecoveredState, expected: &RecoveredState) -> String {
    let version = |state: &RecoveredState, key| {
        state.get(key).map_or_else(
            || "-".to_owned(),
            |(_, v): &(_, CommitVersion)| format!("v{}", v.as_u64()),
        )
    };
    let keys: std::collections::BTreeSet<_> = observed.keys().chain(expected.keys()).collect();
    let differing: Vec<String> = keys
        .into_iter()
        .filter(|key| observed.get(*key) != expected.get(*key))
        .take(4)
        .map(|key| format!("{}≠{}", version(observed, key), version(expected, key)))
        .collect();
    format!(
        "observed {} rows, expected {}; observed≠expected: {}",
        observed.len(),
        expected.len(),
        differing.join(" ")
    )
}

impl WholeDbSim {
    fn pick_index(&mut self, len: usize) -> usize {
        usize::try_from(self.probe_rng.next_u64() % len as u64).expect("bounded")
    }

    fn finding(&mut self, step: usize, signature: String, detail: String) {
        let signature = if self.timestamps_regressed {
            format!("{signature} ~after-timestamp-regression")
        } else {
            signature
        };
        self.facts.findings.push(SimFinding {
            step,
            signature,
            detail,
        });
    }

    /// The branch's origin, for a finding's signature: how it was born and
    /// whether a reopen has happened since.
    pub(super) fn branch_kind(&self, branch: BranchId) -> String {
        self.book(branch).map_or_else(
            || "unknown".to_owned(),
            |book| {
                if book.born_epoch < self.epoch {
                    format!("{}+reopened", book.origin.label())
                } else {
                    book.origin.label().to_owned()
                }
            },
        )
    }

    fn floor_of(
        &self,
        runtime: &StorageRuntime<'_>,
        branch: BranchId,
        step: usize,
    ) -> Result<Option<CommitVersion>, TestkitError> {
        runtime
            .retained_history_floor_for_test(branch)
            .map_err(|err| self.error(step, format!("floor query: {err:?}")))
    }

    /// One step's probes on a probe-seeded live branch.
    pub(super) fn recovery_probes(
        &mut self,
        runtime: &StorageRuntime<'_>,
        step: usize,
    ) -> Result<(), TestkitError> {
        let live = self.live_branches();
        let branch = live[self.pick_index(live.len())];
        self.check_floor(runtime, branch, step, true)?;
        if !self.book(branch).is_some_and(|book| book.model_exact) {
            // A lossy crash left the model unsure which no-op commits
            // survived; a probe could only guess.
            self.facts.probes_skipped_inexact += 1;
            return Ok(());
        }
        self.timestamp_probe(runtime, branch, step)?;
        self.version_probe(runtime, branch, step)?;
        self.history_probe(runtime, branch, step)
    }

    /// The floor never moves down while a branch lives. `enforce` is false
    /// across a lossy crash, which may legally lose the pruning that raised
    /// it together with the pruned tables.
    pub(super) fn check_floor(
        &mut self,
        runtime: &StorageRuntime<'_>,
        branch: BranchId,
        step: usize,
        enforce: bool,
    ) -> Result<(), TestkitError> {
        let floor = self.floor_of(runtime, branch, step)?;
        let kind = self.branch_kind(branch);
        let Some(book) = self.book_mut(branch) else {
            return Ok(());
        };
        let previous = book.max_floor;
        book.max_floor = if enforce { previous.max(floor) } else { floor };
        if let Some(previous) = previous {
            if enforce && floor.is_none_or(|now| now < previous) {
                self.finding(
                    step,
                    format!("floor.moved_down[{kind}]"),
                    format!(
                        "{}: floor was v{}, now {floor:?}",
                        branch_label(branch),
                        previous.as_u64()
                    ),
                );
            }
        }
        if let Some(floor) = floor {
            self.facts.max_floor_seen = self.facts.max_floor_seen.max(floor.as_u64());
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "four request modes against four model resolutions, each with its own finding"
    )]
    fn timestamp_probe(
        &mut self,
        runtime: &StorageRuntime<'_>,
        branch: BranchId,
        step: usize,
    ) -> Result<(), TestkitError> {
        let timeline = self.model.timeline(branch);
        let mode = self.probe_rng.gen_u8_below(4);
        let requested = if timeline.is_empty() {
            Timestamp::from_micros(1)
        } else {
            let entry = timeline[self.pick_index(timeline.len())];
            let first = timeline[0].1;
            let latest = timeline[timeline.len() - 1].1;
            match mode {
                0 => entry.1,
                1 => Timestamp::from_micros(entry.1.as_micros() + 1),
                2 => Timestamp::from_micros(first.as_micros().saturating_sub(1)),
                _ => Timestamp::from_micros(latest.as_micros() + 1),
            }
        };
        let expected = self.model.resolve_timestamp(branch, requested);
        let floor = self.floor_of(runtime, branch, step)?;
        let observed = runtime.scan_prefix(&PrefixScanReadRequest::new(
            branch,
            oracle_space(),
            oracle_prefix_key(),
            ReadBound::AtTimestamp(requested),
            None,
        ));
        let kind = self.branch_kind(branch);
        let at = format!(
            "{} at t{} (expected {expected:?}, floor {floor:?})",
            branch_label(branch),
            requested.as_micros()
        );
        match (expected, observed) {
            (ModelTimestampResolution::Matched(version), Ok(_))
                if floor.is_some_and(|floor| version < floor) =>
            {
                // MVCC-009: a read that resolves below the published floor
                // refuses, even when the surviving rows would happen to match.
                self.finding(step, format!("timestamp.answered_below_floor[{kind}]"), at);
            }
            (ModelTimestampResolution::Matched(version), Ok(outcome)) => {
                let observed = observed_state(outcome.rows());
                let expected = self.model.live_state_at(branch, version);
                if observed == expected {
                    self.facts.timestamp_probes_ok += 1;
                } else {
                    let at = format!("{at}: {}", state_diff(&observed, &expected));
                    self.finding(step, format!("timestamp.wrong_answer[{kind}]"), at);
                }
            }
            (ModelTimestampResolution::Matched(version), Err(error)) => {
                if floor.is_some_and(|floor| version < floor) && is_history_refusal(&error) {
                    self.facts.probes_refused_below_floor += 1;
                } else {
                    self.finding(
                        step,
                        format!(
                            "timestamp.refused_answerable[{kind}]:{}",
                            refusal_signature(&error)
                        ),
                        at,
                    );
                }
            }
            (ModelTimestampResolution::AfterLatest, Err(error)) => {
                if matches!(
                    error,
                    StorageApiError::OutsideCommitTimeline {
                        edge: CommitTimelineEdge::AfterLatestCommit,
                        ..
                    }
                ) {
                    self.facts.timestamp_probes_ok += 1;
                } else {
                    self.finding(
                        step,
                        format!(
                            "timestamp.after_latest_label[{kind}]:{}",
                            refusal_signature(&error)
                        ),
                        at,
                    );
                }
            }
            (
                ModelTimestampResolution::BeforeFirst | ModelTimestampResolution::Empty,
                Err(error),
            ) => {
                if is_history_refusal(&error)
                    && !matches!(
                        error,
                        StorageApiError::OutsideCommitTimeline {
                            edge: CommitTimelineEdge::AfterLatestCommit,
                            ..
                        }
                    )
                {
                    self.facts.timestamp_probes_ok += 1;
                } else {
                    self.finding(
                        step,
                        format!(
                            "timestamp.{}_label[{kind}]:{}",
                            if expected == ModelTimestampResolution::Empty {
                                "empty"
                            } else {
                                "before_first"
                            },
                            refusal_signature(&error)
                        ),
                        at,
                    );
                }
            }
            (unanswerable, Ok(outcome)) => {
                let label = match unanswerable {
                    ModelTimestampResolution::Empty => "empty",
                    ModelTimestampResolution::BeforeFirst => "before_first",
                    _ => "after_latest",
                };
                self.finding(
                    step,
                    format!("timestamp.answered_{label}[{kind}]"),
                    format!("{at}: answered {} rows", outcome.rows().len()),
                );
            }
        }
        Ok(())
    }

    /// An exact version the branch committed at must answer (at or above the
    /// floor); one it never committed at must refuse.
    fn version_probe(
        &mut self,
        runtime: &StorageRuntime<'_>,
        branch: BranchId,
        step: usize,
    ) -> Result<(), TestkitError> {
        let timeline = self.model.timeline(branch);
        if timeline.is_empty() {
            return Ok(());
        }
        let floor = self.floor_of(runtime, branch, step)?;
        let kind = self.branch_kind(branch);
        let (on, _) = timeline[self.pick_index(timeline.len())];
        let observed = runtime.scan_prefix(&PrefixScanReadRequest::new(
            branch,
            oracle_space(),
            oracle_prefix_key(),
            ReadBound::AtVersion(on),
            None,
        ));
        let at = format!(
            "{} at v{} (floor {floor:?})",
            branch_label(branch),
            on.as_u64()
        );
        if floor.is_some_and(|floor| on < floor) {
            // MVCC-009: a version below the published floor must refuse.
            match observed {
                Err(error) if is_history_refusal(&error) => {
                    self.facts.probes_refused_below_floor += 1;
                }
                Err(error) => self.finding(
                    step,
                    format!(
                        "version.below_floor_label[{kind}]:{}",
                        refusal_signature(&error)
                    ),
                    at,
                ),
                Ok(_) => self.finding(step, format!("version.answered_below_floor[{kind}]"), at),
            }
        } else {
            match observed {
                Ok(outcome) => {
                    let observed = observed_state(outcome.rows());
                    let expected = self.model.live_state_at(branch, on);
                    if observed == expected {
                        self.facts.version_probes_ok += 1;
                    } else {
                        let at = format!("{at}: {}", state_diff(&observed, &expected));
                        self.finding(step, format!("version.wrong_answer[{kind}]"), at);
                    }
                }
                Err(error) => self.finding(
                    step,
                    format!(
                        "version.refused_answerable[{kind}]:{}",
                        refusal_signature(&error)
                    ),
                    at,
                ),
            }
        }
        // A version inside the branch's window it never committed at.
        let gaps: Vec<CommitVersion> = timeline
            .windows(2)
            .filter(|pair| pair[1].0.as_u64() > pair[0].0.as_u64() + 1)
            .map(|pair| CommitVersion::new(pair[0].0.as_u64() + 1))
            .collect();
        if gaps.is_empty() {
            return Ok(());
        }
        let off = gaps[self.pick_index(gaps.len())];
        let observed = runtime.scan_prefix(&PrefixScanReadRequest::new(
            branch,
            oracle_space(),
            oracle_prefix_key(),
            ReadBound::AtVersion(off),
            None,
        ));
        match observed {
            Ok(outcome) => self.finding(
                step,
                format!("version.answered_off_timeline[{kind}]"),
                format!(
                    "{} at v{}: answered {} rows",
                    branch_label(branch),
                    off.as_u64(),
                    outcome.rows().len()
                ),
            ),
            Err(error) if is_history_refusal(&error) => self.facts.version_probes_ok += 1,
            Err(error) => self.finding(
                step,
                format!(
                    "version.off_timeline_label[{kind}]:{}",
                    refusal_signature(&error)
                ),
                format!("{} at v{}", branch_label(branch), off.as_u64()),
            ),
        }
        Ok(())
    }

    fn history_probe(
        &mut self,
        runtime: &StorageRuntime<'_>,
        branch: BranchId,
        step: usize,
    ) -> Result<(), TestkitError> {
        let key = oracle_key(self.probe_rng.gen_u8_below(KEY_SPACE));
        let space = oracle_space();
        let expected = self.model.key_history(branch, &space, &key);
        let floor = self.floor_of(runtime, branch, step)?;
        let kind = self.branch_kind(branch);
        let at = format!(
            "{} key {:?} (floor {floor:?})",
            branch_label(branch),
            key.as_bytes()
        );
        let outcome = match runtime.read_history(&HistoryReadRequest::new(
            branch,
            space.clone(),
            key.clone(),
        )) {
            Ok(outcome) => outcome,
            Err(error) => {
                self.finding(
                    step,
                    format!("history.refused[{kind}]:{}", refusal_signature(&error)),
                    at,
                );
                return Ok(());
            }
        };
        let rows = outcome.rows();
        let mut clean = true;
        if rows
            .windows(2)
            .any(|pair| pair[0].commit_version() <= pair[1].commit_version())
        {
            self.finding(step, format!("history.order[{kind}]"), at.clone());
            clean = false;
        }
        for row in rows {
            let version = row.commit_version();
            match expected.iter().find(|(v, _)| *v == version) {
                None => {
                    self.finding(
                        step,
                        format!("history.phantom[{kind}]"),
                        format!("{at}: v{}", version.as_u64()),
                    );
                    clean = false;
                }
                Some((_, value)) => {
                    let matches = match value {
                        None => row.is_tombstone(),
                        Some(value) => !row.is_tombstone() && row.value() == Some(value),
                    };
                    if !matches {
                        self.finding(
                            step,
                            format!("history.wrong_value[{kind}]"),
                            format!("{at}: v{}", version.as_u64()),
                        );
                        clean = false;
                    }
                    if self.model.timestamp_at(branch, version) != Some(row.commit_timestamp()) {
                        self.finding(
                            step,
                            format!("history.wrong_timestamp[{kind}]"),
                            format!(
                                "{at}: v{} at t{}, modeled {:?}",
                                version.as_u64(),
                                row.commit_timestamp().as_micros(),
                                self.model.timestamp_at(branch, version)
                            ),
                        );
                        clean = false;
                    }
                }
            }
        }
        for (version, _) in &expected {
            if floor.is_none_or(|floor| *version >= floor)
                && !rows.iter().any(|row| row.commit_version() == *version)
            {
                self.finding(
                    step,
                    format!("history.missing[{kind}]"),
                    format!("{at}: v{}", version.as_u64()),
                );
                clean = false;
            }
        }
        if clean {
            self.facts.history_probes_ok += 1;
        }
        Ok(())
    }

    /// After a zero-loss reopen recovery is healthy; a fault is a finding.
    pub(super) fn check_reopen_health(
        &mut self,
        runtime: &StorageRuntime<'_>,
        step: usize,
    ) -> Result<(), TestkitError> {
        let outcome = runtime
            .diagnostics(DiagnosticsRequest::new(DiagnosticsScope::Global))
            .map_err(|err| self.error(step, format!("reopen health: {err:?}")))?;
        let recovery = outcome.recovery();
        if recovery.health() != Some(RecoveryHealthSummary::Healthy) {
            // The signature carries the health and each fault's kind and
            // branch; the reasons are prose, so they go to the detail.
            let health = recovery
                .health()
                .map_or_else(|| "Unknown".to_owned(), |health| format!("{health:?}"));
            let mut kinds = Vec::new();
            let mut reasons = Vec::new();
            for fault in recovery.faults() {
                // A fault without an affected branch names none.
                let at = fault
                    .affected_branch()
                    .map(|branch| format!("@{}", self.branch_kind(branch)))
                    .unwrap_or_default();
                kinds.push(format!("{:?}{at}", fault.kind()));
                reasons.push(fault.reason().to_owned());
            }
            self.finding(
                step,
                format!("health.{health}:{}", kinds.join("+")),
                reasons.join("; "),
            );
        }
        Ok(())
    }
}
