//! Checkpoint, flush-watermark, and WAL-retention orchestration.

use super::{
    require_generated_artifact_budget, telemetry_health_debt, LifecycleDurableLocalServices,
    LifecycleError, LifecycleLowerLayer, LifecycleResult, LifecycleStats, MaintenanceOutcome,
    MaintenanceOutcomeStatus, MaintenanceTask, MaintenanceTaskKind, MaintenanceTaskScope,
    RecoveryDegradationClass, RecoveryHealth, StorageBudgetLedger, WalTruncationFollowUp,
};
use crate::branch::read::{for_each_reader_row, BranchInheritedLayer, BranchOwnedTable};
use crate::branch::state::BranchLocalState;
use crate::commit::CommitBranchGuardSet;
use crate::format::{
    SnapshotSection, TableManifest, TableManifestInheritedLayer, TableManifestLevel,
    TableManifestTableRef,
};
use crate::layout::ObjectLayout;
use crate::lifecycle::recovery::encode_checkpoint_row_section;
use crate::lifecycle::retained_history_extension::RetainedHistoryFacts;
use crate::lifecycle::wal_retention_watermark;
use crate::object::ObjectName;
use crate::observability::perf_trace;
use crate::service::{
    CheckpointRequest, CheckpointServiceError, CheckpointSnapshot, CheckpointWrite,
    DatabaseManifestService, ManifestServiceError, WalDeleteReport, WalRetentionProof,
    WalSegmentDeleteFailure, WalSegmentDeleteOutcome, WalService, WalServiceError,
    WalSidecarDeleteOutcome,
};
use strata_core::{BranchId, CommitVersion, Timestamp};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleCheckpointRequest {
    branch_id: BranchId,
    snapshot_id: u64,
    created_at: Timestamp,
    extra_sections: Vec<SnapshotSection>,
    persist_flush_watermark_after_checkpoint: bool,
    truncate_wal_after_checkpoint: bool,
    retention_critical: bool,
    /// The delta payload the checkpoint may publish in one snapshot; a larger
    /// delta defers with [`LifecycleCheckpointStatus::DeferredDeltaExceedsCap`]
    /// so the runtime flushes first. Production requests carry the format cap
    /// (`MAX_MATERIALIZED_SNAPSHOT_PAYLOAD_BYTES`); tests lower it.
    delta_cap_bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleCheckpointOutcome {
    status: LifecycleCheckpointStatus,
    branch_id: BranchId,
    checkpoint_watermark: Option<CommitVersion>,
    snapshot_id: Option<u64>,
    row_count: u64,
    section_count: usize,
    snapshot_object: Option<ObjectName>,
    active_wal_segment: Option<u64>,
    flush_watermark: Option<LifecycleFlushWatermarkOutcome>,
    wal_truncation: Option<LifecycleWalTruncationOutcome>,
    recovery_health: Option<super::RecoveryHealth>,
    failure: Option<LifecycleError>,
    /// The delta payload measured against the cap when the checkpoint
    /// deferred for exceeding it.
    delta_payload_bytes: Option<u64>,
}

/// Whether a checkpoint's delta fits the snapshot payload cap.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DeltaCapDecision {
    /// The delta fits: publish it.
    Fits,
    /// The delta would exceed the cap: flush the branches' memtables first so
    /// the retry publishes a bounded tail instead of failing on the format
    /// limit and freezing the snapshot watermark.
    MustFlushFirst,
}

/// The delta-cap decision for a checkpoint whose sections total
/// `total_payload_bytes`. The format rejects a container whose payload
/// exceeds its ceiling, so exactly the cap still fits.
pub(crate) const fn checkpoint_delta_cap_decision(
    total_payload_bytes: usize,
    cap_bytes: usize,
) -> DeltaCapDecision {
    if total_payload_bytes > cap_bytes {
        DeltaCapDecision::MustFlushFirst
    } else {
        DeltaCapDecision::Fits
    }
}

/// Whether a checkpoint deferred for exceeding the delta cap should chain a
/// flush and a retried checkpoint: once per visible version, so a delta that
/// no flush can shrink (the cap below one row) never spins the queue.
pub(crate) fn should_retry_checkpoint_after_delta_cap(
    last_retry_visible: Option<CommitVersion>,
    visible_version: CommitVersion,
) -> bool {
    last_retry_visible != Some(visible_version)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub(crate) enum LifecycleCheckpointStatus {
    Completed,
    DeferredNoVisibleRows,
    /// Deferred because a branch still carries unmaterialized COW inherited layers — the
    /// fresh-fork window before materialization or a first flush. `checkpoint_rows` cannot
    /// serialize such a branch, and the state is structural, not a task failure: the fork
    /// either materializes (gaining owned tables) or stays COW, and until it does a checkpoint
    /// cannot proceed (#2798).
    DeferredUnmaterializedInheritedLayers,
    /// Deferred because the delta (active + frozen rows of every branch, plus
    /// the retained-timeline section) would exceed the snapshot payload cap.
    /// Publishing would fail on the format limit and freeze the snapshot
    /// watermark; instead the runtime flushes first and retries with a
    /// bounded tail (space-reclamation contract §3.3).
    DeferredDeltaExceedsCap,
    SnapshotPublishedManifestNotUpdated,
    SnapshotVisibilityUncertain,
    FlushWatermarkFailed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[allow(
    dead_code,
    reason = "flush-watermark proof vocabulary is exercised by dedicated maintenance tests"
)]
pub(crate) enum LifecycleFlushWatermarkProof {
    CheckpointCovered {
        snapshot_watermark: CommitVersion,
    },
    TableManifestCovered(LifecycleTableManifestFlushCoverageProof),
    Combined {
        checkpoint: CommitVersion,
        table_manifest: LifecycleTableManifestFlushCoverageProof,
    },
    AlreadyPersisted,
    // Always rejected by `persist_flush_watermark`. Carried in the enum so the
    // sensitivity probe can mutate the rejection arm and break the
    // `flush_watermark_proofs_are_conservative_and_monotonic` test if anyone
    // accidentally accepts table-object publication as a recovery proof.
    TableObjectsOnly {
        flushed_through: CommitVersion,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleTableManifestFlushCoverageProof {
    candidate: CommitVersion,
    manifest_epoch: u64,
    recovery_health_epoch: u64,
    branch_coverages: Vec<LifecycleTableManifestBranchCoverage>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleTableManifestBranchCoverage {
    branch_id: BranchId,
    covered_min: CommitVersion,
    covered_max: CommitVersion,
    covered_versions: Vec<CommitVersion>,
    // #3829: the floor below which a version needs no row in
    // `covered_versions` (`publish_proof_retained_floor`).
    retained_history_floor: Option<CommitVersion>,
    manifest_sequence: u64,
    manifest_object: ObjectName,
    table_count: usize,
    row_families: LifecycleTableManifestCoverageFamilies,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleTableManifestCoverageFamilies {
    bits: u8,
}

const COVERAGE_USER_ROWS: u8 = 0b0000_0001;
const COVERAGE_TOMBSTONES: u8 = 0b0000_0010;
const COVERAGE_TIMELINE_ROWS: u8 = 0b0000_0100;
const COVERAGE_INHERITED_LAYERS: u8 = 0b0000_1000;
const COVERAGE_MATERIALIZED_REPLACEMENTS: u8 = 0b0001_0000;
const COVERAGE_COMPLETE: u8 = COVERAGE_USER_ROWS
    | COVERAGE_TOMBSTONES
    | COVERAGE_TIMELINE_ROWS
    | COVERAGE_INHERITED_LAYERS
    | COVERAGE_MATERIALIZED_REPLACEMENTS;
type TableManifestFlushContext<'a> = (u64, u64, &'a [(BranchId, u64)]);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleFlushWatermarkOutcome {
    candidate: CommitVersion,
    persisted: Option<CommitVersion>,
    already_persisted: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleWalTruncationOutcome {
    covered_through: CommitVersion,
    deleted_segments: usize,
    protected_segments: usize,
    failed_segments: usize,
    delete_outcomes: Vec<WalSegmentDeleteOutcome>,
    delete_failures: Vec<WalSegmentDeleteFailure>,
    sidecar_deletes: Vec<WalSidecarDeleteOutcome>,
    recovery_health: Option<super::RecoveryHealth>,
}

impl LifecycleCheckpointRequest {
    pub(crate) fn new(
        branch_id: BranchId,
        snapshot_id: u64,
        created_at: Timestamp,
    ) -> LifecycleResult<Self> {
        let request = Self {
            branch_id,
            snapshot_id,
            created_at,
            extra_sections: Vec::new(),
            persist_flush_watermark_after_checkpoint: false,
            truncate_wal_after_checkpoint: false,
            retention_critical: false,
            delta_cap_bytes: crate::format::MAX_MATERIALIZED_SNAPSHOT_PAYLOAD_BYTES,
        };
        request.validate()?;
        Ok(request)
    }

    /// Lower the delta cap below the format ceiling (never above it: the
    /// container encoder would still refuse the publish).
    pub(crate) fn with_delta_cap_bytes(mut self, cap_bytes: usize) -> LifecycleResult<Self> {
        if cap_bytes == 0 || cap_bytes > crate::format::MAX_MATERIALIZED_SNAPSHOT_PAYLOAD_BYTES {
            return Err(LifecycleError::InvalidConfig {
                field: "checkpoint_delta_cap_bytes",
                reason: "must be nonzero and at most the snapshot payload ceiling",
            });
        }
        self.delta_cap_bytes = cap_bytes;
        Ok(self)
    }

    pub(crate) const fn delta_cap_bytes(&self) -> usize {
        self.delta_cap_bytes
    }

    #[allow(
        dead_code,
        reason = "extra snapshot sections are passed by maintenance integrations"
    )]
    pub(crate) fn with_extra_sections(mut self, extra_sections: Vec<SnapshotSection>) -> Self {
        self.extra_sections = extra_sections;
        self
    }

    #[allow(
        dead_code,
        reason = "checkpoint callers opt into flush-watermark persistence explicitly"
    )]
    pub(crate) const fn with_flush_watermark_after_checkpoint(mut self, enabled: bool) -> Self {
        self.persist_flush_watermark_after_checkpoint = enabled;
        self
    }

    #[allow(
        dead_code,
        reason = "checkpoint callers opt into WAL truncation explicitly"
    )]
    pub(crate) const fn with_wal_truncation_after_checkpoint(mut self, enabled: bool) -> Self {
        self.truncate_wal_after_checkpoint = enabled;
        self
    }

    #[allow(
        dead_code,
        reason = "WAL-growth maintenance marks checkpoints that must not be blocked by optional artifact budget"
    )]
    pub(crate) const fn with_retention_critical(mut self, enabled: bool) -> Self {
        self.retention_critical = enabled;
        self
    }

    pub(crate) const fn branch_id(&self) -> BranchId {
        self.branch_id
    }

    pub(crate) const fn snapshot_id(&self) -> u64 {
        self.snapshot_id
    }

    pub(crate) const fn created_at(&self) -> Timestamp {
        self.created_at
    }

    pub(crate) fn extra_sections(&self) -> &[SnapshotSection] {
        &self.extra_sections
    }

    pub(crate) const fn persist_flush_watermark_after_checkpoint(&self) -> bool {
        self.persist_flush_watermark_after_checkpoint
    }

    pub(crate) const fn truncate_wal_after_checkpoint(&self) -> bool {
        self.truncate_wal_after_checkpoint
    }

    pub(crate) const fn is_retention_critical(&self) -> bool {
        self.retention_critical
    }

    fn validate(&self) -> LifecycleResult<()> {
        if self.snapshot_id == 0 {
            return Err(LifecycleError::InvalidConfig {
                field: "checkpoint_snapshot_id",
                reason: "checkpoint snapshot id must be nonzero",
            });
        }
        Ok(())
    }
}

#[allow(
    dead_code,
    reason = "checkpoint outcome accessors are consumed by maintenance and closeout tests"
)]
impl LifecycleCheckpointOutcome {
    fn deferred(request: &LifecycleCheckpointRequest) -> Self {
        Self {
            status: LifecycleCheckpointStatus::DeferredNoVisibleRows,
            branch_id: request.branch_id(),
            checkpoint_watermark: None,
            snapshot_id: None,
            row_count: 0,
            section_count: 0,
            snapshot_object: None,
            active_wal_segment: None,
            flush_watermark: None,
            wal_truncation: None,
            recovery_health: None,
            failure: None,
            delta_payload_bytes: None,
        }
    }

    fn deferred_delta_exceeds_cap(
        request: &LifecycleCheckpointRequest,
        delta_payload_bytes: u64,
    ) -> Self {
        Self {
            status: LifecycleCheckpointStatus::DeferredDeltaExceedsCap,
            delta_payload_bytes: Some(delta_payload_bytes),
            ..Self::deferred(request)
        }
    }

    fn deferred_unmaterialized_inherited_layers(request: &LifecycleCheckpointRequest) -> Self {
        Self {
            status: LifecycleCheckpointStatus::DeferredUnmaterializedInheritedLayers,
            ..Self::deferred(request)
        }
    }

    fn completed(
        request: &LifecycleCheckpointRequest,
        watermark: CommitVersion,
        row_count: u64,
        write: &CheckpointWrite,
    ) -> Self {
        Self {
            status: LifecycleCheckpointStatus::Completed,
            branch_id: request.branch_id(),
            checkpoint_watermark: Some(watermark),
            snapshot_id: Some(write.snapshot().snapshot_id()),
            row_count,
            section_count: write.snapshot().section_count(),
            snapshot_object: Some(write.snapshot().object().clone()),
            active_wal_segment: Some(write.active_wal_segment()),
            flush_watermark: None,
            wal_truncation: None,
            recovery_health: None,
            failure: None,
            delta_payload_bytes: None,
        }
    }

    fn partial(
        request: &LifecycleCheckpointRequest,
        status: LifecycleCheckpointStatus,
        watermark: CommitVersion,
        row_count: u64,
        snapshot: &CheckpointSnapshot,
        reason: &'static str,
    ) -> LifecycleResult<Self> {
        Ok(Self {
            status,
            branch_id: request.branch_id(),
            checkpoint_watermark: Some(watermark),
            snapshot_id: Some(snapshot.snapshot_id()),
            row_count,
            section_count: snapshot.section_count(),
            snapshot_object: Some(snapshot.object().clone()),
            active_wal_segment: None,
            flush_watermark: None,
            wal_truncation: None,
            recovery_health: Some(telemetry_health_debt(reason)?),
            failure: Some(LifecycleError::CheckpointSnapshotOrphaned {
                object: Some(snapshot.object().as_str().to_owned()),
                reason,
            }),
            delta_payload_bytes: None,
        })
    }

    /// The delta payload measured against the cap, when the checkpoint
    /// deferred for exceeding it.
    pub(crate) const fn delta_payload_bytes(&self) -> Option<u64> {
        self.delta_payload_bytes
    }

    fn with_flush_watermark(mut self, outcome: LifecycleFlushWatermarkOutcome) -> Self {
        self.flush_watermark = Some(outcome);
        self
    }

    fn with_wal_truncation(mut self, outcome: LifecycleWalTruncationOutcome) -> Self {
        if outcome.completed_with_health_debt() {
            self.recovery_health = outcome.recovery_health().cloned();
        }
        self.wal_truncation = Some(outcome);
        self
    }

    fn with_follow_up_health_debt(mut self, reason: &'static str) -> LifecycleResult<Self> {
        self.recovery_health = Some(telemetry_health_debt(reason)?);
        Ok(self)
    }

    fn with_follow_up_failure(
        mut self,
        status: LifecycleCheckpointStatus,
        reason: &'static str,
    ) -> LifecycleResult<Self> {
        self.status = status;
        self.recovery_health = Some(telemetry_health_debt(reason)?);
        self.failure = Some(LifecycleError::CheckpointPublicationFailed { reason });
        Ok(self)
    }

    pub(crate) const fn status(&self) -> LifecycleCheckpointStatus {
        self.status
    }

    pub(crate) const fn branch_id(&self) -> BranchId {
        self.branch_id
    }

    pub(crate) const fn checkpoint_watermark(&self) -> Option<CommitVersion> {
        self.checkpoint_watermark
    }

    pub(crate) const fn snapshot_id(&self) -> Option<u64> {
        self.snapshot_id
    }

    pub(crate) const fn row_count(&self) -> u64 {
        self.row_count
    }

    pub(crate) const fn section_count(&self) -> usize {
        self.section_count
    }

    pub(crate) fn snapshot_object(&self) -> Option<&ObjectName> {
        self.snapshot_object.as_ref()
    }

    pub(crate) const fn active_wal_segment(&self) -> Option<u64> {
        self.active_wal_segment
    }

    pub(crate) const fn flush_watermark(&self) -> Option<&LifecycleFlushWatermarkOutcome> {
        self.flush_watermark.as_ref()
    }

    pub(crate) const fn wal_truncation(&self) -> Option<&LifecycleWalTruncationOutcome> {
        self.wal_truncation.as_ref()
    }

    pub(crate) const fn recovery_health(&self) -> Option<&super::RecoveryHealth> {
        self.recovery_health.as_ref()
    }

    pub(crate) const fn failure(&self) -> Option<&LifecycleError> {
        self.failure.as_ref()
    }

    pub(crate) fn maintenance_outcome(&self) -> MaintenanceOutcome {
        let status = match self.status {
            LifecycleCheckpointStatus::Completed => MaintenanceOutcomeStatus::Completed,
            LifecycleCheckpointStatus::DeferredNoVisibleRows
            | LifecycleCheckpointStatus::DeferredUnmaterializedInheritedLayers
            | LifecycleCheckpointStatus::DeferredDeltaExceedsCap => {
                MaintenanceOutcomeStatus::Deferred
            }
            LifecycleCheckpointStatus::SnapshotPublishedManifestNotUpdated
            | LifecycleCheckpointStatus::SnapshotVisibilityUncertain
            | LifecycleCheckpointStatus::FlushWatermarkFailed => MaintenanceOutcomeStatus::Failed,
        };
        let mut outcome = MaintenanceOutcome::new(MaintenanceTaskKind::Checkpoint, status)
            .with_effects(
                usize::from(self.snapshot_object.is_some()),
                0,
                self.retryable(),
            )
            .with_state_changes(usize::from(matches!(
                self.status,
                LifecycleCheckpointStatus::Completed
            )))
            .with_stats(LifecycleStats::new(0, 0, 1, 0, 0));
        if let Some(object) = &self.snapshot_object {
            outcome = outcome.with_affected_object_names(vec![object.as_str().to_owned()]);
        }
        if let Some(truncation) = self.wal_truncation() {
            outcome = outcome.with_wal_truncation_follow_up(WalTruncationFollowUp::new(
                truncation.completed_cleanly(),
                truncation.deleted_segments(),
            ));
        }
        if let Some(reason) = self.status_reason() {
            outcome = outcome.with_reason(reason);
        }
        if let Some(health) = self.recovery_health.clone() {
            outcome = outcome.with_recovery_health(health);
        }
        if let Some(error) = &self.failure {
            outcome = outcome.with_source_error(error.clone());
        }
        outcome
    }

    const fn status_reason(&self) -> Option<&'static str> {
        match self.status {
            LifecycleCheckpointStatus::Completed => None,
            LifecycleCheckpointStatus::DeferredNoVisibleRows => {
                Some("checkpoint has no visible rows to publish")
            }
            LifecycleCheckpointStatus::DeferredUnmaterializedInheritedLayers => {
                Some("checkpoint deferred: branch holds unmaterialized inherited layers")
            }
            LifecycleCheckpointStatus::DeferredDeltaExceedsCap => {
                Some("checkpoint deferred: delta exceeds the snapshot payload cap; flushing first")
            }
            LifecycleCheckpointStatus::SnapshotPublishedManifestNotUpdated => {
                Some("checkpoint snapshot published before manifest update failed")
            }
            LifecycleCheckpointStatus::SnapshotVisibilityUncertain => {
                Some("checkpoint final manifest visibility is uncertain")
            }
            LifecycleCheckpointStatus::FlushWatermarkFailed => {
                Some("checkpoint flush watermark persistence failed")
            }
        }
    }

    const fn retryable(&self) -> bool {
        matches!(
            self.status,
            LifecycleCheckpointStatus::SnapshotPublishedManifestNotUpdated
                | LifecycleCheckpointStatus::SnapshotVisibilityUncertain
                | LifecycleCheckpointStatus::FlushWatermarkFailed
                | LifecycleCheckpointStatus::DeferredDeltaExceedsCap
        )
    }
}

fn validate_flush_watermark_input(
    candidate: CommitVersion,
    proof: &LifecycleFlushWatermarkProof,
) -> LifecycleResult<()> {
    if candidate.as_u64() == 0 {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "flush watermark candidate must be nonzero",
        });
    }
    match proof {
        LifecycleFlushWatermarkProof::TableManifestCovered(proof) => {
            proof.validate_for_candidate(candidate)?;
        }
        LifecycleFlushWatermarkProof::Combined { table_manifest, .. } => {
            table_manifest.validate_for_candidate(candidate)?;
        }
        LifecycleFlushWatermarkProof::CheckpointCovered { .. }
        | LifecycleFlushWatermarkProof::AlreadyPersisted
        | LifecycleFlushWatermarkProof::TableObjectsOnly { .. } => {}
    }
    Ok(())
}

fn validate_table_manifest_proof_extending_retention_watermark(
    proof: &LifecycleTableManifestFlushCoverageProof,
    retention_watermark: CommitVersion,
    manifest_epoch: Option<u64>,
    recovery_health_epoch: Option<u64>,
    required_branch_epochs: &[(BranchId, u64)],
) -> LifecycleResult<()> {
    let Some(manifest_epoch) = manifest_epoch else {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof requires current manifest epoch",
        });
    };
    let Some(recovery_health_epoch) = recovery_health_epoch else {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof requires current recovery health epoch",
        });
    };
    if manifest_epoch == 0 {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof manifest epoch must be nonzero",
        });
    }
    if recovery_health_epoch == 0 {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof recovery health epoch must be nonzero",
        });
    }

    let branch_epochs = sorted_required_branch_epochs(required_branch_epochs)?;
    if branch_epochs.is_empty() {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof requires a current branch set",
        });
    }
    let required_branches = branch_epochs
        .iter()
        .map(|(branch, _)| *branch)
        .collect::<Vec<_>>();
    proof.validate_current_epochs(manifest_epoch, recovery_health_epoch)?;
    proof.validate_current_branch_epochs(&branch_epochs)?;
    proof.validate_required_branches(&required_branches)?;
    proof.validate_extends_checkpoint(retention_watermark)
}

fn sorted_required_branch_epochs(
    branch_epochs: &[(BranchId, u64)],
) -> LifecycleResult<Vec<(BranchId, u64)>> {
    let mut branch_epochs = branch_epochs.to_vec();
    branch_epochs.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
    if branch_epochs.iter().any(|(_, epoch)| *epoch == 0) {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof branch epoch must be nonzero",
        });
    }
    if branch_epochs.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof required branch epochs contain duplicates",
        });
    }
    Ok(branch_epochs)
}

#[allow(
    dead_code,
    reason = "table-manifest flush proof diagnostics are consumed by generated and closeout tests"
)]
impl LifecycleTableManifestFlushCoverageProof {
    pub(crate) fn new(
        candidate: CommitVersion,
        manifest_epoch: u64,
        recovery_health_epoch: u64,
        mut branch_coverages: Vec<LifecycleTableManifestBranchCoverage>,
    ) -> LifecycleResult<Self> {
        branch_coverages.sort_by(|left, right| {
            left.branch_id()
                .as_bytes()
                .cmp(right.branch_id().as_bytes())
                .then_with(|| {
                    left.manifest_object()
                        .as_str()
                        .cmp(right.manifest_object().as_str())
                })
        });
        let proof = Self {
            candidate,
            manifest_epoch,
            recovery_health_epoch,
            branch_coverages,
        };
        proof.validate()?;
        Ok(proof)
    }

    // Shape-only constructor: builds a proof from manifests without consulting
    // branch state, so the resulting `covered_versions` are empty. That means
    // `validate_extends_checkpoint` will always reject when the candidate sits
    // above the checkpoint watermark — there's no per-commit evidence that the
    // interval is covered. Use this for proof shape, staleness, and health
    // tests, and use `from_branch_manifest` when actually persisting.
    pub(crate) fn from_table_manifests(
        candidate: CommitVersion,
        manifests: &[TableManifest],
        health: &RecoveryHealth,
    ) -> LifecycleResult<Self> {
        let manifest_epoch = manifests
            .iter()
            .map(TableManifest::manifest_sequence)
            .max()
            .ok_or(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof requires at least one manifest",
            })?;
        let recovery_health_epoch = recovery_health_epoch(health)?;
        let branch_coverages = manifests
            .iter()
            .map(|manifest| branch_coverage_from_manifest(candidate, manifest))
            .collect::<LifecycleResult<Vec<_>>>()?;
        Self::new(
            candidate,
            manifest_epoch,
            recovery_health_epoch,
            branch_coverages,
        )
    }

    pub(crate) fn from_branch_manifest(
        candidate: CommitVersion,
        branch: &BranchLocalState,
        manifest: &TableManifest,
        health: &RecoveryHealth,
    ) -> LifecycleResult<Self> {
        Self::from_branch_manifest_with_floor(
            candidate,
            branch,
            manifest,
            health,
            CommitVersion::ZERO,
        )
    }

    /// Like [`Self::from_branch_manifest`], but bounds the per-commit coverage scan to
    /// `[floor, candidate]`. Runtime callers pass the current checkpoint watermark as
    /// `floor` so already-flushed history is skipped (the lock-convoy fix); tests use
    /// `from_branch_manifest`, which passes `CommitVersion::ZERO` (unbounded).
    pub(crate) fn from_branch_manifest_with_floor(
        candidate: CommitVersion,
        branch: &BranchLocalState,
        manifest: &TableManifest,
        health: &RecoveryHealth,
        floor: CommitVersion,
    ) -> LifecycleResult<Self> {
        if branch.branch_id() != manifest.branch_id() {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof branch does not match branch state",
            });
        }
        if branch_has_unflushed_rows_at_or_below(branch, candidate) {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason:
                    "mutable rows at or below flush watermark are not covered by table manifest",
            });
        }
        let recovery_health_epoch = recovery_health_epoch(health)?;
        let branch_coverage = branch_coverage_from_state_and_manifest(
            candidate,
            branch.owned_levels(),
            branch.inherited_layers(),
            manifest,
            floor,
            branch.retained_history_floor(),
        )?;
        Self::new(
            candidate,
            manifest.manifest_sequence(),
            recovery_health_epoch,
            vec![branch_coverage],
        )
    }

    /// Build the coverage proof from an owned durable-layout snapshot (owned levels +
    /// inherited layers) so the O(rows) scan can run off the runtime lock (D.2b).
    /// Unlike [`Self::from_branch_manifest_with_floor`] this does NOT run the
    /// memtable (`active`/`frozen`) check: that re-runs under the lock at apply time
    /// against the *current* memtable, because a concurrent commit could land a row at
    /// or below the candidate after this off-lock scan. `recovery_health_epoch` is
    /// captured under the lock and stamped into the proof; the apply step re-reads the
    /// current manifest/health epochs and calls `validate_current_epochs` /
    /// `validate_current_branch_epochs`, which reject a proof built before a concurrent
    /// flush/compaction advanced the table-manifest sequence. `retained_history_floor`
    /// is the branch's live floor, captured under the lock with `owned_levels` (#3829).
    #[allow(
        clippy::too_many_arguments,
        reason = "the off-lock proof takes each input the lock-held capture snapshots"
    )]
    pub(crate) fn from_durable_snapshot(
        candidate: CommitVersion,
        branch_id: BranchId,
        owned_levels: &[Vec<BranchOwnedTable>],
        inherited_layers: &[BranchInheritedLayer],
        manifest: &TableManifest,
        recovery_health_epoch: u64,
        floor: CommitVersion,
        retained_history_floor: Option<CommitVersion>,
    ) -> LifecycleResult<Self> {
        if branch_id != manifest.branch_id() {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof branch does not match branch state",
            });
        }
        let branch_coverage = branch_coverage_from_state_and_manifest(
            candidate,
            owned_levels,
            inherited_layers,
            manifest,
            floor,
            retained_history_floor,
        )?;
        Self::new(
            candidate,
            manifest.manifest_sequence(),
            recovery_health_epoch,
            vec![branch_coverage],
        )
    }

    pub(crate) fn validate_for_candidate(&self, candidate: CommitVersion) -> LifecycleResult<()> {
        self.validate()?;
        if self.candidate != candidate {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "flush watermark candidate does not match table manifest proof",
            });
        }
        Ok(())
    }

    pub(crate) fn validate_current_epochs(
        &self,
        manifest_epoch: u64,
        recovery_health_epoch: u64,
    ) -> LifecycleResult<()> {
        if self.manifest_epoch != manifest_epoch {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof is stale",
            });
        }
        if self.recovery_health_epoch != recovery_health_epoch {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof recovery health is stale",
            });
        }
        Ok(())
    }

    pub(crate) fn validate_current_branch_epochs(
        &self,
        branch_epochs: &[(BranchId, u64)],
    ) -> LifecycleResult<()> {
        for (branch, epoch) in branch_epochs {
            let Some(coverage) = self
                .branch_coverages
                .iter()
                .find(|coverage| coverage.branch_id() == *branch)
            else {
                return Err(LifecycleError::WalRetentionProofIncomplete {
                    reason: "table manifest flush proof is missing branch coverage",
                });
            };
            if coverage.manifest_sequence() != *epoch {
                return Err(LifecycleError::WalRetentionProofIncomplete {
                    reason: "table manifest flush proof has stale branch manifest epoch",
                });
            }
        }
        Ok(())
    }

    pub(crate) fn validate_required_branches(&self, branches: &[BranchId]) -> LifecycleResult<()> {
        for branch in branches {
            if !self
                .branch_coverages
                .iter()
                .any(|coverage| coverage.branch_id() == *branch)
            {
                return Err(LifecycleError::WalRetentionProofIncomplete {
                    reason: "table manifest flush proof is missing branch coverage",
                });
            }
        }
        Ok(())
    }

    pub(crate) fn validate_extends_checkpoint(
        &self,
        checkpoint_watermark: CommitVersion,
    ) -> LifecycleResult<()> {
        for coverage in &self.branch_coverages {
            coverage.validate_extends_checkpoint(checkpoint_watermark, self.candidate)?;
        }
        Ok(())
    }

    pub(crate) const fn candidate(&self) -> CommitVersion {
        self.candidate
    }

    pub(crate) const fn manifest_epoch(&self) -> u64 {
        self.manifest_epoch
    }

    pub(crate) const fn recovery_health_epoch(&self) -> u64 {
        self.recovery_health_epoch
    }

    pub(crate) fn branch_coverages(&self) -> &[LifecycleTableManifestBranchCoverage] {
        &self.branch_coverages
    }

    fn validate(&self) -> LifecycleResult<()> {
        if self.candidate == CommitVersion::ZERO {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "flush watermark candidate must be nonzero",
            });
        }
        if self.manifest_epoch == 0 {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof manifest epoch must be nonzero",
            });
        }
        if self.recovery_health_epoch == 0 {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof recovery health epoch must be nonzero",
            });
        }
        if self.branch_coverages.is_empty() {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof requires branch coverage",
            });
        }
        let mut previous: Option<BranchId> = None;
        for coverage in &self.branch_coverages {
            coverage.validate(self.candidate)?;
            if previous.is_some_and(|branch| branch == coverage.branch_id()) {
                return Err(LifecycleError::WalRetentionProofIncomplete {
                    reason: "table manifest flush proof contains duplicate branch coverage",
                });
            }
            previous = Some(coverage.branch_id());
        }
        Ok(())
    }
}

#[allow(
    dead_code,
    reason = "table-manifest branch coverage accessors are consumed by proof tests"
)]
impl LifecycleTableManifestBranchCoverage {
    pub(crate) fn new(
        branch_id: BranchId,
        covered_min: CommitVersion,
        covered_max: CommitVersion,
        manifest_object: ObjectName,
        table_count: usize,
        row_families: LifecycleTableManifestCoverageFamilies,
    ) -> LifecycleResult<Self> {
        let coverage = Self {
            branch_id,
            covered_min,
            covered_max,
            covered_versions: Vec::new(),
            retained_history_floor: None,
            manifest_sequence: 1,
            manifest_object,
            table_count,
            row_families,
        };
        coverage.validate(covered_max)?;
        Ok(coverage)
    }

    fn new_with_versions(
        branch_id: BranchId,
        covered_min: CommitVersion,
        covered_max: CommitVersion,
        mut covered_versions: Vec<CommitVersion>,
        retained_history_floor: Option<CommitVersion>,
        manifest_sequence: u64,
        manifest_object: ObjectName,
        table_count: usize,
        row_families: LifecycleTableManifestCoverageFamilies,
    ) -> LifecycleResult<Self> {
        covered_versions.sort();
        covered_versions.dedup();
        let coverage = Self {
            branch_id,
            covered_min,
            covered_max,
            covered_versions,
            retained_history_floor,
            manifest_sequence,
            manifest_object,
            table_count,
            row_families,
        };
        coverage.validate(covered_max)?;
        Ok(coverage)
    }

    pub(crate) const fn branch_id(&self) -> BranchId {
        self.branch_id
    }

    pub(crate) const fn covered_min(&self) -> CommitVersion {
        self.covered_min
    }

    pub(crate) const fn covered_max(&self) -> CommitVersion {
        self.covered_max
    }

    pub(crate) fn covered_versions(&self) -> &[CommitVersion] {
        &self.covered_versions
    }

    pub(crate) const fn manifest_sequence(&self) -> u64 {
        self.manifest_sequence
    }

    pub(crate) const fn manifest_object(&self) -> &ObjectName {
        &self.manifest_object
    }

    pub(crate) const fn table_count(&self) -> usize {
        self.table_count
    }

    pub(crate) const fn row_families(&self) -> LifecycleTableManifestCoverageFamilies {
        self.row_families
    }

    fn validate(&self, candidate: CommitVersion) -> LifecycleResult<()> {
        if self.covered_min == CommitVersion::ZERO {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest branch coverage minimum must be nonzero",
            });
        }
        if self.covered_min > self.covered_max {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest branch coverage range is invalid",
            });
        }
        if self.covered_max < candidate {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "flush watermark candidate exceeds table manifest coverage",
            });
        }
        if self.table_count == 0 {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest branch coverage requires at least one table",
            });
        }
        self.row_families.validate()
    }

    fn validate_extends_checkpoint(
        &self,
        checkpoint_watermark: CommitVersion,
        candidate: CommitVersion,
    ) -> LifecycleResult<()> {
        // #3829: a version below the retained-history floor needs no row.
        let covered_from =
            coverage_lower_bound_above_floor(checkpoint_watermark, self.retained_history_floor);
        if candidate <= covered_from {
            return Ok(());
        }
        let Some(first_needed) = covered_from.as_u64().checked_add(1) else {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof checkpoint lower bound overflowed",
            });
        };
        if self.covered_min.as_u64() > first_needed || self.covered_max < candidate {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof does not cover checkpoint extension range",
            });
        }
        if !versions_cover_interval(&self.covered_versions, first_needed, candidate.as_u64()) {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof has a commit-version gap",
            });
        }
        Ok(())
    }
}

#[allow(
    dead_code,
    reason = "row-family proof toggles are consumed by coverage tests"
)]
impl LifecycleTableManifestCoverageFamilies {
    pub(crate) const fn complete() -> Self {
        Self {
            bits: COVERAGE_COMPLETE,
        }
    }

    pub(crate) const fn without_tombstones(mut self) -> Self {
        self.bits &= !COVERAGE_TOMBSTONES;
        self
    }

    pub(crate) const fn without_timeline_rows(mut self) -> Self {
        self.bits &= !COVERAGE_TIMELINE_ROWS;
        self
    }

    pub(crate) const fn without_inherited_layers(mut self) -> Self {
        self.bits &= !COVERAGE_INHERITED_LAYERS;
        self
    }

    pub(crate) const fn user_rows(self) -> bool {
        self.bits & COVERAGE_USER_ROWS != 0
    }

    pub(crate) const fn tombstones(self) -> bool {
        self.bits & COVERAGE_TOMBSTONES != 0
    }

    pub(crate) const fn timeline_rows(self) -> bool {
        self.bits & COVERAGE_TIMELINE_ROWS != 0
    }

    pub(crate) const fn inherited_layers(self) -> bool {
        self.bits & COVERAGE_INHERITED_LAYERS != 0
    }

    pub(crate) const fn materialized_replacements(self) -> bool {
        self.bits & COVERAGE_MATERIALIZED_REPLACEMENTS != 0
    }

    const fn validate(self) -> LifecycleResult<()> {
        if !self.user_rows() {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof is missing user row coverage",
            });
        }
        if !self.tombstones() {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof is missing tombstone coverage",
            });
        }
        if !self.timeline_rows() {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof is missing timeline coverage",
            });
        }
        if !self.inherited_layers() {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof is missing inherited layer coverage",
            });
        }
        if !self.materialized_replacements() {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table manifest flush proof is missing materialized replacement coverage",
            });
        }
        Ok(())
    }
}

fn branch_coverage_from_manifest(
    candidate: CommitVersion,
    manifest: &TableManifest,
) -> LifecycleResult<LifecycleTableManifestBranchCoverage> {
    let mut tables = manifest_table_refs(manifest);
    let Some(first) = tables.next() else {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof requires at least one table",
        });
    };
    let mut covered_min = first.facts().commit_min();
    let mut covered_max = first.facts().commit_max();
    let mut table_count = 1usize;
    for table in tables {
        covered_min = covered_min.min(table.facts().commit_min());
        covered_max = covered_max.max(table.facts().commit_max());
        table_count = table_count.saturating_add(1);
    }
    let manifest_object = ObjectLayout::branch_table_manifest(&manifest.branch_id().to_string())
        .map_err(|source| {
            LifecycleError::lower_layer_with(
                LifecycleLowerLayer::Layout,
                "table manifest object layout failed",
                source,
            )
        })?;
    LifecycleTableManifestBranchCoverage::new_with_versions(
        manifest.branch_id(),
        covered_min,
        covered_max,
        Vec::new(),
        None,
        manifest.manifest_sequence(),
        manifest_object,
        table_count,
        LifecycleTableManifestCoverageFamilies::complete(),
    )
    .and_then(|coverage| {
        coverage.validate(candidate)?;
        Ok(coverage)
    })
}

fn branch_coverage_from_state_and_manifest(
    candidate: CommitVersion,
    owned_levels: &[Vec<BranchOwnedTable>],
    inherited_layers: &[BranchInheritedLayer],
    manifest: &TableManifest,
    floor: CommitVersion,
    live_floor: Option<CommitVersion>,
) -> LifecycleResult<LifecycleTableManifestBranchCoverage> {
    let base = branch_coverage_from_manifest(candidate, manifest)?;
    let durable_floor =
        RetainedHistoryFacts::from_extension_sections(manifest.extension_sections())
            .map_err(format_error)?
            .map(|facts| facts.retained_version_floor);
    let covered_versions = branch_durable_commit_versions_in_interval(
        owned_levels,
        inherited_layers,
        floor,
        candidate,
    );
    LifecycleTableManifestBranchCoverage::new_with_versions(
        base.branch_id(),
        base.covered_min(),
        base.covered_max(),
        covered_versions,
        publish_proof_retained_floor(live_floor, durable_floor),
        manifest.manifest_sequence(),
        base.manifest_object().clone(),
        base.table_count(),
        base.row_families(),
    )
}

/// The exclusive lower bound of the versions a durable-row coverage check needs
/// a row for: `watermark`, raised to just below the retained-history floor.
/// Pruning (CMP-002) can drop every row of a commit below the floor and never
/// drops a row at or above it, so a version below the floor needs no row. The
/// timestamp half of the pruning rule cannot be checked for a row that is gone,
/// so the version floor alone decides. Recovery applies it at open (#3804) and
/// the flush-watermark publish applies it to its proof (#3829).
pub(crate) fn coverage_lower_bound_above_floor(
    watermark: CommitVersion,
    retained_history_floor: Option<CommitVersion>,
) -> CommitVersion {
    retained_history_floor.map_or(watermark, |floor| {
        watermark.max(CommitVersion::new(floor.as_u64().saturating_sub(1)))
    })
}

/// #3829: the floor the flush-watermark publish proof exempts versions below.
/// It is the lower of the branch's live floor and the floor the proof's table
/// manifest records, and there is none when either is absent. The open check
/// exempts only versions below the floor of the table manifest it recovers, so
/// publish must not exempt more. The live floor runs ahead of the manifest when
/// a compaction installs and its manifest publish fails or defers. Within a
/// process, a manifest floor with no live floor can only be the
/// `max_commit_version` fallback, which no prune backs. After a reopen,
/// recovery restores the manifest's floor as the live floor, so both sides
/// agree. Versions are database-global, so a version below the floor may also
/// belong to a deleted branch, which leaves a gap no prune explains.
pub(crate) fn publish_proof_retained_floor(
    live_floor: Option<CommitVersion>,
    durable_floor: Option<CommitVersion>,
) -> Option<CommitVersion> {
    live_floor
        .zip(durable_floor)
        .map(|(live, durable)| live.min(durable))
}

/// Commit versions in `[floor, candidate]` held by the branch's durable owned-level
/// tables (and inherited layers). Tables whose `commit_range()` does not overlap the
/// interval are skipped without touching their rows, so when `floor` is the current
/// checkpoint watermark only the few recent tables are scanned. Equivalent to filtering
/// every row to the interval, but `O(tables) + O(rows in overlapping tables)` rather
/// than `O(total rows)` — the fix for the durable maintenance lock convoy
/// (see `docs/design/performance/durable-background-lock-convoy.md`).
pub(crate) fn branch_durable_commit_versions_in_interval(
    owned_levels: &[Vec<BranchOwnedTable>],
    inherited_layers: &[BranchInheritedLayer],
    floor: CommitVersion,
    candidate: CommitVersion,
) -> Vec<CommitVersion> {
    // BS4.4g: stream each in-window table's rows through its cursor (never a full materialization),
    // so this holds once durable owned tables are lazy.
    let mut versions: Vec<CommitVersion> = Vec::new();
    for table in owned_levels.iter().flatten().chain(
        inherited_layers
            .iter()
            .flat_map(|layer| layer.owned_levels().iter().flatten()),
    ) {
        let range = table.facts().commit_range();
        if range.max() < floor || range.min() > candidate {
            continue;
        }
        for_each_reader_row(table.reader(), |row| {
            let version = row.commit_version();
            if version >= floor && version <= candidate {
                versions.push(version);
            }
        });
    }
    versions.sort();
    versions.dedup();
    versions
}

/// The base floor a checkpoint snapshot deltas over for `branch`: the highest durably-flushed
/// (owned-level) commit at or below `visible_version`, or `None` when the branch has no durable
/// owned rows under the watermark (a full, self-contained snapshot needs no base). Recorded
/// with the snapshot facts so recovery can require the table-manifest base.
///
/// Callers fold this into a single global `flushed_through` (max across branches). Multiple
/// branches can flush: the snapshot records which branches hold a durable base (section kind 4,
/// space-reclamation contract §3.2) and recovery decides per branch — a member whose manifest
/// survives combines, a member whose manifest is gone is an orphaned delta (its rows are
/// discarded and only its WAL-contiguous prefix is replayed, under `DataLoss` health), a non-member
/// is a self-contained full snapshot.
pub(crate) fn branch_checkpoint_flush_boundary(
    owned_levels: &[Vec<BranchOwnedTable>],
    inherited_layers: &[BranchInheritedLayer],
    visible_version: CommitVersion,
    table_is_durable: &dyn Fn(&crate::table::TableIdentity) -> bool,
) -> Option<CommitVersion> {
    let tables = owned_levels.iter().flatten().chain(
        inherited_layers
            .iter()
            .flat_map(|layer| layer.owned_levels().iter().flatten()),
    );
    let mut boundary: Option<CommitVersion> = None;
    for table in tables {
        // #2863: only a DURABLY-cataloged table is a flush base. A volatile
        // owned table (a snapshot-install L0) has no durable manifest behind
        // it — recording its coverage as `flushed_through` would let the
        // snapshot delta over content that only the superseded snapshot
        // holds, and the WAL truncation then destroys it.
        if !table_is_durable(table.descriptor().identity()) {
            continue;
        }
        let range = table.facts().commit_range();
        if range.min() > visible_version {
            continue;
        }
        // Whole-table fast path uses the O(1) range max; only a table that straddles
        // `visible_version` needs a row scan to find its largest covered version.
        let table_boundary = if range.max() <= visible_version {
            range.max()
        } else {
            // BS4.4g: straddle fallback via a cursor fold rather than a full row scan.
            let mut max_covered: Option<CommitVersion> = None;
            for_each_reader_row(table.reader(), |row| {
                let version = row.commit_version();
                if version <= visible_version {
                    max_covered = Some(max_covered.map_or(version, |current| current.max(version)));
                }
            });
            let Some(max_covered) = max_covered else {
                continue;
            };
            max_covered
        };
        boundary = Some(boundary.map_or(table_boundary, |current| current.max(table_boundary)));
    }
    boundary
}

// BS4.5b: recovery's flush-watermark coverage check trusts the manifest's O(1) max-version fact in
// release and verifies this exact per-version contiguity only under the debug oracle, so this scan
// (O(dataset) when unbounded by a checkpoint) is compiled out of release open. Recovery passes
// `flush_coverage_lower_bound` as the lower bound: the retained-history floor can raise it above the
// checkpoint watermark, since a prune leaves no row for some versions below the floor (#3804).
#[cfg(debug_assertions)]
pub(crate) fn branch_durable_rows_cover_interval(
    owned_levels: &[Vec<BranchOwnedTable>],
    inherited_layers: &[BranchInheritedLayer],
    checkpoint_watermark: CommitVersion,
    candidate: CommitVersion,
) -> bool {
    if candidate <= checkpoint_watermark {
        return true;
    }
    checkpoint_watermark
        .as_u64()
        .checked_add(1)
        .is_some_and(|first| {
            versions_cover_interval(
                &branch_durable_commit_versions_in_interval(
                    owned_levels,
                    inherited_layers,
                    checkpoint_watermark,
                    candidate,
                ),
                first,
                candidate.as_u64(),
            )
        })
}

/// BS4.5b: O(tables) release fail-safe for flush-watermark recovery. Checks that the durable tables'
/// commit-range *intervals* union-cover `(checkpoint_watermark, candidate]` with no gap — using only
/// each table's `commit_range()` facts (metadata), never a row scan. This is weaker than the per-version
/// `branch_durable_rows_cover_interval` oracle (it cannot see a gap *inside* a single table's [min,max]
/// range), but it catches an inter-table version gap — the orphaned/partial-durable-state shape where the
/// flush watermark claims coverage the tables do not back — so fast open keeps a release guard against
/// silently trusting such a watermark. Per-version contiguity implies interval coverage, so a correctly
/// flushed branch always passes (no false positives). Recovery passes `flush_coverage_lower_bound` as
/// the lower bound, which the retained-history floor can raise (#3804): below the floor a prune can
/// leave a gap, so this guard says nothing about versions there.
pub(crate) fn branch_durable_ranges_cover_interval(
    owned_levels: &[Vec<BranchOwnedTable>],
    inherited_layers: &[BranchInheritedLayer],
    checkpoint_watermark: CommitVersion,
    candidate: CommitVersion,
) -> bool {
    if candidate <= checkpoint_watermark {
        return true;
    }
    let Some(first_needed) = checkpoint_watermark.as_u64().checked_add(1) else {
        return false;
    };
    let candidate = candidate.as_u64();
    let mut ranges: Vec<(u64, u64)> = owned_levels
        .iter()
        .flatten()
        .chain(
            inherited_layers
                .iter()
                .flat_map(|layer| layer.owned_levels().iter().flatten()),
        )
        .filter_map(|table| {
            let range = table.facts().commit_range();
            let (min, max) = (range.min().as_u64(), range.max().as_u64());
            // Keep only ranges that overlap the target interval; others cannot contribute coverage.
            (max >= first_needed && min <= candidate).then_some((min, max))
        })
        .collect();
    ranges.sort_unstable();
    ranges_cover_interval(&ranges, first_needed, candidate)
}

pub(crate) fn branch_has_unflushed_rows_at_or_below(
    branch: &BranchLocalState,
    candidate: CommitVersion,
) -> bool {
    branch
        .active()
        .iter()
        .any(|row| row.row().commit_version() <= candidate)
        || branch.frozen().iter().any(|table| {
            table
                .iter()
                .any(|row| row.row().commit_version() <= candidate)
        })
}

fn versions_cover_interval(versions: &[CommitVersion], first_needed: u64, candidate: u64) -> bool {
    let mut expected = first_needed;
    for version in versions {
        let raw = version.as_u64();
        if raw < expected {
            continue;
        }
        if raw != expected {
            return false;
        }
        if raw == candidate {
            return true;
        }
        let Some(next) = expected.checked_add(1) else {
            return false;
        };
        expected = next;
    }
    false
}

/// Whether `sorted_ranges` (inclusive `(min, max)` commit-version intervals, ascending by `min`)
/// union-cover `[first_needed, candidate]` contiguously. `expected` tracks the first version not yet
/// covered; a range whose `min` overshoots it is a gap. Empty or short-of-`candidate` ⇒ false.
fn ranges_cover_interval(sorted_ranges: &[(u64, u64)], first_needed: u64, candidate: u64) -> bool {
    let mut expected = first_needed;
    for &(min, max) in sorted_ranges {
        if min > expected {
            return false;
        }
        if max >= expected {
            match max.checked_add(1) {
                Some(next) => expected = next,
                // Covered through u64::MAX, which is ≥ candidate.
                None => return true,
            }
        }
        if expected > candidate {
            return true;
        }
    }
    expected > candidate
}

fn manifest_table_refs(manifest: &TableManifest) -> impl Iterator<Item = &TableManifestTableRef> {
    manifest
        .levels()
        .iter()
        .flat_map(TableManifestLevel::tables)
        .chain(
            manifest
                .inherited_layers()
                .iter()
                .flat_map(TableManifestInheritedLayer::levels)
                .flat_map(TableManifestLevel::tables),
        )
}

pub(crate) fn recovery_health_epoch(health: &RecoveryHealth) -> LifecycleResult<u64> {
    match health {
        RecoveryHealth::Healthy => Ok(1),
        RecoveryHealth::Degraded {
            class: RecoveryDegradationClass::Telemetry,
            faults,
        } => u64::try_from(faults.len())
            .map(|count| count.max(1))
            .map_err(|_| LifecycleError::WalRetentionProofIncomplete {
                reason: "recovery health epoch does not fit in u64",
            }),
        RecoveryHealth::Degraded { .. } | RecoveryHealth::Failed { .. } => {
            Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "unsafe recovery health cannot prove table manifest flush watermark",
            })
        }
    }
}

#[allow(
    dead_code,
    reason = "flush-watermark outcome accessors are consumed by maintenance tests"
)]
impl LifecycleFlushWatermarkOutcome {
    fn persisted(candidate: CommitVersion) -> Self {
        Self {
            candidate,
            persisted: Some(candidate),
            already_persisted: false,
        }
    }

    fn already_persisted(candidate: CommitVersion) -> Self {
        Self {
            candidate,
            persisted: Some(candidate),
            already_persisted: true,
        }
    }

    pub(crate) const fn was_persisted(&self) -> bool {
        !self.already_persisted
    }

    pub(crate) const fn was_already_persisted(&self) -> bool {
        self.already_persisted
    }

    pub(crate) const fn candidate(&self) -> CommitVersion {
        self.candidate
    }

    pub(crate) const fn persisted_watermark(&self) -> Option<CommitVersion> {
        self.persisted
    }

    pub(crate) fn maintenance_outcome(&self) -> MaintenanceOutcome {
        let state_changes = usize::from(self.was_persisted());
        MaintenanceOutcome::new(
            MaintenanceTaskKind::FlushWatermark,
            MaintenanceOutcomeStatus::Completed,
        )
        .with_state_changes(state_changes)
        .with_stats(LifecycleStats::new(0, 0, 1, 0, 0))
    }
}

pub(crate) fn validate_wal_retention_proof(
    proof: WalRetentionProof,
) -> LifecycleResult<WalRetentionProof> {
    if proof.covered_through() == CommitVersion::ZERO {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "WAL retention proof must be nonzero",
        });
    }
    Ok(proof)
}

#[allow(
    dead_code,
    reason = "WAL truncation outcome accessors are consumed by maintenance tests"
)]
impl LifecycleWalTruncationOutcome {
    fn completed(proof: WalRetentionProof, report: &WalDeleteReport) -> LifecycleResult<Self> {
        let failed_segments = report.failed_segments().len();
        let recovery_health = if failed_segments == 0 {
            None
        } else {
            Some(telemetry_health_debt(
                "WAL truncation failed for one or more segments",
            )?)
        };
        Ok(Self {
            covered_through: proof.covered_through(),
            deleted_segments: report.deleted_segments().len(),
            protected_segments: report.protected_segments().len(),
            failed_segments,
            delete_outcomes: report.delete_outcomes().to_vec(),
            delete_failures: report.delete_failures().to_vec(),
            sidecar_deletes: report.sidecar_deletes().to_vec(),
            recovery_health,
        })
    }

    pub(crate) const fn completed_cleanly(&self) -> bool {
        self.recovery_health.is_none()
    }

    pub(crate) const fn completed_with_health_debt(&self) -> bool {
        self.recovery_health.is_some()
    }

    pub(crate) const fn covered_through(&self) -> CommitVersion {
        self.covered_through
    }

    pub(crate) const fn deleted_segments(&self) -> usize {
        self.deleted_segments
    }

    pub(crate) const fn protected_segments(&self) -> usize {
        self.protected_segments
    }

    pub(crate) const fn failed_segments(&self) -> usize {
        self.failed_segments
    }

    pub(crate) const fn recovery_health(&self) -> Option<&super::RecoveryHealth> {
        self.recovery_health.as_ref()
    }

    pub(crate) fn delete_outcomes(&self) -> &[WalSegmentDeleteOutcome] {
        &self.delete_outcomes
    }

    pub(crate) fn delete_failures(&self) -> &[WalSegmentDeleteFailure] {
        &self.delete_failures
    }

    pub(crate) fn sidecar_deletes(&self) -> &[WalSidecarDeleteOutcome] {
        &self.sidecar_deletes
    }

    pub(crate) fn maintenance_outcome(&self) -> MaintenanceOutcome {
        let status = if self.completed_cleanly() {
            MaintenanceOutcomeStatus::Completed
        } else {
            MaintenanceOutcomeStatus::Failed
        };
        // Deleted segments are the durable state this pass changed; the reclaim
        // ledger classifies a pass by that, not by the (unknown here) byte count.
        let mut outcome = MaintenanceOutcome::new(MaintenanceTaskKind::WalTruncation, status)
            .with_effects(self.deleted_segments, 0, self.failed_segments > 0)
            .with_state_changes(self.deleted_segments)
            .with_stats(LifecycleStats::new(0, 0, 1, 0, 0));
        if let Some(health) = self.recovery_health.clone() {
            outcome = outcome.with_recovery_health(health);
        }
        if self.failed_segments > 0 {
            // A failed segment delete must surface as a TYPED task failure —
            // without a source error the summary reads as an absorbed,
            // untyped failure (the compound-fault harness's exact charge).
            // Latent before #3494: with the active segment protected forever,
            // no covered segment was ever deletable here, so the failure arm
            // was unreachable. Per-segment detail stays in `delete_failures`.
            outcome = outcome.with_source_error(LifecycleError::MaintenanceTaskFailed {
                reason: "WAL truncation failed to delete one or more covered segments",
            });
        } else if self
            .sidecar_deletes
            .iter()
            .any(|sidecar| sidecar.failure().is_some())
        {
            // Sidecar deletion is deliberately best-effort — an orphan
            // metadata sidecar must not turn authoritative WAL retention into
            // a failure — but the fault is still real residue: surface the
            // typed source on the COMPLETED outcome so telemetry and the
            // compound-fault harness see it rather than a silent absorb.
            outcome = outcome.with_source_error(LifecycleError::MaintenanceTaskFailed {
                reason: "WAL truncation left an orphan segment metadata sidecar",
            });
        }
        outcome
    }
}

pub(crate) fn checkpoint_durable_branch(
    branch: &BranchLocalState,
    services: &LifecycleDurableLocalServices<'_>,
    guard_set: &CommitBranchGuardSet,
    read_visible_version: impl FnOnce() -> CommitVersion,
    request: &LifecycleCheckpointRequest,
) -> LifecycleResult<LifecycleCheckpointOutcome> {
    checkpoint_durable_branch_with_budget(
        branch,
        services,
        guard_set,
        read_visible_version,
        request,
        None,
        // Test-facing wrapper: unit tests hand-build states whose owned tables
        // stand in for flushed (durably cataloged) tables. Production paths go
        // through `checkpoint_durable_branch_with_budget` with the real catalog
        // predicate.
        &|_| true,
    )
}

pub(crate) fn checkpoint_durable_branch_with_budget(
    branch: &BranchLocalState,
    services: &LifecycleDurableLocalServices<'_>,
    guard_set: &CommitBranchGuardSet,
    read_visible_version: impl FnOnce() -> CommitVersion,
    request: &LifecycleCheckpointRequest,
    budget: Option<&StorageBudgetLedger>,
    table_is_durable: &dyn Fn(&crate::table::TableIdentity) -> bool,
) -> LifecycleResult<LifecycleCheckpointOutcome> {
    request.validate()?;
    if branch.branch_id() != request.branch_id() {
        return Err(LifecycleError::MaintenanceTaskFailed {
            reason: "checkpoint branch id must match branch state",
        });
    }
    publish_checkpoint(
        services,
        guard_set,
        read_visible_version,
        request,
        budget,
        |visible_version| {
            let (rows, has_durable_rows, flush_boundary) =
                branch_checkpoint_collection(branch, visible_version, table_is_durable)?;
            // W3.1b: persist the retained timeline alongside the delta rows
            // (only when provably complete; a fallback-scan reopen stays
            // correct otherwise).
            let timeline_plans = timeline_plan_for_branch(branch, visible_version)
                .into_iter()
                .collect();
            let mut collection =
                CheckpointCollection::new(rows, has_durable_rows, flush_boundary, timeline_plans);
            collection.record_durable_base(branch.branch_id(), has_durable_rows);
            Ok(collection)
        },
    )
}

/// What a checkpoint's collectors hand the publisher: the bounded delta plus
/// the per-branch facts the snapshot records about it.
#[derive(Clone, Debug, Default)]
pub(crate) struct CheckpointCollection {
    /// The delta rows (active + frozen, plus any volatile owned table's rows)
    /// of every checkpointed branch.
    pub(crate) rows: Vec<crate::row::StorageRow>,
    /// Whether any checkpointed branch holds durable owned-level rows under
    /// the watermark (an empty delta still advances the watermark then).
    pub(crate) has_durable_rows: bool,
    /// The snapshot's base floor: the highest durably flushed commit the delta
    /// sits on, `None` for a self-contained full snapshot.
    pub(crate) flush_boundary: Option<CommitVersion>,
    /// W3.1b / #3643: what each branch whose index was provably complete at
    /// the watermark must make durable of its retained timeline.
    pub(crate) timeline_plans: Vec<BranchTimelinePlan>,
    /// Space-reclamation contract §3.2: the branches whose delta sits on a
    /// durable table-manifest base (a durably catalogued owned table). The
    /// snapshot records the set so recovery can tell an orphaned delta from a
    /// branch it carries in full. Insertion order; sorted at encode.
    pub(crate) durable_base_branches: Vec<BranchId>,
}

impl CheckpointCollection {
    pub(crate) fn new(
        rows: Vec<crate::row::StorageRow>,
        has_durable_rows: bool,
        flush_boundary: Option<CommitVersion>,
        timeline_plans: Vec<BranchTimelinePlan>,
    ) -> Self {
        Self {
            rows,
            has_durable_rows,
            flush_boundary,
            timeline_plans,
            durable_base_branches: Vec::new(),
        }
    }

    /// Record one branch's membership in the durable-base set. Membership is
    /// the branch's `has_durable_rows` fact from `branch_checkpoint_collection`:
    /// a durably catalogued owned table, NOT merely an owned table (a volatile
    /// snapshot-install L0 has its rows captured into the delta instead).
    pub(crate) fn record_durable_base(&mut self, branch_id: BranchId, has_durable_base: bool) {
        if has_durable_base {
            self.durable_base_branches.push(branch_id);
        }
    }

    /// The durable-base set as the section encoder requires it: strictly
    /// ascending by byte order.
    fn sorted_durable_base_branches(&self) -> Vec<BranchId> {
        let mut members = self.durable_base_branches.clone();
        members.sort_unstable_by_key(|branch| *branch.as_bytes());
        members
    }
}

/// #2863: one branch's checkpoint collection — the snapshot rows, whether the
/// branch holds a DURABLY-backed owned table, and its durable flush boundary.
///
/// The snapshot's self-containment premise is "owned tables are durably
/// manifest-covered, so the delta may skip their rows". A VOLATILE owned table
/// (a snapshot-install L0 — no durable catalog entry) breaks that premise: its
/// rows' only durable home is the snapshot being superseded. So its rows are
/// CAPTURED into the checkpoint (bounded by the watermark), and it contributes
/// to neither `has_durable_rows` nor the flush boundary.
pub(crate) fn branch_checkpoint_collection(
    branch: &BranchLocalState,
    visible_version: CommitVersion,
    table_is_durable: &dyn Fn(&crate::table::TableIdentity) -> bool,
) -> LifecycleResult<(Vec<crate::row::StorageRow>, bool, Option<CommitVersion>)> {
    let mut rows = branch
        .checkpoint_rows(visible_version)
        .map_err(branch_error)?;
    let mut captured_volatile = false;
    for table in branch.owned_levels().iter().flatten() {
        if table_is_durable(table.descriptor().identity()) {
            continue;
        }
        for_each_reader_row(table.reader(), |row| {
            if row.commit_version() <= visible_version {
                rows.push(row.row().clone());
                captured_volatile = true;
            }
        });
    }
    if captured_volatile {
        rows.sort_by_key(crate::table::TableInternalKeyBytes::from_row);
        let keys: Vec<crate::table::TableInternalKeyBytes> = rows
            .iter()
            .map(crate::table::TableInternalKeyBytes::from_row)
            .collect();
        crate::table::validate_strictly_sorted_unique_keys(keys.iter()).map_err(branch_error)?;
    }
    let has_durable_rows = branch
        .owned_levels()
        .iter()
        .flatten()
        .any(|table| table_is_durable(table.descriptor().identity()));
    let flush_boundary = branch_checkpoint_flush_boundary(
        branch.owned_levels(),
        branch.inherited_layers(),
        visible_version,
        table_is_durable,
    );
    Ok((rows, has_durable_rows, flush_boundary))
}

/// #3643: one branch's timeline persist plan, with the index the refs are
/// adopted back into once the checkpoint completes.
#[derive(Clone, Debug)]
pub(crate) struct BranchTimelinePlan {
    pub(crate) branch_id: BranchId,
    pub(crate) index: std::sync::Arc<crate::timeline_index::RetainedCommitTimeline>,
    pub(crate) plan: crate::timeline_index::TimelinePersistPlan,
}

/// W3.1b / #3643: the branch's timeline persist plan — `None` unless its
/// retained index is complete at `visible_version`.
pub(super) fn timeline_plan_for_branch(
    branch: &BranchLocalState,
    visible_version: CommitVersion,
) -> Option<BranchTimelinePlan> {
    let index = branch.retained_timeline();
    let plan = index.persist_plan(visible_version)?;
    Some(BranchTimelinePlan {
        branch_id: branch.branch_id(),
        index: std::sync::Arc::clone(index),
        plan,
    })
}

/// The persisted form of an index entry. #3112 S2c: the wall-clock instant is
/// persisted too, so a reopen restores it instead of reporting every
/// checkpointed commit as undated.
fn snapshot_timeline_entries(
    entries: &[crate::timeline_index::RetainedTimelineEntry],
) -> Vec<crate::format::SnapshotTimelineEntry> {
    entries
        .iter()
        .map(|entry| crate::format::SnapshotTimelineEntry {
            commit_version: entry.commit_version(),
            commit_timestamp: entry.commit_timestamp(),
            committed_at: entry.committed_at(),
        })
        .collect()
}

/// #3643: one segment a checkpoint must publish, with the reference it will
/// have (computed from its encoding before anything is written).
struct TimelineSegmentWrite {
    id: crate::layout::TimelineSegmentId,
    entries: Vec<crate::format::SnapshotTimelineEntry>,
    expected: crate::format::TimelineSegmentRef,
}

/// #3643: a checkpoint's timeline — the kind-5 groups the snapshot records,
/// the segments to publish before it, and what each index adopts once the
/// checkpoint completes.
struct TimelineCheckpoint {
    groups: Vec<crate::format::SnapshotTimelineSegmentGroup>,
    writes: Vec<TimelineSegmentWrite>,
    adoptions: Vec<TimelineAdoption>,
}

struct TimelineAdoption {
    index: std::sync::Arc<crate::timeline_index::RetainedCommitTimeline>,
    revision: u64,
    full: Vec<crate::format::TimelineSegmentRef>,
    tail: Option<crate::format::TimelineSegmentRef>,
}

impl TimelineCheckpoint {
    /// Every reference the snapshot makes (the live set once it completes).
    fn referenced_refs(&self) -> Vec<crate::format::TimelineSegmentRef> {
        self.groups
            .iter()
            .flat_map(|group| group.refs.iter().copied())
            .collect()
    }

    /// Every segment the snapshot references (the live set once it completes).
    fn referenced(&self) -> std::collections::BTreeSet<crate::layout::TimelineSegmentId> {
        self.groups
            .iter()
            .flat_map(|group| group.refs.iter())
            .map(|segment| crate::layout::TimelineSegmentId {
                sealing_snapshot_id: segment.sealing_snapshot_id,
                ordinal: u64::from(segment.ordinal),
            })
            .collect()
    }
}

/// #3643: turn the per-branch plans into segment writes and the snapshot's
/// kind-5 groups. Each new segment is sealed under `snapshot_id` with the next
/// ordinal; its reference comes from its encoding, so the snapshot section
/// (and the payload-cap check) is complete before anything is published.
///
/// Fork dedup: a chunk whose reference matches one the live snapshot already
/// makes, or one this checkpoint already sealed — same version range, entry
/// count and CRC — is re-referenced, not rewritten. Commit versions are database-global, so a matching range names
/// the same commits on every branch, and the CRC pins the one field that can
/// differ (a known versus unknown `committed_at`).
fn prepare_timeline_checkpoint(
    snapshot_id: u64,
    plans: &[BranchTimelinePlan],
    live: &[crate::format::TimelineSegmentRef],
) -> LifecycleResult<TimelineCheckpoint> {
    // Chunks the live snapshot references, plus (as they are sealed) the ones
    // this checkpoint writes, so two branches sharing a chunk share it at once.
    let mut shared: std::collections::HashMap<_, _> = live
        .iter()
        .map(|segment| (timeline_segment_content_key(segment), *segment))
        .collect();
    let mut plans: Vec<&BranchTimelinePlan> = plans.iter().collect();
    plans.sort_by_key(|plan| *plan.branch_id.as_bytes());
    let mut checkpoint = TimelineCheckpoint {
        groups: Vec::with_capacity(plans.len()),
        writes: Vec::new(),
        adoptions: Vec::with_capacity(plans.len()),
    };
    let mut ordinal = 0u32;
    let mut seal = |entries: &[crate::timeline_index::RetainedTimelineEntry],
                    writes: &mut Vec<TimelineSegmentWrite>|
     -> LifecycleResult<crate::format::TimelineSegmentRef> {
        let entries = snapshot_timeline_entries(entries);
        let bytes = crate::format::encode_timeline_segment(&entries).map_err(format_error)?;
        let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
            return Err(LifecycleError::CheckpointPublicationFailed {
                reason: "timeline segment must hold at least one entry",
            });
        };
        let mut crc = [0u8; 4];
        crc.copy_from_slice(&bytes[bytes.len() - 4..]);
        let expected = crate::format::TimelineSegmentRef {
            sealing_snapshot_id: snapshot_id,
            ordinal,
            entry_count: u32::try_from(entries.len()).map_err(|_| {
                LifecycleError::CheckpointPublicationFailed {
                    reason: "timeline segment entry count must fit in u32",
                }
            })?,
            first_version: first.commit_version,
            last_version: last.commit_version,
            crc32: u32::from_le_bytes(crc),
        };
        let key = timeline_segment_content_key(&expected);
        if let Some(existing) = shared.get(&key) {
            return Ok(*existing);
        }
        shared.insert(key, expected);
        writes.push(TimelineSegmentWrite {
            id: crate::layout::TimelineSegmentId {
                sealing_snapshot_id: snapshot_id,
                ordinal: u64::from(ordinal),
            },
            entries,
            expected,
        });
        ordinal = ordinal
            .checked_add(1)
            .ok_or(LifecycleError::CheckpointPublicationFailed {
                reason: "timeline segment ordinal overflow",
            })?;
        Ok(expected)
    };
    for plan in plans {
        let mut full = plan.plan.reused.clone();
        for chunk in &plan.plan.new_chunks {
            full.push(seal(chunk, &mut checkpoint.writes)?);
        }
        let tail = match &plan.plan.tail {
            crate::timeline_index::TimelineTailPlan::None => None,
            crate::timeline_index::TimelineTailPlan::Reuse(tail) => Some(*tail),
            crate::timeline_index::TimelineTailPlan::Write(entries) => {
                Some(seal(entries, &mut checkpoint.writes)?)
            }
        };
        let mut refs = full.clone();
        refs.extend(tail);
        checkpoint
            .groups
            .push(crate::format::SnapshotTimelineSegmentGroup {
                branch_id: plan.branch_id,
                refs,
            });
        checkpoint.adoptions.push(TimelineAdoption {
            index: std::sync::Arc::clone(&plan.index),
            revision: plan.plan.revision,
            full,
            tail,
        });
    }
    Ok(checkpoint)
}

/// #3643: what makes two segments interchangeable — their content, not their
/// name.
fn timeline_segment_content_key(
    segment: &crate::format::TimelineSegmentRef,
) -> (u64, u64, u32, u32) {
    (
        segment.first_version.as_u64(),
        segment.last_version.as_u64(),
        segment.entry_count,
        segment.crc32,
    )
}

/// #3643: publish a checkpoint's new segments, each before the snapshot that
/// references it, checking each lands as exactly the reference prepared.
fn publish_timeline_segments(
    services: &LifecycleDurableLocalServices<'_>,
    timeline: &TimelineCheckpoint,
) -> LifecycleResult<()> {
    for write in &timeline.writes {
        let published = services
            .snapshot()
            .publish_timeline_segment(write.id, &write.entries)
            .map_err(|error| {
                LifecycleError::lower_layer_with(
                    LifecycleLowerLayer::Service,
                    "timeline segment publish failed",
                    error,
                )
            })?;
        if published != write.expected {
            return Err(LifecycleError::CheckpointPublicationFailed {
                reason: "published timeline segment does not match its prepared reference",
            });
        }
    }
    Ok(())
}

/// Multi-branch checkpoint entry point: collect rows from every active
/// branch in the catalog and publish a single snapshot section that
/// covers all of them. Used by the durable maintenance dispatch path so
/// non-seeded branch rows survive restart even when no WAL tail covers
/// them. Rows carry `branch_id` via their `PhysicalKey`; the snapshot
/// section format is branch-agnostic.
pub(crate) fn checkpoint_durable_runtime_with_budget(
    branch_catalog: &crate::lifecycle::LifecycleBranchCatalog,
    services: &LifecycleDurableLocalServices<'_>,
    guard_set: &CommitBranchGuardSet,
    read_visible_version: impl FnOnce() -> CommitVersion,
    request: &LifecycleCheckpointRequest,
    seeded_branch_id: BranchId,
    budget: Option<&StorageBudgetLedger>,
    table_is_durable: &dyn Fn(&crate::table::TableIdentity) -> bool,
) -> LifecycleResult<LifecycleCheckpointOutcome> {
    request.validate()?;
    match checkpoint_structural_deferral(branch_catalog, seeded_branch_id)? {
        Some(CheckpointStructuralDeferral::UnmaterializedInheritedLayers) => {
            return Ok(
                LifecycleCheckpointOutcome::deferred_unmaterialized_inherited_layers(request),
            );
        }
        None => {}
    }
    // The request's `branch_id` is informational — it identifies the
    // branch whose maintenance task triggered the checkpoint. The
    // encoder reads rows from every active branch in the catalog so
    // forked / created branches survive restart through the snapshot
    // path.
    publish_checkpoint(
        services,
        guard_set,
        read_visible_version,
        request,
        budget,
        |visible_version| {
            let active_descriptors = branch_catalog.list_branches(false);
            let mut collection = CheckpointCollection::default();
            for descriptor in &active_descriptors {
                let branch = branch_catalog.branch_state(descriptor.branch_id())?;
                let (mut rows, branch_has_durable, branch_boundary) =
                    branch_checkpoint_collection(branch, visible_version, table_is_durable)?;
                collection.has_durable_rows |= branch_has_durable;
                collection.record_durable_base(descriptor.branch_id(), branch_has_durable);
                if let Some(boundary) = branch_boundary {
                    collection.flush_boundary = Some(
                        collection
                            .flush_boundary
                            .map_or(boundary, |f| f.max(boundary)),
                    );
                }
                collection.rows.append(&mut rows);
                if let Some(plan) = timeline_plan_for_branch(branch, visible_version) {
                    collection.timeline_plans.push(plan);
                }
            }
            Ok(collection)
        },
    )
}

/// TCP4.14: the checkpoint's structural-deferral states — conditions only a
/// state change resolves (materialization, base gain), as opposed to
/// transient waits (quiesce, commit guards). One variant per underlying
/// predicate; consumers map variants to their surface's status/reason.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CheckpointStructuralDeferral {
    /// A branch still carries unmaterialized COW inherited layers — the
    /// fresh-fork window `checkpoint_rows` refuses to serialize (#2798).
    UnmaterializedInheritedLayers,
}

/// TCP4.14: the single authority for checkpoint structural deferrals.
/// Enqueue mirrors execution BY CONSTRUCTION: the growth-policy evaluation,
/// the background executor's guard arms, and the synchronous checkpoint path
/// all consult this one function, and the underlying predicates are private
/// so a new scheduling site cannot consult a divergent subset (#2792 and
/// #2798 were both the fork lifecycle and checkpoint scheduling disagreeing
/// about the same state). The close path's own checkpoint (space-reclamation
/// contract §3.1, slice 7) consults this registry too. The multi-branch
/// durable-base guard that once lived here is gone (§3.2, slice 12): every
/// checkpoint records which branches hold a durable base and recovery decides
/// per branch, so a flushed non-seeded branch no longer defers anything.
pub(crate) fn checkpoint_structural_deferral(
    branch_catalog: &crate::lifecycle::LifecycleBranchCatalog,
    _seeded_branch_id: BranchId,
) -> LifecycleResult<Option<CheckpointStructuralDeferral>> {
    if any_branch_holds_unmaterialized_inherited_layers(branch_catalog)? {
        return Ok(Some(
            CheckpointStructuralDeferral::UnmaterializedInheritedLayers,
        ));
    }
    Ok(None)
}

/// Whether any active branch still carries unmaterialized COW inherited
/// layers — the fresh-fork window. `checkpoint_rows` refuses such a branch,
/// so a checkpoint over the catalog is structurally impossible until the
/// fork materializes or gains its own durable base (#2798). Private:
/// reachable only through [`checkpoint_structural_deferral`].
fn any_branch_holds_unmaterialized_inherited_layers(
    branch_catalog: &crate::lifecycle::LifecycleBranchCatalog,
) -> LifecycleResult<bool> {
    for descriptor in branch_catalog.list_branches(false) {
        if !branch_catalog
            .branch_state(descriptor.branch_id())?
            .inherited_layers()
            .is_empty()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn checkpoint_durable_rows_with_budget(
    services: &LifecycleDurableLocalServices<'_>,
    request: &LifecycleCheckpointRequest,
    visible_version: CommitVersion,
    collection: &CheckpointCollection,
    budget: Option<&StorageBudgetLedger>,
) -> LifecycleResult<LifecycleCheckpointOutcome> {
    request.validate()?;
    publish_checkpoint_rows(services, visible_version, request, budget, collection)
}

fn publish_checkpoint(
    services: &LifecycleDurableLocalServices<'_>,
    guard_set: &CommitBranchGuardSet,
    read_visible_version: impl FnOnce() -> CommitVersion,
    request: &LifecycleCheckpointRequest,
    budget: Option<&StorageBudgetLedger>,
    collect_rows: impl FnOnce(CommitVersion) -> LifecycleResult<CheckpointCollection>,
) -> LifecycleResult<LifecycleCheckpointOutcome> {
    let quiesce = guard_set.try_begin_quiesce().map_err(commit_error)?;
    let visible_version = read_visible_version();
    if visible_version == CommitVersion::ZERO {
        drop(quiesce);
        return Ok(LifecycleCheckpointOutcome::deferred(request));
    }
    // `collect_rows` returns the delta rows, whether any checkpointed branch has durable
    // owned-level rows under the watermark (so an empty delta still advances the snapshot
    // watermark instead of deferring), the snapshot's base floor (the highest durably
    // flushed commit it deltas over, `None` for a self-contained full snapshot), and the
    // per-branch facts the snapshot records.
    let collection = collect_rows(visible_version)?;
    drop(quiesce);
    publish_checkpoint_rows(services, visible_version, request, budget, &collection)
}

fn publish_checkpoint_rows(
    services: &LifecycleDurableLocalServices<'_>,
    visible_version: CommitVersion,
    request: &LifecycleCheckpointRequest,
    budget: Option<&StorageBudgetLedger>,
    collection: &CheckpointCollection,
) -> LifecycleResult<LifecycleCheckpointOutcome> {
    let rows = collection.rows.as_slice();
    let flush_boundary = collection.flush_boundary;
    // The checkpoint snapshot is a bounded delta (active + frozen rows). An empty
    // delta does NOT mean "nothing to checkpoint": when the branch has durable
    // owned-level rows, the snapshot watermark must still advance to
    // `visible_version` so WAL truncation can proceed and recovery replays the WAL
    // only after the durable point (otherwise pruned/flushed commits get replayed).
    // Defer only when there is genuinely nothing under the watermark — no delta and
    // no durable owned rows.
    if visible_version == CommitVersion::ZERO || (rows.is_empty() && !collection.has_durable_rows) {
        return Ok(LifecycleCheckpointOutcome::deferred(request));
    }
    let row_count =
        u64::try_from(rows.len()).map_err(|_| LifecycleError::CheckpointPublicationFailed {
            reason: "checkpoint row count must fit in u64",
        })?;
    let live_snapshot_id =
        validate_snapshot_id_advances(services.manifest(), request.snapshot_id())?;
    let mut sections = Vec::with_capacity(3 + request.extra_sections().len());
    sections.push(encode_checkpoint_row_section(rows).map_err(format_error)?);
    // #3643: the retained timeline, as references to sealed segment objects
    // (only branches whose index was provably complete at the watermark). The
    // references are bounded, so the timeline never pushes a checkpoint over
    // the payload cap; the segments publish below, before the snapshot.
    let timeline = prepare_timeline_checkpoint(
        request.snapshot_id(),
        &collection.timeline_plans,
        &services.timeline_segment_refs_of(live_snapshot_id),
    )?;
    if !timeline.groups.is_empty() {
        sections.push(
            crate::format::encode_snapshot_timeline_segments_section(&timeline.groups)
                .map_err(format_error)?,
        );
    }
    // Space-reclamation contract §3.2: the durable-base branch set, written on
    // EVERY checkpoint (an empty set is a fact; only an absent section means
    // "unknown", which is what pre-extension snapshots say).
    sections.push(
        crate::format::encode_snapshot_flushed_branches_section(
            &collection.sorted_durable_base_branches(),
        )
        .map_err(format_error)?,
    );
    sections.extend(request.extra_sections().iter().cloned());
    // Measure the delta against the snapshot payload cap BEFORE publishing:
    // the container encoder refuses a larger payload as a hard format error,
    // which would fail this checkpoint and freeze the snapshot watermark (and
    // with it WAL reclaim). A too-large delta defers instead; the runtime
    // flushes the memtables and retries with a bounded tail (§3.3).
    let delta_payload_bytes = sections
        .iter()
        .map(|section| section.payload().len())
        .fold(0usize, usize::saturating_add);
    if checkpoint_delta_cap_decision(delta_payload_bytes, request.delta_cap_bytes())
        == DeltaCapDecision::MustFlushFirst
    {
        return Ok(LifecycleCheckpointOutcome::deferred_delta_exceeds_cap(
            request,
            u64::try_from(delta_payload_bytes).unwrap_or(u64::MAX),
        ));
    }
    require_checkpoint_artifact_budget(budget, request, &sections)?;
    publish_timeline_segments(services, &timeline)?;
    let active_wal_segment = services.wal().active_segment_id();
    let service_request = CheckpointRequest::new(
        *services.assembly_facts().database_id(),
        services.assembly_facts().codec_id().to_owned(),
        active_wal_segment,
        request.snapshot_id(),
        visible_version,
        request.created_at(),
        sections,
    )
    .with_flushed_through_base(flush_boundary);
    let mut outcome = match services.checkpoint().checkpoint(service_request) {
        Ok(write) => {
            perf_trace::record_lifecycle_checkpoint_execution();
            // #3643: the snapshot is live — its segments are what the prune
            // spares, and each index may now re-reference what it sealed.
            services.set_live_timeline_segments(request.snapshot_id(), timeline.referenced_refs());
            // #3671: the final manifest publish completed, directory sync
            // included, so the visible manifest is the durable one. A failed
            // read here only costs the next reclaim a confirming re-publish.
            if let Ok(Some(manifest)) = services.manifest().load_current() {
                services.manifest_gate().record_confirmed(manifest);
            }
            for adoption in &timeline.adoptions {
                adoption
                    .index
                    .adopt_segments(adoption.revision, &adoption.full, adoption.tail);
            }
            LifecycleCheckpointOutcome::completed(request, visible_version, row_count, &write)
        }
        Err(CheckpointServiceError::OrphanSnapshot { snapshot, .. }) => {
            return LifecycleCheckpointOutcome::partial(
                request,
                LifecycleCheckpointStatus::SnapshotPublishedManifestNotUpdated,
                visible_version,
                row_count,
                &snapshot,
                "checkpoint snapshot published before manifest update failed",
            );
        }
        Err(CheckpointServiceError::FinalManifestUncertain { snapshot, .. }) => {
            return LifecycleCheckpointOutcome::partial(
                request,
                LifecycleCheckpointStatus::SnapshotVisibilityUncertain,
                visible_version,
                row_count,
                &snapshot,
                "checkpoint final manifest visibility is uncertain",
            );
        }
        Err(error) => return Err(checkpoint_error(error)),
    };

    outcome = run_checkpoint_follow_ups(services, visible_version, request, outcome)?;

    Ok(outcome)
}

fn require_checkpoint_artifact_budget(
    budget: Option<&StorageBudgetLedger>,
    request: &LifecycleCheckpointRequest,
    sections: &[SnapshotSection],
) -> LifecycleResult<()> {
    if request.is_retention_critical() {
        return Ok(());
    }
    let Some(budget) = budget else {
        return Ok(());
    };
    let bytes = sections.iter().try_fold(0_u64, |sum, section| {
        let payload_len = u64::try_from(section.payload().len()).map_err(|_| {
            LifecycleError::CheckpointPublicationFailed {
                reason: "checkpoint section length must fit in u64",
            }
        })?;
        sum.checked_add(payload_len)
            .and_then(|sum| sum.checked_add(1))
            .ok_or(LifecycleError::CheckpointPublicationFailed {
                reason: "checkpoint artifact size overflowed",
            })
    })?;
    require_generated_artifact_budget(budget, bytes, "checkpoint artifact exceeds storage budget")
}

fn run_checkpoint_follow_ups(
    services: &LifecycleDurableLocalServices<'_>,
    visible_version: CommitVersion,
    request: &LifecycleCheckpointRequest,
    mut outcome: LifecycleCheckpointOutcome,
) -> LifecycleResult<LifecycleCheckpointOutcome> {
    if request.persist_flush_watermark_after_checkpoint() {
        let Ok(flush) = persist_flush_watermark(
            services.manifest(),
            visible_version,
            visible_version,
            &LifecycleFlushWatermarkProof::CheckpointCovered {
                snapshot_watermark: visible_version,
            },
        ) else {
            return outcome.with_follow_up_failure(
                LifecycleCheckpointStatus::FlushWatermarkFailed,
                "checkpoint flush watermark persistence failed",
            );
        };
        outcome = outcome.with_flush_watermark(flush);
    }
    if request.truncate_wal_after_checkpoint() {
        let Ok(truncation) = truncate_wal(
            services.wal(),
            WalRetentionProof::snapshot_watermark(visible_version),
        ) else {
            return outcome.with_follow_up_health_debt("checkpoint WAL truncation failed");
        };
        outcome = outcome.with_wal_truncation(truncation);
    }
    Ok(outcome)
}

pub(crate) fn persist_flush_watermark(
    manifest: &DatabaseManifestService<'_>,
    visible_version: CommitVersion,
    candidate: CommitVersion,
    proof: &LifecycleFlushWatermarkProof,
) -> LifecycleResult<LifecycleFlushWatermarkOutcome> {
    persist_flush_watermark_inner(manifest, visible_version, candidate, proof, None)
}

pub(crate) fn persist_flush_watermark_with_table_manifest_proof(
    manifest: &DatabaseManifestService<'_>,
    visible_version: CommitVersion,
    candidate: CommitVersion,
    proof: &LifecycleFlushWatermarkProof,
    manifest_epoch: u64,
    recovery_health_epoch: u64,
    required_branch_epochs: &[(BranchId, u64)],
) -> LifecycleResult<LifecycleFlushWatermarkOutcome> {
    persist_flush_watermark_inner(
        manifest,
        visible_version,
        candidate,
        proof,
        Some((
            manifest_epoch,
            recovery_health_epoch,
            required_branch_epochs,
        )),
    )
}

fn persist_flush_watermark_inner(
    manifest: &DatabaseManifestService<'_>,
    visible_version: CommitVersion,
    candidate: CommitVersion,
    proof: &LifecycleFlushWatermarkProof,
    table_manifest_context: Option<TableManifestFlushContext<'_>>,
) -> LifecycleResult<LifecycleFlushWatermarkOutcome> {
    validate_flush_watermark_input(candidate, proof)?;
    if candidate > visible_version {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "flush watermark candidate exceeds visible version",
        });
    }
    let current = manifest.load_required().map_err(manifest_error)?;
    if candidate_already_persisted(candidate, current.flushed_through_commit_id()) {
        return Ok(LifecycleFlushWatermarkOutcome::already_persisted(candidate));
    }
    validate_flush_watermark_proof(candidate, proof, &current, table_manifest_context)?;
    manifest
        .persist_flush_watermark(candidate)
        .map_err(manifest_error)?;
    Ok(LifecycleFlushWatermarkOutcome::persisted(candidate))
}

fn candidate_already_persisted(candidate: CommitVersion, persisted: Option<CommitVersion>) -> bool {
    // AT OR BELOW the persisted watermark = already covered: a concurrent
    // checkpoint follow-up or a later candidate advanced the watermark past
    // this task's goal while it was queued. Coverage is monotone, so the
    // subsumed candidate is a no-op success — erroring here recorded a task
    // FAILURE for work that is already done (background_scale flake).
    persisted.is_some_and(|persisted| candidate <= persisted)
}

fn validate_flush_watermark_proof(
    candidate: CommitVersion,
    proof: &LifecycleFlushWatermarkProof,
    current: &crate::format::DatabaseManifest,
    table_manifest_context: Option<TableManifestFlushContext<'_>>,
) -> LifecycleResult<()> {
    match proof {
        LifecycleFlushWatermarkProof::CheckpointCovered { snapshot_watermark } => {
            validate_checkpoint_flush_watermark(candidate, *snapshot_watermark, current)?;
        }
        LifecycleFlushWatermarkProof::TableManifestCovered(proof) => {
            validate_table_manifest_flush_watermark(
                candidate,
                proof,
                current,
                table_manifest_context,
            )?;
        }
        LifecycleFlushWatermarkProof::Combined {
            checkpoint,
            table_manifest,
        } => {
            validate_combined_flush_watermark(
                candidate,
                *checkpoint,
                table_manifest,
                current,
                table_manifest_context,
            )?;
        }
        LifecycleFlushWatermarkProof::AlreadyPersisted => {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "flush watermark candidate is not already persisted",
            });
        }
        LifecycleFlushWatermarkProof::TableObjectsOnly { .. } => {
            return Err(LifecycleError::WalRetentionProofIncomplete {
                reason: "table object flush facts are not a recovery proof for flush watermark",
            });
        }
    }
    Ok(())
}

fn validate_checkpoint_flush_watermark(
    candidate: CommitVersion,
    snapshot_watermark: CommitVersion,
    current: &crate::format::DatabaseManifest,
) -> LifecycleResult<()> {
    if candidate > snapshot_watermark {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "flush watermark candidate exceeds checkpoint proof",
        });
    }
    if current
        .snapshot_watermark()
        .is_none_or(|snapshot| candidate.as_u64() > snapshot)
    {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "flush watermark candidate exceeds durable checkpoint facts",
        });
    }
    Ok(())
}

fn validate_table_manifest_flush_watermark(
    candidate: CommitVersion,
    proof: &LifecycleTableManifestFlushCoverageProof,
    current: &crate::format::DatabaseManifest,
    table_manifest_context: Option<TableManifestFlushContext<'_>>,
) -> LifecycleResult<()> {
    proof.validate_for_candidate(candidate)?;
    let retention_watermark = wal_retention_watermark(
        current.snapshot_watermark().map(CommitVersion::new),
        current.flushed_through_commit_id(),
    )
    .unwrap_or(CommitVersion::ZERO);
    let (manifest_epoch, recovery_health_epoch, branch_epochs) =
        unpack_table_manifest_context(table_manifest_context);
    validate_table_manifest_proof_extending_retention_watermark(
        proof,
        retention_watermark,
        manifest_epoch,
        recovery_health_epoch,
        branch_epochs,
    )
}

fn validate_combined_flush_watermark(
    candidate: CommitVersion,
    checkpoint: CommitVersion,
    table_manifest: &LifecycleTableManifestFlushCoverageProof,
    current: &crate::format::DatabaseManifest,
    table_manifest_context: Option<TableManifestFlushContext<'_>>,
) -> LifecycleResult<()> {
    if candidate <= checkpoint {
        return validate_checkpoint_flush_watermark(candidate, checkpoint, current);
    }
    if checkpoint == CommitVersion::ZERO {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "table manifest flush proof requires a nonzero checkpoint lower bound",
        });
    }
    if current
        .snapshot_watermark()
        .is_none_or(|snapshot| checkpoint.as_u64() > snapshot)
    {
        return Err(LifecycleError::WalRetentionProofIncomplete {
            reason: "checkpoint lower bound exceeds durable checkpoint facts",
        });
    }
    let retention_watermark = wal_retention_watermark(
        current.snapshot_watermark().map(CommitVersion::new),
        current.flushed_through_commit_id(),
    )
    .unwrap_or(CommitVersion::ZERO);
    let table_manifest_lower_bound = checkpoint.max(retention_watermark);
    let (manifest_epoch, recovery_health_epoch, branch_epochs) =
        unpack_table_manifest_context(table_manifest_context);
    table_manifest.validate_for_candidate(candidate)?;
    validate_table_manifest_proof_extending_retention_watermark(
        table_manifest,
        table_manifest_lower_bound,
        manifest_epoch,
        recovery_health_epoch,
        branch_epochs,
    )
}

fn unpack_table_manifest_context(
    context: Option<TableManifestFlushContext<'_>>,
) -> (Option<u64>, Option<u64>, &[(BranchId, u64)]) {
    context.map_or((None, None, &[][..]), |(manifest, health, branches)| {
        (Some(manifest), Some(health), branches)
    })
}

pub(crate) fn truncate_wal(
    wal: &WalService<'_>,
    proof: WalRetentionProof,
) -> LifecycleResult<LifecycleWalTruncationOutcome> {
    let proof = validate_wal_retention_proof(proof)?;
    let report = wal.delete_covered_segments(proof).map_err(wal_error)?;
    perf_trace::record_lifecycle_wal_truncation_report(
        report.deleted_segments().len(),
        report.protected_segments().len(),
        report.failed_segments().len(),
    );
    LifecycleWalTruncationOutcome::completed(proof, &report)
}

pub(crate) fn checkpoint_request_from_maintenance_task(
    task: &MaintenanceTask,
    branch_id: BranchId,
    manifest: &DatabaseManifestService<'_>,
    created_at: Timestamp,
) -> LifecycleResult<LifecycleCheckpointRequest> {
    checkpoint_request_from_maintenance_task_with_snapshot_id(
        task, branch_id, manifest, created_at, None,
    )
}

pub(crate) fn checkpoint_request_from_maintenance_task_with_snapshot_id(
    task: &MaintenanceTask,
    branch_id: BranchId,
    manifest: &DatabaseManifestService<'_>,
    created_at: Timestamp,
    allocated_snapshot_id: Option<u64>,
) -> LifecycleResult<LifecycleCheckpointRequest> {
    if task.kind() != MaintenanceTaskKind::Checkpoint {
        return Err(LifecycleError::MaintenanceTaskFailed {
            reason: "maintenance task kind is not checkpoint",
        });
    }
    if !matches!(
        task.scope(),
        MaintenanceTaskScope::Checkpoint | MaintenanceTaskScope::Global
    ) {
        return Err(LifecycleError::MaintenanceTaskFailed {
            reason: "checkpoint task must target checkpoint scope",
        });
    }
    let current = manifest.load_required().map_err(manifest_error)?;
    let options = task.checkpoint_options();
    let snapshot_id = if let Some(snapshot_id) =
        options.and_then(super::maintenance::MaintenanceCheckpointOptions::snapshot_id)
    {
        snapshot_id
    } else if let Some(snapshot_id) = allocated_snapshot_id {
        snapshot_id
    } else {
        current.snapshot_id().unwrap_or(0).checked_add(1).ok_or(
            LifecycleError::CheckpointPublicationFailed {
                reason: "checkpoint snapshot id overflow",
            },
        )?
    };
    let mut request = LifecycleCheckpointRequest::new(branch_id, snapshot_id, created_at)?;
    if options.is_some_and(
        super::maintenance::MaintenanceCheckpointOptions::truncate_wal_after_checkpoint,
    ) {
        request = request.with_wal_truncation_after_checkpoint(true);
    }
    if options.is_some_and(super::maintenance::MaintenanceCheckpointOptions::is_retention_critical)
    {
        request = request.with_retention_critical(true);
    }
    Ok(request)
}

pub(crate) fn wal_truncation_request_from_maintenance_task(
    task: &MaintenanceTask,
    manifest: &crate::lifecycle::retention::ConfirmedManifest,
) -> LifecycleResult<Option<WalRetentionProof>> {
    if task.kind() != MaintenanceTaskKind::WalTruncation {
        return Err(LifecycleError::MaintenanceTaskFailed {
            reason: "maintenance task kind is not WAL truncation",
        });
    }
    if task.scope() != MaintenanceTaskScope::Wal {
        return Err(LifecycleError::MaintenanceTaskFailed {
            reason: "WAL truncation task must target WAL scope",
        });
    }
    // #3671: truncate only behind a manifest confirmed durable. Behind an
    // unconfirmed one, a crash may restore the previous manifest, whose
    // recovery replays WAL this watermark would have released.
    let crate::lifecycle::retention::ConfirmedManifest::Confirmed(Some(current)) = manifest else {
        return Ok(None);
    };
    let snapshot = current.snapshot_watermark().map(CommitVersion::new);
    let flush = current.flushed_through_commit_id();
    let proof = match (snapshot, flush) {
        (Some(snapshot), Some(flush)) if flush >= snapshot => {
            WalRetentionProof::flush_watermark(flush)
        }
        (Some(snapshot), _) => WalRetentionProof::snapshot_watermark(snapshot),
        (None, Some(flush)) => WalRetentionProof::flush_watermark(flush),
        (None, None) => return Ok(None),
    };
    Ok(Some(validate_wal_retention_proof(proof)?))
}

/// The first snapshot id a reopened runtime allocates (#3612): one past the
/// attested id AND one past any snapshot object already on disk. A crash
/// between a snapshot publish and its manifest re-point leaves an orphan at
/// attested+1 — exactly the id the old `attested+1` seed handed the next
/// checkpoint, whose create-only publish then collided until the open-time
/// reconcile removed the orphan. `None` on overflow.
pub(crate) const fn next_checkpoint_snapshot_id_after_open(
    attested: Option<u64>,
    highest_listed: Option<u64>,
) -> Option<u64> {
    let attested = match attested {
        Some(id) => id,
        None => 0,
    };
    let listed = match highest_listed {
        Some(id) => id,
        None => 0,
    };
    let floor = if attested >= listed { attested } else { listed };
    floor.checked_add(1)
}

fn validate_snapshot_id_advances(
    manifest: &DatabaseManifestService<'_>,
    snapshot_id: u64,
) -> LifecycleResult<Option<u64>> {
    let current = manifest
        .load_required()
        .map_err(manifest_error)?
        .snapshot_id();
    if current.is_some_and(|current| snapshot_id <= current) {
        return Err(LifecycleError::CheckpointPublicationFailed {
            reason: "checkpoint snapshot id must advance",
        });
    }
    Ok(current)
}

fn checkpoint_error(error: CheckpointServiceError) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::Service,
        "checkpoint service failed",
        error,
    )
}

fn manifest_error(error: ManifestServiceError) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::Service,
        "database manifest service failed",
        error,
    )
}

fn wal_error(error: WalServiceError) -> LifecycleError {
    LifecycleError::lower_layer_with(LifecycleLowerLayer::Service, "WAL service failed", error)
}

fn branch_error(error: impl std::error::Error + Send + Sync + 'static) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::BranchRuntime,
        "branch runtime failed",
        error,
    )
}

fn commit_error(error: impl std::error::Error + Send + Sync + 'static) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::CommitRuntime,
        "commit runtime failed",
        error,
    )
}

fn format_error(error: impl std::error::Error + Send + Sync + 'static) -> LifecycleError {
    LifecycleError::lower_layer_with(LifecycleLowerLayer::Format, "format failed", error)
}

#[cfg(test)]
mod ranges_cover_interval_tests {
    use super::ranges_cover_interval;

    // Sweep over inclusive (min, max) commit-version ranges, ascending by min, covering [lo, hi].
    #[test]
    fn contiguous_single_range_covers() {
        assert!(ranges_cover_interval(&[(1, 9)], 1, 9));
        assert!(ranges_cover_interval(&[(1, 9)], 4, 6));
    }

    #[test]
    fn adjacent_and_overlapping_ranges_cover() {
        // Adjacent: [1,3] then [4,9] leaves no gap.
        assert!(ranges_cover_interval(&[(1, 3), (4, 9)], 1, 9));
        // Overlapping: [1,5] and [4,9].
        assert!(ranges_cover_interval(&[(1, 5), (4, 9)], 1, 9));
    }

    #[test]
    fn inter_table_gap_is_rejected() {
        // The reviewer's scenario: {1,2,3} and {7,8,9}, want [1,9] — versions 4..6 uncovered.
        assert!(!ranges_cover_interval(&[(1, 3), (7, 9)], 1, 9));
    }

    #[test]
    fn short_of_candidate_is_rejected() {
        // Covers up to 8 but not 9.
        assert!(!ranges_cover_interval(&[(1, 8)], 1, 9));
        // A range starting above the interval leaves the front uncovered.
        assert!(!ranges_cover_interval(&[(3, 9)], 1, 9));
    }

    #[test]
    fn empty_ranges_reject_a_nonempty_interval() {
        assert!(!ranges_cover_interval(&[], 1, 9));
    }

    #[test]
    fn ranges_entirely_before_the_interval_do_not_contribute() {
        // [1,2] is below [5,9]; only [5,9] covers it.
        assert!(ranges_cover_interval(&[(1, 2), (5, 9)], 5, 9));
        // ...and without the covering range it is rejected.
        assert!(!ranges_cover_interval(&[(1, 2)], 5, 9));
    }

    #[test]
    fn saturating_top_range_covers() {
        // A range reaching u64::MAX covers any candidate at or below it without overflow.
        assert!(ranges_cover_interval(&[(1, u64::MAX)], 1, u64::MAX));
    }
}

#[cfg(test)]
mod timeline_checkpoint_tests {
    use super::{prepare_timeline_checkpoint, BranchTimelinePlan};
    use crate::format::{TimelineSegmentRef, TIMELINE_CHUNK_ENTRIES};
    use crate::layout::TimelineSegmentId;
    use crate::timeline_index::{RetainedCommitTimeline, TimelineTailPlan};
    use strata_core::{BranchId, CommitVersion, Timestamp};

    fn plan_for(byte: u8, first_version: u64, count: u64) -> BranchTimelinePlan {
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        for version in first_version..first_version + count {
            index.observe(CommitVersion::new(version), Timestamp::from_micros(version));
        }
        let plan = index
            .persist_plan(CommitVersion::new(first_version + count))
            .expect("complete");
        BranchTimelinePlan {
            branch_id: BranchId::from_bytes([byte; BranchId::BYTE_LEN]),
            index,
            plan,
        }
    }

    /// #3643: groups come out ascending by branch id whatever the collection
    /// order; every new segment is sealed under the checkpoint's snapshot id
    /// with the next ordinal; re-used refs are referenced, not rewritten; and
    /// each group's refs are its full chunks then its tail.
    #[test]
    fn prepare_timeline_checkpoint_seals_in_branch_order_and_reuses_durable_refs() {
        let chunk = TIMELINE_CHUNK_ENTRIES as u64;
        let mut reusing = plan_for(0x02, 1, 3);
        let reused_tail = TimelineSegmentRef {
            sealing_snapshot_id: 4,
            ordinal: 9,
            entry_count: 3,
            first_version: CommitVersion::new(1),
            last_version: CommitVersion::new(3),
            crc32: 0xabcd,
        };
        reusing.plan.tail = TimelineTailPlan::Reuse(reused_tail);
        let sealing = plan_for(0x01, 100, chunk + 2);
        let empty = plan_for(0x03, 1, 0);

        let prepared =
            prepare_timeline_checkpoint(7, &[reusing, sealing, empty], &[]).expect("prepare");

        let branches: Vec<u8> = prepared
            .groups
            .iter()
            .map(|group| group.branch_id.as_bytes()[0])
            .collect();
        assert_eq!(branches, vec![0x01, 0x02, 0x03]);
        // Branch 0x01: one sealed chunk and a tail, both new.
        let sealed = &prepared.groups[0].refs;
        assert_eq!(sealed.len(), 2);
        assert_eq!(
            (
                sealed[0].sealing_snapshot_id,
                sealed[0].ordinal,
                sealed[0].entry_count
            ),
            (
                7,
                0,
                u32::try_from(TIMELINE_CHUNK_ENTRIES).expect("chunk fits u32")
            )
        );
        assert_eq!(sealed[0].first_version, CommitVersion::new(100));
        assert_eq!(sealed[0].last_version, CommitVersion::new(99 + chunk));
        assert_eq!(
            (
                sealed[1].sealing_snapshot_id,
                sealed[1].ordinal,
                sealed[1].entry_count
            ),
            (7, 1, 2)
        );
        // Branch 0x02 re-uses its tail; branch 0x03 is complete and empty.
        assert_eq!(prepared.groups[1].refs, vec![reused_tail]);
        assert!(prepared.groups[2].refs.is_empty());
        // Only the two new segments are written, each exactly as referenced.
        assert_eq!(prepared.writes.len(), 2);
        for (write, expected) in prepared.writes.iter().zip(sealed.iter()) {
            assert_eq!(write.expected, *expected);
            assert_eq!(write.entries.len(), expected.entry_count as usize);
        }
        assert_eq!(
            prepared.referenced(),
            [
                TimelineSegmentId {
                    sealing_snapshot_id: 4,
                    ordinal: 9
                },
                TimelineSegmentId {
                    sealing_snapshot_id: 7,
                    ordinal: 0
                },
                TimelineSegmentId {
                    sealing_snapshot_id: 7,
                    ordinal: 1
                },
            ]
            .into_iter()
            .collect()
        );
        // Adoption: the full chunk as sealed, the tail separately.
        let adoption = &prepared.adoptions[0];
        assert_eq!(adoption.full, vec![sealed[0]]);
        assert_eq!(adoption.tail, Some(sealed[1]));
        assert_eq!(prepared.adoptions[1].tail, Some(reused_tail));
        assert_eq!(prepared.adoptions[2].tail, None);
    }

    /// #3643 fork dedup: a chunk matching a live reference, or one sealed
    /// earlier in the same checkpoint, is re-referenced and not rewritten; a
    /// same-range chunk with different content (its CRC differs) is sealed.
    #[test]
    fn prepare_timeline_checkpoint_dedups_chunks_by_content() {
        let chunk = TIMELINE_CHUNK_ENTRIES as u64;
        let first =
            prepare_timeline_checkpoint(7, &[plan_for(0x01, 1, chunk + 2)], &[]).expect("prepare");
        let sealed_chunk = first.groups[0].refs[0];

        // A later checkpoint's sibling with the same first chunk re-uses it.
        let second =
            prepare_timeline_checkpoint(8, &[plan_for(0x02, 1, chunk + 5)], &[sealed_chunk])
                .expect("prepare");
        assert_eq!(second.groups[0].refs[0], sealed_chunk);
        assert_eq!(second.writes.len(), 1, "only the tail is written");
        assert_eq!(second.writes[0].expected.ordinal, 0);

        // Two branches with the same history in one checkpoint share every
        // segment, including the tail.
        let twins = prepare_timeline_checkpoint(
            9,
            &[plan_for(0x03, 1, chunk + 2), plan_for(0x04, 1, chunk + 2)],
            &[],
        )
        .expect("prepare");
        assert_eq!(twins.writes.len(), 2);
        assert_eq!(twins.groups[0].refs, twins.groups[1].refs);

        // Same versions, different content (timestamps): not shared.
        let mut other = plan_for(0x05, 1, chunk + 2);
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        for version in 1..=chunk + 2 {
            index.observe(
                CommitVersion::new(version),
                Timestamp::from_micros(version + 1),
            );
        }
        other.plan = index
            .persist_plan(CommitVersion::new(chunk + 2))
            .expect("plan");
        other.index = index;
        let distinct = prepare_timeline_checkpoint(10, &[other], &[sealed_chunk]).expect("prepare");
        assert_ne!(distinct.groups[0].refs[0], sealed_chunk);
        assert_eq!(distinct.writes.len(), 2);
    }
}
