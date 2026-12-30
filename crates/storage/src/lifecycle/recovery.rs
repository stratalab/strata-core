//! Durable-local recovery orchestration.

use std::collections::BTreeSet;

use super::checkpoint::branch_durable_ranges_cover_interval;
#[cfg(debug_assertions)]
use super::checkpoint::branch_durable_rows_cover_interval;
use super::checkpoint::coverage_lower_bound_above_floor;
use super::{
    preflight_table_manifest_with_checkpoint, require_generated_artifact_budget,
    LifecycleDurableLocalShell, LifecycleError, LifecycleLowerLayer, LifecycleResult,
    LifecycleTableManifestRecoveryOutcome, LifecycleTableManifestRecoveryStage,
    RecoveryDegradationClass, RecoveryFault, RecoveryFaultKind, RecoveryHealth, RecoveryStrictness,
    StorageBudgetLedger, StorageOpenPlan,
};
use crate::branch::state::snapshot::{
    install_snapshot_rows_into_branches, BranchSnapshotInstallOutcome, BranchSnapshotInstallRequest,
};
use crate::branch::state::BranchLocalState;
use crate::format::{
    decode_snapshot_flushed_branches_payload, decode_snapshot_row_payload,
    decode_snapshot_timeline_payload, decode_snapshot_timeline_segments_payload,
    encode_snapshot_row_section, FormatError, SnapshotContainer, SnapshotSection,
    SnapshotTimelineSegmentGroup, SNAPSHOT_FLUSHED_BRANCHES_SECTION_KIND,
    SNAPSHOT_ROW_SECTION_KIND, SNAPSHOT_TIMELINE_SECTION_KIND,
    SNAPSHOT_TIMELINE_SECTION_KIND_LEGACY, SNAPSHOT_TIMELINE_SEGMENTS_SECTION_KIND,
};
use crate::object::ObjectName;
use crate::row::StorageRow;
use crate::service::{
    QuarantineServiceError, SnapshotServiceError, WalRepair, WalServiceError, WalTruncation,
};
use crate::table::{ImmutableTableReader, TableCursor, TableIdentity, TableRow};
use strata_core::{BranchId, CommitVersion, Timestamp};

#[derive(Debug)]
pub(crate) struct LifecycleRecoveryRuntime<'shell, 'backend, S> {
    shell: &'shell mut LifecycleDurableLocalShell<'backend, S>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleRecoveryRequest {
    strictness: RecoveryStrictness,
    max_faults: usize,
    max_snapshot_sections: usize,
    checkpoint_identity_seed: TableIdentity,
    table_object_references: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleRecoveryOutcome {
    health: RecoveryHealth,
    checkpoint: LifecycleRecoveredCheckpoint,
    wal: LifecycleRecoveredWal,
    quarantine: LifecycleRecoveredQuarantine,
    tables: LifecycleRecoveredTables,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleRecoveredCheckpoint {
    snapshot_id: Option<u64>,
    trusted_watermark: Option<CommitVersion>,
    section_count: usize,
    row_count: usize,
    install_outcome: Option<BranchSnapshotInstallOutcome>,
    // Checkpoint rows whose `branch_id` does not match the shell's seeded
    // branch. They are decoded here but installed post-catalog-build by
    // `bootstrap::install_non_seeded_checkpoint_rows`, which routes each
    // row to its catalog slot. Empty for single-branch checkpoints and
    // any catalog where the seeded branch is the only one with checkpoint
    // coverage.
    non_seeded_rows: Vec<StorageRow>,
    // W3.1b: every branch's retained-timeline group from the snapshot's
    // timeline section (validated ≤ watermark at decode). The seeded branch
    // is seeded during `recover_checkpoint`; the rest are seeded post-
    // catalog-build alongside the non-seeded row install.
    timeline_groups: Vec<crate::format::SnapshotTimelineBranchGroup>,
    // #3643: the snapshot's segment references per branch (kind 5), for the
    // groups above that were loaded from segments. Seeded into each index
    // after its entries so the next checkpoint re-references them.
    timeline_segment_groups: Vec<SnapshotTimelineSegmentGroup>,
    // Space-reclamation contract §3.2 (slice 11): the branches the snapshot
    // recorded as holding a durable table-manifest base when it was written.
    // `None` when the snapshot predates the section (membership unknown, the
    // pre-extension structural guard stays in force); `Some` is authoritative,
    // and an empty set means the snapshot contains every branch in full.
    durable_base_branches: Option<Vec<BranchId>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleRecoveredWal {
    replay_start: CommitVersion,
    /// #2567 S3a: the contiguity fence when recovering past a lost
    /// table-manifest base — bootstrap replays only records at or below it.
    /// `None` replays the whole tail. The records themselves are STREAMED,
    /// never carried here (the whole-tail `Vec` was #3319's transient).
    replay_ceiling: Option<CommitVersion>,
    record_count: usize,
    truncation: Option<WalTruncation>,
    repair: Option<WalRepair>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleRecoveredQuarantine {
    object: Option<ObjectName>,
    present: bool,
    byte_count: u64,
    entry_count: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LifecycleRecoveredTables {
    validated_count: usize,
    table_manifest: LifecycleTableManifestRecoveryOutcome,
}

impl<'shell, 'backend, S> LifecycleRecoveryRuntime<'shell, 'backend, S> {
    pub(crate) fn new(shell: &'shell mut LifecycleDurableLocalShell<'backend, S>) -> Self {
        Self { shell }
    }

    pub(crate) fn recover(
        &mut self,
        request: &LifecycleRecoveryRequest,
    ) -> LifecycleResult<LifecycleRecoveryOutcome> {
        self.shell.admit_recovery_step()?;
        request.validate_against_plan(self.shell.open_plan())?;

        let mut faults = Vec::new();
        let (checkpoint, recovered_branch) = self.recover_checkpoint(request, &mut faults)?;
        let quarantine = self.recover_quarantine(request, &mut faults)?;
        let (tables, table_manifest_stage) = self.recover_tables(request, &mut faults)?;
        let trusted_flush_watermark = validate_flush_watermark_is_recoverable(
            self.shell.assembly_facts().manifest_flush_watermark(),
            &checkpoint,
            &tables,
            table_manifest_stage
                .as_ref()
                .map(LifecycleTableManifestRecoveryStage::staged_branch),
            request.strictness(),
            &mut faults,
            request.max_faults(),
        )?;
        // A delta checkpoint records the durable table-manifest base floor it sits on
        // (`flushed_through_commit_id`). The snapshot is an orphaned delta — needing a base
        // that is now missing — when the recorded base floor sits strictly below the snapshot
        // watermark (rows above the floor are in the snapshot; the base below it is gone), or
        // when the snapshot carries no rows of its own (everything was flushed into the base).
        // A self-contained full snapshot (watermark == floor, with its own rows) needs no base
        // and is left alone. Trusting an orphaned delta's watermark would install a
        // non-contiguous gap, so recover only the WAL-contiguous prefix instead (empty when the
        // base is unrecoverable).
        //
        // This detector is the SEEDED branch's: `table_manifest_stage` is its staged
        // manifest. Non-seeded branches are decided per branch in bootstrap
        // (space-reclamation contract §3.2, slice 12): a recorded branch whose
        // manifest is gone is an orphaned delta — its snapshot rows are discarded
        // and only its WAL-contiguous prefix from the first version is replayed
        // (`branch_recovery_disposition`, `replay_wal_into_catalog`).
        let seeded_branch_id = self.shell.branch_state().branch_id();
        let orphaned_delta = seeded_branch_is_orphaned_delta(
            checkpoint
                .durable_base_branches()
                .map(|recorded| recorded.contains(&seeded_branch_id)),
            table_manifest_stage.is_some(),
            checkpoint.trusted_watermark(),
            self.shell.assembly_facts().manifest_flush_watermark(),
            recovered_branch
                .as_ref()
                .is_some_and(BranchLocalState::is_empty),
        );
        if orphaned_delta {
            push_fault(
                &mut faults,
                request.max_faults(),
                RecoveryFaultKind::MissingTableManifestBase,
                "delta checkpoint table-manifest base is missing",
            )?;
        }
        let replay_start = if orphaned_delta {
            CommitVersion::ZERO
        } else {
            trusted_replay_start(checkpoint.trusted_watermark(), trusted_flush_watermark)
        };
        if self.shell.assembly_facts().wal_chain_missing_at_open() {
            // #2777: lossy assembly proceeded past a checkpoint-attested store
            // whose WAL chain was gone (strict refuses at assemble). Whatever
            // the log held above the checkpoint is unrecoverable — the loss is
            // recorded loudly rather than presenting a degraded store as
            // healthy.
            push_fault(
                &mut faults,
                request.max_faults(),
                RecoveryFaultKind::WalCommittedSuffixMissing,
                "checkpoint-attested WAL chain missing at open; recovering from checkpoint alone",
            )?;
        }
        let wal = self.recover_wal(
            request,
            replay_start,
            orphaned_delta,
            &checkpoint,
            trusted_flush_watermark,
            &mut faults,
        )?;
        let health = recovery_health_from_faults(request, faults)?;
        match (recovered_branch, table_manifest_stage) {
            (Some(recovered_branch), Some(stage)) => {
                // Recovery Protocol rule 9: when both a checkpoint and a table
                // manifest are present, COMBINE them — reconstruct owned levels
                // from the manifest and layer the checkpoint's not-yet-durable
                // rows (those the manifest does not cover) on top — rather than
                // choosing one source as authoritative. Exact byte duplicates at
                // the same internal key are accepted; divergent bytes fail. The
                // manifest is the durable base (lower owned level + retained-history
                // timestamp coverage); the delta carries the active/frozen rows
                // above the flush watermark into the active memtable, matching a
                // synchronous baseline and keeping reads active-first newest-wins.
                // This is what lets a bounded delta checkpoint recover without
                // losing manifest-resident owned rows.
                // BS4.5b: close always writes a delta checkpoint, so this checkpoint+manifest COMBINE
                // path runs on every durable reopen. When the delta is empty (the common clean
                // flush+close case) both calls short-circuit in O(1) — O(metadata) open. Only a
                // non-empty delta (unflushed rows at close) still scans the full manifest to build its
                // key set (O(dataset)); making that functional dedup O(metadata) needs a facts-based
                // point-lookup and is a deferred follow-up. preflight stays a release guard (unlike the
                // demoted per-table scans) so a checkpoint/manifest byte conflict is still caught.
                let _overlap = preflight_table_manifest_with_checkpoint(
                    &recovered_branch,
                    stage.staged_branch(),
                )?;
                let delta = checkpoint_delta_rows(&recovered_branch, stage.staged_branch())?;
                // #3800 (R4): the manifest's floor is the authority on what
                // pruning removed since the checkpoint captured the delta.
                let delta = drop_pruned_checkpoint_rows(stage.staged_branch(), delta)?;
                self.shell.apply_table_manifest_recovery(stage);
                if !delta.is_empty() {
                    self.shell
                        .branch_state_mut()
                        .append_committed_rows_atomically(delta)
                        .map_err(branch_error)?;
                }
                // #2853: the COMBINE swapped in the staged manifest branch,
                // discarding the checkpoint-install instance whose retained
                // timeline carried the snapshot's group — the ONLY surviving
                // carrier of (version→timestamp) facts whose rows are retired.
                // Re-seed the surviving instance; without this the seeded
                // branch's index later force-completes EMPTY and provably
                // retained coverage is denied.
                seed_branch_timeline_from_groups(
                    self.shell.branch_state(),
                    checkpoint.timeline_groups(),
                    checkpoint.timeline_segment_groups(),
                    // A recovered branch implies a loaded checkpoint, so the
                    // watermark is present. ZERO would only make recovery fill
                    // the whole branch from its rows: slower, never wrong.
                    checkpoint
                        .trusted_watermark()
                        .unwrap_or(CommitVersion::ZERO),
                );
            }
            (Some(_), None) if orphaned_delta => {
                // The snapshot is a delta whose durable table-manifest base was lost; discard
                // it. The WAL-contiguous prefix (empty when the base is unrecoverable) is
                // replayed onto the empty branch state by the caller.
            }
            (Some(recovered_branch), None) => {
                self.combine_checkpoint_with_empty_base(&recovered_branch, &checkpoint)?;
            }
            (None, Some(stage)) => {
                self.shell.apply_table_manifest_recovery(stage);
            }
            (None, None) => {}
        }

        Ok(LifecycleRecoveryOutcome {
            health,
            checkpoint,
            wal,
            quarantine,
            tables,
        })
    }

    /// #3903: with no table manifest the seeded branch has no durable base, and
    /// rule 9 combines the checkpoint with an empty one: its rows go to the
    /// active memtable, where the next flush seals them into a cataloged table.
    /// Adopting the checkpoint-install state instead left them in an owned table
    /// with no durable catalog entry, and every later manifest publish for the
    /// branch refused, so nothing the branch flushed ever became durable. A
    /// branch with no manifest has no floor, so no row needs
    /// `drop_pruned_checkpoint_rows`.
    fn combine_checkpoint_with_empty_base(
        &mut self,
        recovered_branch: &BranchLocalState,
        checkpoint: &LifecycleRecoveredCheckpoint,
    ) -> LifecycleResult<()> {
        let rows = checkpoint_delta_rows(recovered_branch, self.shell.branch_state())?;
        if !rows.is_empty() {
            self.shell
                .branch_state_mut()
                .append_committed_rows_atomically(rows)
                .map_err(branch_error)?;
        }
        // #2853: the timeline groups were seeded into the checkpoint-install
        // instance, which is discarded here; re-seed the surviving one, as the
        // COMBINE arm in `recover` does.
        seed_branch_timeline_from_groups(
            self.shell.branch_state(),
            checkpoint.timeline_groups(),
            checkpoint.timeline_segment_groups(),
            checkpoint
                .trusted_watermark()
                .unwrap_or(CommitVersion::ZERO),
        );
        Ok(())
    }

    fn recover_checkpoint(
        &mut self,
        request: &LifecycleRecoveryRequest,
        faults: &mut Vec<RecoveryFault>,
    ) -> LifecycleResult<(LifecycleRecoveredCheckpoint, Option<BranchLocalState>)> {
        let snapshot_id = self.shell.assembly_facts().manifest_snapshot_id();
        let snapshot_watermark = manifest_snapshot_watermark(self.shell.assembly_facts())?;
        match (snapshot_id, snapshot_watermark) {
            (None, None) => Ok((LifecycleRecoveredCheckpoint::empty(), None)),
            (Some(id), Some(watermark)) => {
                self.load_and_install_checkpoint(request, faults, id, watermark)
            }
            (Some(_), None) | (None, Some(_)) => Err(LifecycleError::RecoveryFailed {
                reason: "manifest snapshot id and watermark must be present together",
            }),
        }
    }

    fn load_and_install_checkpoint(
        &mut self,
        request: &LifecycleRecoveryRequest,
        faults: &mut Vec<RecoveryFault>,
        snapshot_id: u64,
        watermark: CommitVersion,
    ) -> LifecycleResult<(LifecycleRecoveredCheckpoint, Option<BranchLocalState>)> {
        if watermark == CommitVersion::ZERO {
            return Err(LifecycleError::RecoveryFailed {
                reason: "manifest snapshot watermark must be nonzero",
            });
        }
        if snapshot_id == 0 {
            return Err(LifecycleError::RecoveryFailed {
                reason: "manifest snapshot id must be nonzero",
            });
        }

        let container = match self.shell.services().snapshot().load_required_for_codec(
            snapshot_id,
            *self.shell.assembly_facts().database_id(),
            self.shell.assembly_facts().codec_id(),
        ) {
            Ok(container) => container,
            Err(SnapshotServiceError::Missing { .. })
                if request.strictness == RecoveryStrictness::AllowExplicitLossyFallback =>
            {
                push_fault(
                    faults,
                    request.max_faults,
                    RecoveryFaultKind::MissingSnapshotObject,
                    "manifest-listed snapshot is missing",
                )?;
                return Ok((
                    LifecycleRecoveredCheckpoint::missing_lossy(snapshot_id),
                    None,
                ));
            }
            Err(SnapshotServiceError::Missing { .. }) => {
                // #2754: reached only when the manifest attests a snapshot (id +
                // watermark present) yet its objects are gone. Under strict
                // recovery on a quiescent single-writer directory that is
                // permanent loss, not a transient outage — refuse as
                // non-retryable recovery corruption instead of advising an
                // endless retry (mirrors the missing-manifest arm, #3015).
                return Err(LifecycleError::recovery_corruption(
                    "manifest attests a snapshot but its objects are missing",
                ));
            }
            Err(source) => {
                return Err(snapshot_error(source));
            }
        };

        validate_snapshot_watermark(&container, watermark)?;
        if container.sections().len() > request.max_snapshot_sections {
            return Err(LifecycleError::RecoveryFailed {
                reason: "snapshot section count exceeds lifecycle recovery limit",
            });
        }
        validate_known_section_kinds(container.sections())?;
        require_checkpoint_decode_budget(self.shell.budget(), container.sections())?;
        let rows = decode_checkpoint_rows(container.sections())?;
        validate_checkpoint_rows(watermark, &rows)?;
        let row_count = rows.len();
        let seeded_branch_id = self.shell.branch_state().branch_id();
        let (seeded_rows, non_seeded_rows): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .partition(|row| row.physical_key().branch_id() == seeded_branch_id);
        let (recovered_branch, install_outcome) = install_checkpoint_rows(
            self.shell.branch_state().clone(),
            request.checkpoint_identity_seed(),
            seeded_rows,
        )?;
        // W3.1b: restore retained-timeline indexes from the snapshot's
        // timeline section (validated ≤ watermark). The seeded branch seeds
        // here; non-seeded branches seed post-catalog-build in bootstrap.
        // WAL-tail replay observations extend every seeded index, so reopen
        // never rescans the timeline space. An absent group leaves that
        // branch's index unseeded — the W3.1a scan fallback.
        let mut timeline_groups = decode_timeline_groups(container.sections(), watermark)?;
        // #3643: a snapshot written since sealed segments references its
        // timeline instead of carrying it; load those into the same groups.
        let (segment_timeline_groups, timeline_segment_groups) = self
            .load_segment_timeline_groups(
                request,
                faults,
                container.sections(),
                snapshot_id,
                watermark,
            )?;
        timeline_groups.extend(segment_timeline_groups);
        if let Some(branch) = recovered_branch.as_ref() {
            seed_branch_timeline_from_groups(
                branch,
                &timeline_groups,
                &timeline_segment_groups,
                watermark,
            );
        }
        let durable_base_branches = decode_durable_base_branches(container.sections())?;
        Ok((
            LifecycleRecoveredCheckpoint {
                snapshot_id: Some(snapshot_id),
                trusted_watermark: Some(watermark),
                section_count: container.sections().len(),
                row_count,
                install_outcome: Some(install_outcome),
                non_seeded_rows,
                timeline_groups,
                timeline_segment_groups,
                durable_base_branches,
            },
            recovered_branch,
        ))
    }

    /// #3643: load every branch's timeline from the segments the snapshot's
    /// kind-5 section references, checking each against its reference and the
    /// snapshot watermark. The references become the live segment set.
    ///
    /// A missing or corrupt segment loses that branch's checkpointed
    /// timeline: under lossy recovery it records `MissingSnapshotObject`
    /// (`DataLoss`) and leaves the branch unseeded. Recovery then completes its
    /// timeline from its own rows, and a fork child's inherited part from its
    /// parent chain (DUR-020). Rows restore every commit's stamp but no
    /// wall-clock instant, so wall-clock reads of that history refuse rather
    /// than answer. Under strict recovery it is corruption.
    fn load_segment_timeline_groups(
        &mut self,
        request: &LifecycleRecoveryRequest,
        faults: &mut Vec<RecoveryFault>,
        sections: &[SnapshotSection],
        snapshot_id: u64,
        watermark: CommitVersion,
    ) -> LifecycleResult<(
        Vec<crate::format::SnapshotTimelineBranchGroup>,
        Vec<SnapshotTimelineSegmentGroup>,
    )> {
        // The attested snapshot's references are the live set, keyed by the
        // snapshot they describe (a snapshot without the section references
        // nothing).
        let section_groups = decode_timeline_segment_groups(sections)?.unwrap_or_default();
        self.shell.services().set_live_timeline_segments(
            snapshot_id,
            section_groups
                .iter()
                .flat_map(|group| group.refs.iter().copied()),
        );
        let mut timeline_groups = Vec::with_capacity(section_groups.len());
        let mut loaded_segment_groups = Vec::with_capacity(section_groups.len());
        // A segment shared by several branches (fork dedup) is read once.
        let mut loaded_segments: std::collections::HashMap<
            crate::format::TimelineSegmentRef,
            Vec<crate::format::SnapshotTimelineEntry>,
        > = std::collections::HashMap::new();
        for group in section_groups {
            let mut entries = Vec::new();
            let mut lost = false;
            for segment in &group.refs {
                let load = match loaded_segments.get(segment) {
                    Some(shared) => Ok(shared.clone()),
                    None => self
                        .shell
                        .services()
                        .snapshot()
                        .load_timeline_segment(segment),
                };
                match load {
                    Ok(loaded) => {
                        entries.extend_from_slice(&loaded);
                        loaded_segments.insert(*segment, loaded);
                    }
                    Err(_)
                        if request.strictness == RecoveryStrictness::AllowExplicitLossyFallback =>
                    {
                        lost = true;
                        break;
                    }
                    Err(_) => {
                        return Err(LifecycleError::recovery_corruption(
                            "snapshot references a timeline segment that is missing or corrupt",
                        ));
                    }
                }
            }
            if lost {
                push_fault_for_branch(
                    faults,
                    request.max_faults,
                    RecoveryFaultKind::MissingSnapshotObject,
                    "snapshot references a timeline segment that is missing or corrupt",
                    group.branch_id,
                )?;
                continue;
            }
            if entries
                .last()
                .is_some_and(|entry| entry.commit_version.as_u64() > watermark.as_u64())
            {
                return Err(LifecycleError::RecoveryFailed {
                    reason: "timeline segment entry exceeds snapshot watermark",
                });
            }
            timeline_groups.push(crate::format::SnapshotTimelineBranchGroup {
                branch_id: group.branch_id,
                entries,
            });
            loaded_segment_groups.push(group);
        }
        Ok((timeline_groups, loaded_segment_groups))
    }

    /// #2690: the durable commit watermark attests the highest commit version
    /// whose WAL record was sealed durable. Every attested commit must be
    /// reproducible from SOME recovery source — the checkpoint, the durable
    /// table manifest, or the surviving WAL records. If none reaches the
    /// watermark, WAL segments holding committed data were removed out of
    /// band; without this check recovery would silently reopen the store
    /// without them. The comparison is checkpoint-aware by construction (a
    /// dropped segment whose data the snapshot covers satisfies it), which is
    /// what the earlier segment-id marker could not express.
    ///
    /// #2768 (partial): above the checkpoint/flush floor, the WAL must hold the
    /// attested record ITSELF — a surviving record above it does not prove it
    /// survived (see [`attested_commit_is_recoverable`]).
    fn verify_commit_watermark_recoverable(
        &mut self,
        request: &LifecycleRecoveryRequest,
        checkpoint: &LifecycleRecoveredCheckpoint,
        trusted_flush_watermark: Option<CommitVersion>,
        replay_start: CommitVersion,
        watermark_record_replayed: bool,
        faults: &mut Vec<RecoveryFault>,
    ) -> Result<(), LifecycleError> {
        let Some(attested) = self.shell.services().wal().durable_commit_watermark() else {
            return Ok(());
        };
        let recoverable_floor = [
            Some(replay_start.as_u64()),
            checkpoint.trusted_watermark().map(CommitVersion::as_u64),
            trusted_flush_watermark.map(CommitVersion::as_u64),
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(0);
        if !attested_commit_is_recoverable(attested, recoverable_floor, watermark_record_replayed) {
            if request.strictness() == RecoveryStrictness::Strict {
                return Err(LifecycleError::recovery_corruption(
                    "durable WAL commit watermark attests a commit no recovery source holds",
                ));
            }
            push_fault(
                faults,
                request.max_faults(),
                RecoveryFaultKind::WalCommittedSuffixMissing,
                "durable WAL commit watermark attests unrecoverable commits",
            )?;
        }
        Ok(())
    }

    fn recover_wal(
        &mut self,
        request: &LifecycleRecoveryRequest,
        replay_start: CommitVersion,
        require_contiguous: bool,
        checkpoint: &LifecycleRecoveredCheckpoint,
        trusted_flush_watermark: Option<CommitVersion>,
        faults: &mut Vec<RecoveryFault>,
    ) -> LifecycleResult<LifecycleRecoveredWal> {
        // #2567 S3a (#3319): a single STREAMING pass, retaining O(1) — the
        // whole-tail `Vec` (plus its contiguity `BTreeSet`) was the recovery
        // transient that tracked the unreclaimed WAL and OOM-killed the
        // 18 GiB field reopen. Replay itself streams again in bootstrap
        // (`replay_wal_into_catalog`), bounded by the ceiling computed here.
        // #2768 (partial): whether the record the durable commit watermark
        // attests is among the records replay will see.
        let attested = self.shell.services().wal().durable_commit_watermark();
        let mut attested_record_seen = false;
        let mut contiguous_upper: u64 = replay_start.as_u64();
        let mut record_count: usize = 0;
        let truncation = self
            .shell
            .services()
            .wal()
            .visit_records_after(replay_start, &mut |record| {
                let version = record.commit_version().as_u64();
                if attested == Some(version) {
                    attested_record_seen = true;
                }
                // The replay stream is strictly ascending (bootstrap refuses
                // otherwise), so the contiguous run from `replay_start + 1`
                // is a single forward walk — no version set required. An
                // out-of-order tail computes a smaller fence and then fails
                // bootstrap's ordering check exactly as it always has.
                if contiguous_upper
                    .checked_add(1)
                    .is_some_and(|next| next == version)
                {
                    contiguous_upper = version;
                }
                record_count += 1;
                std::ops::ControlFlow::Continue(())
            })
            .map_err(wal_recovery_error)?;

        // Recovering past a lost table-manifest base: replay only the run of
        // commit versions contiguous from `replay_start + 1`, dropping any
        // orphaned tail above the first gap. Replaying a tail that sits above
        // the unrecoverable base would reintroduce the very gap recovery is
        // avoiding.
        let replay_ceiling = require_contiguous.then(|| CommitVersion::new(contiguous_upper));

        // The attestation backstop runs BEFORE any repair touches the tail: a
        // refusal must leave the torn bytes on disk for forensics, and the
        // surviving record set is identical before and after the repair (a
        // torn suffix never parses as a record). Under the contiguity fence
        // the attestation must see only the REPLAYED max — an orphaned tail
        // above the fence is dropped, so letting it satisfy the #2690
        // watermark would silently reopen without attested commits.
        let watermark_record_replayed = attested_record_seen
            && attested.is_some_and(|attested| {
                replay_ceiling.is_none_or(|ceiling| attested <= ceiling.as_u64())
            });
        self.verify_commit_watermark_recoverable(
            request,
            checkpoint,
            trusted_flush_watermark,
            replay_start,
            watermark_record_replayed,
            faults,
        )?;

        let repair = match truncation.as_ref() {
            Some(truncation) => {
                // A torn FINAL record is the mid-append crash artifact: its
                // write never completed, so its covering sync never ran and no
                // ack was issued — the write-ordering contract keeps every
                // durable reference behind synced WAL bytes. Repairing it
                // loses nothing promised, so strict mode repairs it too and
                // records no fault; the commit-watermark verification that
                // follows recovery refuses (strict) if the repair dropped
                // anything attested. Lossy mode keeps its data-loss fault:
                // its damage simulations can tear acknowledged bytes.
                if request.strictness() != RecoveryStrictness::Strict {
                    push_fault(
                        faults,
                        request.max_faults(),
                        RecoveryFaultKind::WalTailRepairFailed,
                        "partial WAL tail repaired with data loss",
                    )?;
                }
                Some(
                    self.shell
                        .services_mut()
                        .wal_mut()
                        .repair_latest_tail(truncation)
                        .map_err(wal_repair_error)?,
                )
            }
            None => None,
        };

        Ok(LifecycleRecoveredWal {
            replay_start,
            replay_ceiling,
            record_count,
            truncation,
            repair,
        })
    }

    fn recover_tables(
        &mut self,
        request: &LifecycleRecoveryRequest,
        faults: &mut Vec<RecoveryFault>,
    ) -> LifecycleResult<(
        LifecycleRecoveredTables,
        Option<LifecycleTableManifestRecoveryStage>,
    )> {
        if request.table_object_references() != 0 {
            return Err(LifecycleError::RecoveryFailed {
                reason: "table object recovery references require a table manifest",
            });
        }
        let stage = match self.shell.stage_table_manifest_recovery() {
            Ok(stage) => stage,
            Err(error)
                if request.strictness() == RecoveryStrictness::AllowExplicitLossyFallback
                    && is_lossy_table_manifest_recovery_error(&error) =>
            {
                push_fault_for_branch(
                    faults,
                    request.max_faults(),
                    table_manifest_recovery_fault_kind(&error),
                    table_manifest_recovery_fault_reason(&error),
                    self.shell.branch_state().branch_id(),
                )?;
                return Ok((
                    LifecycleRecoveredTables {
                        validated_count: 0,
                        table_manifest: LifecycleTableManifestRecoveryOutcome::absent(),
                    },
                    None,
                ));
            }
            Err(error) => return Err(error),
        };
        let outcome = stage.outcome().clone();
        let table_manifest_stage = if outcome.manifest_sequence().is_some() {
            Some(stage)
        } else {
            None
        };
        Ok((
            LifecycleRecoveredTables {
                validated_count: 0,
                table_manifest: outcome,
            },
            table_manifest_stage,
        ))
    }

    fn recover_quarantine(
        &self,
        request: &LifecycleRecoveryRequest,
        faults: &mut Vec<RecoveryFault>,
    ) -> LifecycleResult<LifecycleRecoveredQuarantine> {
        let branch_id = self.shell.branch_state().branch_id();
        match self.shell.services().quarantine().load_inventory(
            branch_id,
            *self.shell.assembly_facts().database_id(),
            self.shell.assembly_facts().codec_id(),
        ) {
            Ok(load) => Ok(LifecycleRecoveredQuarantine {
                object: Some(load.object().clone()),
                present: load.is_present(),
                byte_count: load.byte_count(),
                entry_count: load.entry_count(),
            }),
            Err(source)
                if request.strictness == RecoveryStrictness::AllowExplicitLossyFallback
                    && is_quarantine_inventory_mismatch(&source) =>
            {
                let object = quarantine_error_object(&source);
                // The mismatch is scoped to this branch — attach the branch
                // id so downstream `safe_for_candidate` /
                // `fresh_for_candidate` admission checks can refuse
                // reclaim under Telemetry debt that names this branch.
                push_fault_for_branch(
                    faults,
                    request.max_faults,
                    RecoveryFaultKind::QuarantineInventoryMismatch,
                    "quarantine inventory mismatch",
                    branch_id,
                )?;
                Ok(LifecycleRecoveredQuarantine::unknown(object))
            }
            Err(source) => Err(quarantine_error(source)),
        }
    }
}

fn require_checkpoint_decode_budget(
    budget: &StorageBudgetLedger,
    sections: &[SnapshotSection],
) -> LifecycleResult<()> {
    let bytes = sections.iter().try_fold(0_u64, |total, section| {
        let payload_len = u64::try_from(section.payload().len()).map_err(|_| {
            LifecycleError::StorageBudgetExceeded {
                pool: super::StorageBudgetPool::GeneratedArtifact,
                requested_bytes: u64::MAX,
                used_bytes: total,
                limit_bytes: budget
                    .budget()
                    .pool_limit_bytes(super::StorageBudgetPool::GeneratedArtifact),
                requested_count: 0,
                used_count: 0,
                limit_count: None,
                reason: "checkpoint recovery decode byte count overflowed",
            }
        })?;
        total
            .checked_add(payload_len)
            .ok_or(LifecycleError::StorageBudgetExceeded {
                pool: super::StorageBudgetPool::GeneratedArtifact,
                requested_bytes: payload_len,
                used_bytes: total,
                limit_bytes: budget
                    .budget()
                    .pool_limit_bytes(super::StorageBudgetPool::GeneratedArtifact),
                requested_count: 0,
                used_count: 0,
                limit_count: None,
                reason: "checkpoint recovery decode byte count overflowed",
            })
    })?;
    require_generated_artifact_budget(
        budget,
        bytes,
        "checkpoint recovery decode exceeds storage budget",
    )
}

impl LifecycleRecoveryRequest {
    pub(crate) fn new(
        strictness: RecoveryStrictness,
        max_faults: usize,
        max_snapshot_sections: usize,
        checkpoint_identity_seed: impl Into<String>,
    ) -> LifecycleResult<Self> {
        let request = Self {
            strictness,
            max_faults,
            max_snapshot_sections,
            checkpoint_identity_seed: TableIdentity::new(checkpoint_identity_seed.into())
                .map_err(table_runtime_error)?,
            table_object_references: 0,
        };
        request.validate()?;
        Ok(request)
    }

    pub(crate) fn from_open_plan(plan: &StorageOpenPlan) -> LifecycleResult<Self> {
        Self::new(
            plan.recovery_policy(),
            plan.lifecycle_config().max_recovery_faults(),
            4096,
            "lifecycle-checkpoint",
        )
    }

    pub(crate) const fn strictness(&self) -> RecoveryStrictness {
        self.strictness
    }

    pub(crate) const fn max_faults(&self) -> usize {
        self.max_faults
    }

    pub(crate) const fn max_snapshot_sections(&self) -> usize {
        self.max_snapshot_sections
    }

    pub(crate) const fn checkpoint_identity_seed(&self) -> &TableIdentity {
        &self.checkpoint_identity_seed
    }

    #[allow(
        dead_code,
        reason = "table-object recovery references are introduced before table-backed checkpoint sections"
    )]
    pub(crate) const fn with_table_object_references(mut self, references: usize) -> Self {
        self.table_object_references = references;
        self
    }

    pub(crate) const fn table_object_references(&self) -> usize {
        self.table_object_references
    }

    fn validate(&self) -> LifecycleResult<()> {
        if self.max_faults == 0 {
            return Err(LifecycleError::InvalidConfig {
                field: "max_faults",
                reason: "must be nonzero",
            });
        }
        if self.max_snapshot_sections == 0 {
            return Err(LifecycleError::InvalidConfig {
                field: "max_snapshot_sections",
                reason: "must be nonzero",
            });
        }
        if self.table_object_references != 0 {
            return Err(LifecycleError::RecoveryFailed {
                reason: "table object recovery references require a table manifest",
            });
        }
        Ok(())
    }

    fn validate_against_plan(&self, plan: &StorageOpenPlan) -> LifecycleResult<()> {
        self.validate()?;
        if self.strictness == RecoveryStrictness::AllowExplicitLossyFallback
            && plan.recovery_policy() != RecoveryStrictness::AllowExplicitLossyFallback
        {
            return Err(LifecycleError::InvalidOpenPlan {
                reason: "lossy recovery request requires lossy open plan",
            });
        }
        Ok(())
    }
}

impl LifecycleRecoveryOutcome {
    pub(crate) const fn health(&self) -> &RecoveryHealth {
        &self.health
    }

    /// The same outcome with its health replaced: bootstrap's per-branch
    /// orphan recovery (slice 12) adds the faults Phase 1 could not see.
    pub(crate) fn with_health(mut self, health: RecoveryHealth) -> Self {
        self.health = health;
        self
    }

    pub(crate) const fn checkpoint(&self) -> &LifecycleRecoveredCheckpoint {
        &self.checkpoint
    }

    /// See [`LifecycleRecoveredWal::set_replay_ceiling_for_test`].
    #[cfg(test)]
    pub(crate) fn wal_mut_for_test(&mut self) -> &mut LifecycleRecoveredWal {
        &mut self.wal
    }

    pub(crate) const fn wal(&self) -> &LifecycleRecoveredWal {
        &self.wal
    }

    pub(crate) const fn quarantine(&self) -> &LifecycleRecoveredQuarantine {
        &self.quarantine
    }

    pub(crate) const fn tables(&self) -> &LifecycleRecoveredTables {
        &self.tables
    }
}

impl LifecycleRecoveredCheckpoint {
    const fn empty() -> Self {
        Self {
            snapshot_id: None,
            trusted_watermark: None,
            section_count: 0,
            row_count: 0,
            install_outcome: None,
            non_seeded_rows: Vec::new(),
            timeline_groups: Vec::new(),
            timeline_segment_groups: Vec::new(),
            durable_base_branches: None,
        }
    }

    const fn missing_lossy(snapshot_id: u64) -> Self {
        Self {
            snapshot_id: Some(snapshot_id),
            trusted_watermark: None,
            section_count: 0,
            row_count: 0,
            install_outcome: None,
            non_seeded_rows: Vec::new(),
            timeline_groups: Vec::new(),
            timeline_segment_groups: Vec::new(),
            durable_base_branches: None,
        }
    }

    /// W3.1b: every branch's decoded timeline group (seeded branch already
    /// applied; non-seeded branches applied post-catalog-build).
    pub(crate) fn timeline_groups(&self) -> &[crate::format::SnapshotTimelineBranchGroup] {
        &self.timeline_groups
    }

    /// #3643: the snapshot's per-branch segment references (kind 5).
    pub(crate) fn timeline_segment_groups(&self) -> &[SnapshotTimelineSegmentGroup] {
        &self.timeline_segment_groups
    }

    /// Space-reclamation contract §3.2: the branches the snapshot recorded as
    /// holding a durable table-manifest base, or `None` for a snapshot written
    /// before the section existed. Per-branch orphan recovery (slice 12) drives
    /// each non-seeded branch's disposition off it.
    pub(crate) fn durable_base_branches(&self) -> Option<&[BranchId]> {
        self.durable_base_branches.as_deref()
    }

    pub(crate) fn non_seeded_rows(&self) -> &[StorageRow] {
        &self.non_seeded_rows
    }

    pub(crate) const fn snapshot_id(&self) -> Option<u64> {
        self.snapshot_id
    }

    pub(crate) const fn trusted_watermark(&self) -> Option<CommitVersion> {
        self.trusted_watermark
    }

    pub(crate) const fn section_count(&self) -> usize {
        self.section_count
    }

    pub(crate) const fn row_count(&self) -> usize {
        self.row_count
    }

    pub(crate) const fn install_outcome(&self) -> Option<&BranchSnapshotInstallOutcome> {
        self.install_outcome.as_ref()
    }

    pub(crate) fn timestamp_max(&self) -> Option<Timestamp> {
        self.install_outcome()
            .and_then(BranchSnapshotInstallOutcome::timestamp_max)
    }
}

impl LifecycleRecoveredWal {
    pub(crate) const fn replay_start(&self) -> CommitVersion {
        self.replay_start
    }

    pub(crate) const fn replay_ceiling(&self) -> Option<CommitVersion> {
        self.replay_ceiling
    }

    /// Lowers the fence so bootstrap's ceiling ENFORCEMENT is observable
    /// without fabricating a whole orphaned-delta store.
    #[cfg(test)]
    pub(crate) fn set_replay_ceiling_for_test(&mut self, ceiling: Option<CommitVersion>) {
        self.replay_ceiling = ceiling;
    }

    /// Collects exactly the records bootstrap will replay — verification
    /// only: production replay streams the tail (#3319) and must never
    /// materialize it.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn collect_replay_records_for_test(
        &self,
        wal: &crate::service::WalService<'_>,
    ) -> Result<Vec<crate::format::WalRecord>, crate::service::WalServiceError> {
        let mut records = Vec::new();
        wal.visit_records_after(self.replay_start, &mut |record| {
            if self
                .replay_ceiling
                .is_none_or(|ceiling| record.commit_version() <= ceiling)
            {
                records.push(record.clone());
            }
            std::ops::ControlFlow::Continue(())
        })?;
        Ok(records)
    }

    /// Records visited above `replay_start` — counted BEFORE the contiguity
    /// fence (an orphaned tail is visited, fenced, then dropped at replay).
    pub(crate) const fn record_count(&self) -> usize {
        self.record_count
    }

    pub(crate) const fn truncation(&self) -> Option<&WalTruncation> {
        self.truncation.as_ref()
    }

    pub(crate) const fn repair(&self) -> Option<&WalRepair> {
        self.repair.as_ref()
    }
}

impl LifecycleRecoveredQuarantine {
    const fn unknown(object: Option<ObjectName>) -> Self {
        Self {
            object,
            present: false,
            byte_count: 0,
            entry_count: 0,
        }
    }

    pub(crate) const fn object(&self) -> Option<&ObjectName> {
        self.object.as_ref()
    }

    pub(crate) const fn is_present(&self) -> bool {
        self.present
    }

    pub(crate) const fn byte_count(&self) -> u64 {
        self.byte_count
    }

    pub(crate) const fn entry_count(&self) -> usize {
        self.entry_count
    }
}

impl LifecycleRecoveredTables {
    pub(crate) const fn validated_count(&self) -> usize {
        self.validated_count
    }

    #[allow(
        dead_code,
        reason = "table-manifest recovery facts are consumed by lifecycle tests"
    )]
    pub(crate) const fn table_manifest(&self) -> &LifecycleTableManifestRecoveryOutcome {
        &self.table_manifest
    }
}

pub(crate) fn encode_checkpoint_row_section(
    rows: &[StorageRow],
) -> Result<SnapshotSection, FormatError> {
    encode_snapshot_row_section(rows)
}

/// W3.1b: decode every timeline group from the snapshot's timeline section,
/// failing closed when any entry exceeds the snapshot watermark (a corrupt or
/// mismatched section must not seed any index).
fn decode_timeline_groups(
    sections: &[SnapshotSection],
    watermark: CommitVersion,
) -> LifecycleResult<Vec<crate::format::SnapshotTimelineBranchGroup>> {
    let mut groups = Vec::new();
    for section in sections {
        // #3112 S2c: both the current section kind and the pre-`committed_at`
        // legacy kind are restorable; the decoder needs the kind because the
        // entry width differs.
        if section.section_kind() != SNAPSHOT_TIMELINE_SECTION_KIND
            && section.section_kind() != SNAPSHOT_TIMELINE_SECTION_KIND_LEGACY
        {
            continue;
        }
        let decoded = decode_snapshot_timeline_payload(section.payload(), section.section_kind())
            .map_err(format_error)?;
        for group in &decoded {
            if group
                .entries
                .last()
                .is_some_and(|entry| entry.commit_version.as_u64() > watermark.as_u64())
            {
                return Err(LifecycleError::RecoveryFailed {
                    reason: "timeline section entry exceeds snapshot watermark",
                });
            }
        }
        groups.extend(decoded);
    }
    Ok(groups)
}

/// Space-reclamation contract §3.2: the snapshot's durable-base branch set.
/// Absent (a pre-extension snapshot) is `None`; exactly one section decodes
/// to `Some`; a second section is a corrupt or hand-assembled snapshot and
/// fails closed rather than letting one authority silently shadow the other.
pub(super) fn decode_durable_base_branches(
    sections: &[SnapshotSection],
) -> LifecycleResult<Option<Vec<BranchId>>> {
    let mut recorded = None;
    for section in sections {
        if section.section_kind() != SNAPSHOT_FLUSHED_BRANCHES_SECTION_KIND {
            continue;
        }
        if recorded.is_some() {
            return Err(LifecycleError::RecoveryFailed {
                reason: "snapshot carries more than one durable-base branch section",
            });
        }
        recorded = Some(
            decode_snapshot_flushed_branches_payload(section.payload()).map_err(format_error)?,
        );
    }
    Ok(recorded)
}

/// The fork-child remainder of recovery's timeline completion: a child its
/// parent chain could not seed. If the checkpoint section already seeded it,
/// this is a no-op. Otherwise seed from a one-time scan of the branch's
/// legacy timeline-space rows, which hold only pre-W3.1c history, merged with
/// what WAL replay observed. The child then fills from its rows
/// (`complete_fork_child_without_chain`, #3790). Parentless branches
/// complete from their rows instead (`complete_branch_timeline_from_rows`,
/// #3798).
pub(crate) fn ensure_branch_timeline_complete(branch: &BranchLocalState) -> LifecycleResult<()> {
    if branch.retained_timeline().is_complete() {
        return Ok(());
    }
    let view = branch.capture_read_view().map_err(branch_error)?;
    let bounds = crate::branch::read::BranchScanBounds::unbounded(
        branch.branch_id(),
        crate::commit::COMMIT_TIMELINE_SPACE,
        crate::row::StorageSpaceId::COMMIT_TIMELINE,
    )
    .map_err(branch_error)?;
    let rows = view
        .scan_range_including_tombstones(&bounds, crate::branch::read::BranchReadBound::Latest)
        .map_err(branch_error)?;
    let timeline = crate::commit::CommitTimelineView::from_rows(
        branch.branch_id(),
        rows.iter().map(crate::branch::read::BranchHistoryRow::row),
    )
    .map_err(|source| {
        LifecycleError::lower_layer_with(
            crate::lifecycle::LifecycleLowerLayer::CommitRuntime,
            "commit runtime failed",
            source,
        )
    })?;
    let entries: Vec<crate::timeline_index::RetainedTimelineEntry> = timeline
        .entries_by_version()
        .iter()
        .map(|entry| {
            crate::timeline_index::RetainedTimelineEntry::new(
                entry.commit_version(),
                entry.commit_timestamp(),
            )
        })
        .collect::<Vec<_>>();
    branch.retained_timeline().seed_from_scan(
        &entries,
        crate::timeline_index::TimelineProvenance::LegacyRows,
    );
    Ok(())
}

/// #3790: complete a fork child's index from all its rows: its own from
/// version zero and those its inherited layers serve, each capped at its
/// fork (`BranchReadView::commit_timestamps`). They hold its whole history, so
/// recovery uses them for a child no parent chain covers. It reads every
/// table the child can see. A row that contradicts a held entry leaves the
/// index unproven, and reads resolve from the rows. If a table cannot be read,
/// the child completes from its own rows instead and proves nothing about its
/// inherited history (`UnverifiedFork`), so reads of its own commits still
/// resolve without that table (R7).
pub(crate) fn complete_branch_timeline_from_all_rows(
    branch: &BranchLocalState,
) -> LifecycleResult<()> {
    let index = branch.retained_timeline();
    let stamps = match branch
        .capture_read_view()
        .map_err(branch_error)?
        .commit_timestamps()
    {
        Ok(stamps) => stamps,
        Err(error) => {
            tracing::warn!(
                branch_id = ?branch.branch_id(),
                %error,
                "recovery could not read a table to complete the fork child's timeline; it completes from its own rows",
            );
            complete_branch_timeline_from_rows(branch)?;
            index.adopt_parent_chain(
                &[],
                crate::timeline_index::TimelineProvenance::UnverifiedFork,
            );
            return Ok(());
        }
    };
    let rows = stamps
        .into_iter()
        .map(|(version, timestamp)| {
            crate::timeline_index::RetainedTimelineEntry::new(version, timestamp)
        })
        .collect::<Vec<_>>();
    index.complete_from_all_rows(&rows);
    Ok(())
}

/// D2-A (#3798): complete a branch's index from its own surviving rows, once
/// WAL replay has run. The index already holds what its checkpoint group
/// proves (commits at or below the watermark), what its parent chain proves
/// for a fork child, and the commits replay observed. Own rows above the
/// group's watermark supply the rest: commits a flush made durable below
/// `replay_start`, commits a lossy crash shed from the WAL while their table
/// survived, and a fork's pre-fork rows copied into the child's own table.
/// Every commit writes at least one row, and the rows include any legacy
/// timeline rows, so for a parentless branch the result covers every
/// surviving commit (R1, R2). A fork child's inherited layers are the parent
/// chain's to cover. Without a group every own row is read.
pub(crate) fn complete_branch_timeline_from_rows(branch: &BranchLocalState) -> LifecycleResult<()> {
    let index = branch.retained_timeline();
    let floor = crate::timeline_index::rows_fill_floor(index.provenance());
    let stamps = match branch
        .capture_read_view()
        .map_err(branch_error)?
        .own_commit_timestamps_above(floor)
    {
        Ok(stamps) => stamps,
        // Degrade on loss (R7): a release open reads no table rows, so a table
        // the fill cannot read must not fail it. The index withdraws its claim
        // instead; reads resolve from the rows, and those the unreadable table
        // serves fail there.
        Err(error) => {
            tracing::warn!(
                branch_id = ?branch.branch_id(),
                %error,
                "recovery could not read a table to complete the branch timeline; it stays unproven",
            );
            index.mark_unproven();
            return Ok(());
        }
    };
    let rows = stamps
        .into_iter()
        .map(|(version, timestamp)| {
            crate::timeline_index::RetainedTimelineEntry::new(version, timestamp)
        })
        .collect::<Vec<_>>();
    index.complete_from_rows(&rows);
    Ok(())
}

/// #3643: the kind-5 section's groups, `None` for a snapshot without one. A
/// second such section is a corrupt or hand-assembled snapshot and fails
/// closed, as the durable-base section does.
fn decode_timeline_segment_groups(
    sections: &[SnapshotSection],
) -> LifecycleResult<Option<Vec<SnapshotTimelineSegmentGroup>>> {
    let mut recorded = None;
    for section in sections {
        if section.section_kind() != SNAPSHOT_TIMELINE_SEGMENTS_SECTION_KIND {
            continue;
        }
        if recorded.is_some() {
            return Err(LifecycleError::RecoveryFailed {
                reason: "snapshot carries more than one timeline segment section",
            });
        }
        recorded = Some(
            decode_snapshot_timeline_segments_payload(section.payload()).map_err(format_error)?,
        );
    }
    Ok(recorded)
}

/// Seed a branch's retained-timeline index from its decoded group, if present,
/// then (#3643) the durable segment refs that still line up with it. `through`
/// is the checkpoint watermark: the group proves the branch's commits at or
/// below it, and recovery fills the rest from rows (D2-A, #3798).
pub(crate) fn seed_branch_timeline_from_groups(
    branch: &BranchLocalState,
    groups: &[crate::format::SnapshotTimelineBranchGroup],
    segment_groups: &[SnapshotTimelineSegmentGroup],
    through: CommitVersion,
) {
    for group in groups {
        if group.branch_id != branch.branch_id() {
            continue;
        }
        let entries = group
            .entries
            .iter()
            .map(|entry| {
                // #3112 S2c: restore the persisted wall-clock instant with the
                // entry; a legacy kind-2 section yields None (unknown).
                crate::timeline_index::RetainedTimelineEntry::new(
                    entry.commit_version,
                    entry.commit_timestamp,
                )
                .with_committed_at(entry.committed_at)
            })
            .collect::<Vec<_>>();
        branch.retained_timeline().seed_from_scan(
            &entries,
            crate::timeline_index::TimelineProvenance::CheckpointGroup { through },
        );
    }
    if let Some(segments) = segment_groups
        .iter()
        .find(|group| group.branch_id == branch.branch_id())
    {
        branch.retained_timeline().seed_segments(&segments.refs);
    }
}

fn decode_checkpoint_rows(sections: &[SnapshotSection]) -> LifecycleResult<Vec<StorageRow>> {
    let mut rows = Vec::new();
    for section in sections {
        if section.section_kind() != SNAPSHOT_ROW_SECTION_KIND {
            continue;
        }
        rows.extend(decode_snapshot_row_payload(section.payload()).map_err(format_error)?);
    }
    Ok(rows)
}

fn install_checkpoint_rows(
    current_branch: BranchLocalState,
    identity_seed: &TableIdentity,
    rows: Vec<StorageRow>,
) -> LifecycleResult<(Option<BranchLocalState>, BranchSnapshotInstallOutcome)> {
    let branch_id = current_branch.branch_id();
    let mut branches = vec![current_branch];
    let request = BranchSnapshotInstallRequest::from_rows(identity_seed.as_str(), rows)
        .map_err(branch_error)?;
    let outcome =
        install_snapshot_rows_into_branches(&mut branches, &request).map_err(branch_error)?;
    let recovered_branch = branches
        .into_iter()
        .find(|branch| branch.branch_id() == branch_id);
    Ok((recovered_branch, outcome))
}

/// The checkpoint rows that the table manifest does not already cover, keyed by
/// internal key (physical key + commit version). For a full-superset checkpoint
/// this drops the owned-level rows the manifest also holds, leaving the
/// not-yet-durable active/frozen delta; for a bounded delta checkpoint it is
/// every row. Recovery installs this delta on top of the manifest-recovered
/// owned levels. Invariant (relied on for active-first newest-wins reads): every
/// delta row's commit version is above the manifest flush watermark, so a delta
/// row is strictly newer than any manifest-resident owned row at the same
/// physical key. A delta row a later prune dropped breaks that (its survivor
/// in the manifest is newer); `drop_pruned_checkpoint_rows` removes those
/// before the install (#3800).
fn checkpoint_delta_rows(
    checkpoint_branch: &BranchLocalState,
    staged_manifest_branch: &BranchLocalState,
) -> LifecycleResult<Vec<StorageRow>> {
    // BS4.5b: a delta checkpoint holds only rows above the flush watermark; after a clean flush+close it
    // is empty. When it has no owned rows the delta is empty regardless of the manifest, so return early
    // and skip building the manifest key set — that scan is O(dataset) and, since close always writes a
    // (usually empty) delta checkpoint, would otherwise run on every reopen and defeat O(metadata) open.
    if checkpoint_branch
        .owned_levels()
        .iter()
        .flatten()
        .next()
        .is_none()
    {
        return Ok(Vec::new());
    }
    // BS4.4c: stream the owned tables through the cursor instead of materializing every row. The
    // manifest key set is now owned (cursor rows are transient), and the function becomes fallible.
    let mut manifest_keys = BTreeSet::<Vec<u8>>::new();
    for table in staged_manifest_branch.owned_levels().iter().flatten() {
        for_each_reader_row(table.reader(), |row| {
            manifest_keys.insert(row.key().as_slice().to_vec());
        })?;
    }
    let mut delta = Vec::new();
    for table in checkpoint_branch.owned_levels().iter().flatten() {
        for_each_reader_row(table.reader(), |row| {
            if !manifest_keys.contains(row.key().as_slice()) {
                delta.push(row.row().clone());
            }
        })?;
    }
    Ok(delta)
}

/// #3800 (R4): checkpoint rows a pruning compaction has dropped since the
/// checkpoint captured them. A checkpoint's delta holds rows that were not
/// durable yet; once flushed, a later prune can drop them from the tables, and
/// reinstalling them from the delta brought them back. A row goes when the
/// pruner could have dropped it from `branch`, the manifest-recovered state:
/// it is below both of the branch's floors and a newer value of its key, its
/// survivor, is in that state below both floors too. A row whose survivor is
/// only in the delta stays: nothing proves it was pruned.
pub(crate) fn drop_pruned_checkpoint_rows(
    branch: &BranchLocalState,
    rows: Vec<StorageRow>,
) -> Result<Vec<StorageRow>, LifecycleError> {
    let version_floor = branch.retained_history_floor();
    let timestamp_floor = branch.timestamp_coverage().retained_timestamp_floor();
    // No floor, nothing pruned; an empty delta (every clean close) needs no
    // read view.
    let (Some(probe_version_floor), Some(probe_timestamp_floor)) = (version_floor, timestamp_floor)
    else {
        return Ok(rows);
    };
    if rows.is_empty() {
        return Ok(rows);
    }
    let view = branch.capture_read_view().map_err(branch_error)?;
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows {
        if crate::commit::below_retained_floors(
            row.commit_version(),
            row.commit_timestamp(),
            version_floor,
            timestamp_floor,
        ) && crate::commit::pruned_row_has_survivor(
            &view,
            &row,
            probe_version_floor,
            probe_timestamp_floor,
        )
        .map_err(super::durable::commit_error)?
        {
            continue;
        }
        kept.push(row);
    }
    Ok(kept)
}

/// BS4.4c: walk a durable table's rows through its cursor (ascending internal-key order), applying `f`
/// per row without materializing the whole table. Cursor failures map to a recovery error.
/// C2: no-fill cursor (BS4.4g) — a one-shot recovery walk must not seed the
/// block cache in scan order; deliberate fill is the preheat's job.
fn for_each_reader_row(
    reader: &ImmutableTableReader<'_>,
    mut f: impl FnMut(&TableRow),
) -> LifecycleResult<()> {
    let mut cursor = reader.cursor_without_cache_fill();
    cursor
        .seek_to_first()
        .map_err(|_| checkpoint_delta_scan_failed())?;
    while let Some(row) = cursor.current() {
        f(row);
        cursor
            .advance()
            .map_err(|_| checkpoint_delta_scan_failed())?;
    }
    Ok(())
}

fn checkpoint_delta_scan_failed() -> LifecycleError {
    LifecycleError::RecoveryFailed {
        reason: "checkpoint delta cursor scan failed",
    }
}

/// #2690 / #2768 (partial): whether the commit the durable WAL watermark
/// attests is reproducible at recovery. At or below the recoverable floor (the
/// replay start, the trusted checkpoint and flush watermarks) the checkpoint or
/// table manifest holds it. Above the floor only the WAL can, and it must hold
/// the attested record ITSELF: the watermark is published only from a sealed,
/// synced record — never from an allocated-but-failed (burned) version — so
/// its absence is loss. A surviving record ABOVE the watermark proves nothing:
/// deleting the lowest sealed segments leaves a contiguous suffix whose max
/// passes the old `attested <= max(sources)` comparison.
///
/// Still undetected without a durable-format change (#2768, parked): losing
/// segments that sit below the one holding the attested record — e.g. the
/// lowest of several sealed segments above the checkpoint while a newer
/// sealed segment (holding the watermark record) survives.
pub(crate) const fn attested_commit_is_recoverable(
    attested: u64,
    recoverable_floor: u64,
    watermark_record_replayed: bool,
) -> bool {
    attested <= recoverable_floor || watermark_record_replayed
}

fn trusted_replay_start(
    checkpoint_watermark: Option<CommitVersion>,
    flush_watermark: Option<CommitVersion>,
) -> CommitVersion {
    checkpoint_watermark
        .into_iter()
        .chain(flush_watermark)
        .max()
        .unwrap_or(CommitVersion::ZERO)
}

fn validate_flush_watermark_is_recoverable(
    flush_watermark: Option<CommitVersion>,
    checkpoint: &LifecycleRecoveredCheckpoint,
    tables: &LifecycleRecoveredTables,
    staged_table_manifest_branch: Option<&crate::branch::state::BranchLocalState>,
    strictness: RecoveryStrictness,
    faults: &mut Vec<RecoveryFault>,
    max_faults: usize,
) -> LifecycleResult<Option<CommitVersion>> {
    if let Some(flush_watermark) = flush_watermark {
        if checkpoint
            .trusted_watermark()
            .is_some_and(|watermark| flush_watermark <= watermark)
        {
            return Ok(Some(flush_watermark));
        }
        if table_manifest_covers_flush_watermark(
            flush_watermark,
            checkpoint,
            tables,
            staged_table_manifest_branch,
        ) {
            return Ok(Some(flush_watermark));
        }
        if checkpoint.snapshot_id().is_some()
            && checkpoint.trusted_watermark().is_none()
            && strictness == RecoveryStrictness::AllowExplicitLossyFallback
        {
            push_fault(
                faults,
                max_faults,
                RecoveryFaultKind::MissingSnapshotObject,
                "manifest flush watermark lost with missing snapshot",
            )?;
            return Ok(None);
        }
        if checkpoint
            .trusted_watermark()
            .is_none_or(|watermark| flush_watermark > watermark)
        {
            return Err(LifecycleError::RecoveryFailed {
                reason: "manifest flush watermark requires recovered flushed table state",
            });
        }
    }
    Ok(None)
}

fn table_manifest_covers_flush_watermark(
    flush_watermark: CommitVersion,
    checkpoint: &LifecycleRecoveredCheckpoint,
    tables: &LifecycleRecoveredTables,
    staged_branch: Option<&crate::branch::state::BranchLocalState>,
) -> bool {
    // O(1) facts check: the manifest's max durable commit version must reach the flush watermark.
    if tables
        .table_manifest()
        .install_outcome()
        .and_then(crate::branch::state::manifest_recovery::BranchTableManifestRecoveryOutcome::max_commit_version)
        .is_none_or(|max_commit_version| max_commit_version < flush_watermark)
    {
        return false;
    }
    let Some(branch) = staged_branch else {
        return false;
    };
    let covered_from = flush_coverage_lower_bound(
        checkpoint.snapshot_id(),
        checkpoint.trusted_watermark(),
        branch.retained_history_floor(),
    );
    // BS4.5b: O(tables) release fail-safe — the durable tables' commit-range intervals must union-cover
    // (covered_from, flush_wm], catching an inter-table version gap (orphaned/partial durable state)
    // without a row scan. The exact per-version contiguity is additionally cross-checked under the debug
    // oracle, which also catches an intra-table gap the interval union cannot see. The old per-version
    // scan was O(dataset) at open when no checkpoint bounded the window.
    let ranges_cover = branch_durable_ranges_cover_interval(
        branch.owned_levels(),
        branch.inherited_layers(),
        covered_from,
        flush_watermark,
    );
    #[cfg(debug_assertions)]
    if ranges_cover {
        debug_assert!(
            branch_durable_rows_cover_interval(
                branch.owned_levels(),
                branch.inherited_layers(),
                covered_from,
                flush_watermark,
            ),
            "durable rows have an intra-table gap in the flush watermark interval despite range coverage",
        );
    }
    ranges_cover
}

/// #3804: the exclusive lower bound of the versions the flush-watermark
/// coverage check needs a durable row for. The interval starts above the
/// trusted checkpoint watermark, which the checkpoint covers, and rises to
/// just below the retained-history floor, since a version below the floor
/// needs no row (`coverage_lower_bound_above_floor`).
///
/// A recorded snapshot without a trusted watermark was lost (a lossy open).
/// Rows at or below its watermark may have lived only in that snapshot, so a
/// version missing from the tables is no proof of a prune. The floor then
/// exempts nothing, and when the tables fall short the lossy fallback replays
/// the log from the start.
pub(crate) fn flush_coverage_lower_bound(
    recorded_snapshot: Option<u64>,
    trusted_checkpoint_watermark: Option<CommitVersion>,
    retained_history_floor: Option<CommitVersion>,
) -> CommitVersion {
    let checkpoint_watermark = trusted_checkpoint_watermark.unwrap_or(CommitVersion::ZERO);
    if recorded_snapshot.is_some() && trusted_checkpoint_watermark.is_none() {
        return checkpoint_watermark;
    }
    coverage_lower_bound_above_floor(checkpoint_watermark, retained_history_floor)
}

fn manifest_snapshot_watermark(
    facts: &super::LifecycleDurableAssemblyFacts,
) -> LifecycleResult<Option<CommitVersion>> {
    facts
        .manifest_snapshot_watermark()
        .map(|watermark| {
            let version = CommitVersion::new(watermark);
            if version == CommitVersion::ZERO {
                return Err(LifecycleError::RecoveryFailed {
                    reason: "manifest snapshot watermark must be nonzero",
                });
            }
            Ok(version)
        })
        .transpose()
}

fn validate_snapshot_watermark(
    container: &SnapshotContainer,
    expected: CommitVersion,
) -> LifecycleResult<()> {
    if container.header().watermark_commit_version() != expected {
        return Err(LifecycleError::RecoveryFailed {
            reason: "snapshot watermark does not match database manifest",
        });
    }
    Ok(())
}

/// Validate checkpoint row watermarks before partitioning by branch.
/// `branch_id` membership validation now happens post-catalog-build in
/// `bootstrap::install_non_seeded_checkpoint_rows`, so unknown / Deleted
/// branches can be rejected against the rebuilt catalog rather than the
/// shell's seeded branch only.
fn validate_checkpoint_rows(watermark: CommitVersion, rows: &[StorageRow]) -> LifecycleResult<()> {
    for row in rows {
        if row.commit_version() > watermark {
            return Err(LifecycleError::RecoveryFailed {
                reason: "checkpoint row commit version exceeds snapshot watermark",
            });
        }
    }
    Ok(())
}

/// Space-reclamation contract §3.2 (slice 12): what recovery does with one
/// non-seeded branch's part of a checkpoint snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BranchRecoveryDisposition {
    /// The snapshot recorded a durable base for the branch and the base is
    /// present: layer the snapshot's delta rows over the manifest (rule 9).
    Combine,
    /// The snapshot recorded a durable base that is now missing: the snapshot's
    /// rows are a delta over a lost base. Discard them and recover only the
    /// branch's WAL-contiguous prefix; record `MissingTableManifestBase`.
    OrphanedDelta,
    /// The snapshot recorded no durable base: its rows are the branch's whole
    /// state (a self-contained full snapshot). Install them as they are.
    FullSnapshot,
    /// The snapshot predates the recorded set: no per-branch verdict, today's
    /// install path decides (a present manifest combines, an absent one leaves
    /// the snapshot rows as they are).
    Unrecorded,
}

/// The single per-branch rule (slice 12). `recorded_durable_base` is the
/// snapshot's verdict for this branch — `None` when the snapshot carries no
/// recorded set at all.
pub(crate) const fn branch_recovery_disposition(
    recorded_durable_base: Option<bool>,
    manifest_present: bool,
) -> BranchRecoveryDisposition {
    match (recorded_durable_base, manifest_present) {
        (None, _) => BranchRecoveryDisposition::Unrecorded,
        (Some(true), true) => BranchRecoveryDisposition::Combine,
        (Some(true), false) => BranchRecoveryDisposition::OrphanedDelta,
        (Some(false), _) => BranchRecoveryDisposition::FullSnapshot,
    }
}

/// Space-reclamation contract §3.2 (slice 12): whether the SEEDED branch's
/// checkpoint rows are an orphaned delta — a delta over a durable base that
/// is now missing. A snapshot that records its durable-base set answers from
/// the record, exactly as bootstrap does for every non-seeded branch
/// (`branch_recovery_disposition`). `flushed_through` cannot stand in for
/// that record once every branch may flush: it is the highest base floor
/// across branches, which a non-seeded branch can own while the seeded branch
/// never flushed (a false orphan). The floor heuristic remains for snapshots
/// older than the section: the recorded floor sits strictly below the
/// watermark (rows above it are in the snapshot; the base below it is gone),
/// or the snapshot carries no seeded rows of its own (everything was in the
/// base).
pub(crate) fn seeded_branch_is_orphaned_delta(
    recorded_durable_base: Option<bool>,
    manifest_present: bool,
    snapshot_watermark: Option<CommitVersion>,
    flush_watermark: Option<CommitVersion>,
    seeded_rows_empty: bool,
) -> bool {
    match branch_recovery_disposition(recorded_durable_base, manifest_present) {
        BranchRecoveryDisposition::Combine | BranchRecoveryDisposition::FullSnapshot => false,
        BranchRecoveryDisposition::OrphanedDelta => true,
        BranchRecoveryDisposition::Unrecorded => {
            !manifest_present
                && match (snapshot_watermark, flush_watermark) {
                    (Some(snapshot), Some(flush)) => flush < snapshot || seeded_rows_empty,
                    _ => false,
                }
        }
    }
}

pub(crate) fn recovery_health_from_faults(
    request: &LifecycleRecoveryRequest,
    faults: Vec<RecoveryFault>,
) -> LifecycleResult<RecoveryHealth> {
    if faults.is_empty() {
        return Ok(RecoveryHealth::Healthy);
    }
    if request.strictness() == RecoveryStrictness::Strict {
        return Err(LifecycleError::RecoveryFailed {
            reason: "strict recovery cannot return degraded health",
        });
    }
    let class = degradation_class_for_faults(&faults);
    RecoveryHealth::degraded(class, faults)
}

fn degradation_class_for_faults(faults: &[RecoveryFault]) -> RecoveryDegradationClass {
    if faults.iter().any(|fault| {
        matches!(
            fault.kind(),
            RecoveryFaultKind::CorruptManifest
                | RecoveryFaultKind::MissingSnapshotObject
                | RecoveryFaultKind::MissingTableObject
                | RecoveryFaultKind::MissingTableManifestBase
                | RecoveryFaultKind::InheritedLayerLoss
                | RecoveryFaultKind::NoManifestFallback
                | RecoveryFaultKind::WalTailRepairFailed
                | RecoveryFaultKind::WalCommittedSuffixMissing
        )
    }) {
        RecoveryDegradationClass::DataLoss
    } else if faults
        .iter()
        .any(|fault| matches!(fault.kind(), RecoveryFaultKind::QuarantineInventoryMismatch))
    {
        RecoveryDegradationClass::Telemetry
    } else {
        RecoveryDegradationClass::PolicyDowngrade
    }
}

fn is_lossy_table_manifest_recovery_error(error: &LifecycleError) -> bool {
    matches!(
        error,
        LifecycleError::TableManifestRecoveryMismatch { .. }
            | LifecycleError::TableManifestBranchInstallFailed { .. }
    )
}

fn table_manifest_recovery_fault_kind(error: &LifecycleError) -> RecoveryFaultKind {
    match error {
        LifecycleError::TableManifestRecoveryMismatch { reason, .. }
            if *reason == "table manifest listed table object is missing"
                || *reason == "table manifest facts do not match table object"
                || *reason == "table manifest listed table object failed validation" =>
        {
            RecoveryFaultKind::MissingTableObject
        }
        LifecycleError::TableManifestBranchInstallFailed { .. } => {
            RecoveryFaultKind::InheritedLayerLoss
        }
        _ => RecoveryFaultKind::CorruptManifest,
    }
}

fn table_manifest_recovery_fault_reason(error: &LifecycleError) -> &'static str {
    match error {
        LifecycleError::TableManifestRecoveryMismatch { reason, .. }
        | LifecycleError::TableManifestBranchInstallFailed { reason, .. } => reason,
        _ => "table manifest recovery failed",
    }
}

fn push_fault(
    faults: &mut Vec<RecoveryFault>,
    max_faults: usize,
    kind: RecoveryFaultKind,
    reason: &'static str,
) -> LifecycleResult<()> {
    if faults.len() == max_faults {
        return Err(LifecycleError::RecoveryFailed {
            reason: "recovery fault limit exceeded",
        });
    }
    faults.push(RecoveryFault::new(kind, reason)?);
    Ok(())
}

fn push_fault_for_branch(
    faults: &mut Vec<RecoveryFault>,
    max_faults: usize,
    kind: RecoveryFaultKind,
    reason: &'static str,
    branch_id: strata_core::BranchId,
) -> LifecycleResult<()> {
    if faults.len() == max_faults {
        return Err(LifecycleError::RecoveryFailed {
            reason: "recovery fault limit exceeded",
        });
    }
    faults.push(RecoveryFault::new(kind, reason)?.with_affected_branch(branch_id));
    Ok(())
}

fn is_quarantine_inventory_mismatch(source: &QuarantineServiceError) -> bool {
    matches!(
        source,
        QuarantineServiceError::Decode { .. }
            | QuarantineServiceError::DatabaseMismatch { .. }
            | QuarantineServiceError::BranchMismatch { .. }
            | QuarantineServiceError::CodecMismatch { .. }
    )
}

fn quarantine_error_object(source: &QuarantineServiceError) -> Option<ObjectName> {
    match source {
        QuarantineServiceError::Decode { object, .. }
        | QuarantineServiceError::DatabaseMismatch { object, .. }
        | QuarantineServiceError::BranchMismatch { object, .. }
        | QuarantineServiceError::CodecMismatch { object, .. } => Some(object.clone()),
        _ => None,
    }
}

/// #3629: whether recovery interprets snapshot sections of `kind`. The
/// section walkers below each pick out their own kind and pass over the rest,
/// so a kind this build does not know would otherwise be dropped in silence —
/// and a clean close truncates the WAL behind its snapshot, so whatever such a
/// section carried would exist nowhere else. Spec §13 rule 6: unknown
/// storage-owned section kinds are rejected.
pub(crate) const fn known_snapshot_section_kind(kind: u8) -> bool {
    matches!(
        kind,
        SNAPSHOT_ROW_SECTION_KIND
            | SNAPSHOT_TIMELINE_SECTION_KIND_LEGACY
            | SNAPSHOT_TIMELINE_SECTION_KIND
            | SNAPSHOT_FLUSHED_BRANCHES_SECTION_KIND
            | SNAPSHOT_TIMELINE_SEGMENTS_SECTION_KIND
    )
}

/// Refuse a snapshot that carries a section kind this build cannot interpret:
/// it was written by a newer format, and opening past it would lose its state.
fn validate_known_section_kinds(sections: &[SnapshotSection]) -> LifecycleResult<()> {
    match sections
        .iter()
        .find(|section| !known_snapshot_section_kind(section.section_kind()))
    {
        Some(unknown) => Err(format_error(FormatError::FutureFormat {
            format: "snapshot section kind",
            version: u32::from(unknown.section_kind()),
            max_supported: u32::from(SNAPSHOT_TIMELINE_SEGMENTS_SECTION_KIND),
        })),
        None => Ok(()),
    }
}

fn format_error(source: FormatError) -> LifecycleError {
    // A snapshot section that fails to decode is malformed durable state, not a
    // transient read failure: recovery cannot succeed on a retry.
    LifecycleError::recovery_corruption_with(
        "snapshot section failed to decode during recovery",
        source,
    )
}

fn snapshot_error(source: SnapshotServiceError) -> LifecycleError {
    let reason = match source {
        SnapshotServiceError::Missing { .. } => "manifest-listed snapshot is missing",
        SnapshotServiceError::Decode { .. } | SnapshotServiceError::Visit { .. } => {
            "snapshot decode failed"
        }
        SnapshotServiceError::CodecMismatch { .. } => "snapshot codec mismatch",
        SnapshotServiceError::DatabaseMismatch { .. } => "snapshot database mismatch",
        SnapshotServiceError::SnapshotIdMismatch { .. } => "snapshot id mismatch",
        _ => "snapshot service failed",
    };
    LifecycleError::lower_layer_with(LifecycleLowerLayer::Service, reason, source)
}

fn wal_error(source: WalServiceError) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::Service,
        "WAL recovery read failed",
        source,
    )
}

/// Classify a WAL read failure encountered during recovery. A decode failure
/// (`Format` — checksum/magic mismatch) means the durable log itself is
/// corrupt, so recovery cannot succeed on a retry: it is a permanent
/// [`LifecycleError::RecoveryCorruption`]. Every other WAL failure (backend IO,
/// listing, publish) may be transient and stays a lower-layer error.
fn wal_recovery_error(source: WalServiceError) -> LifecycleError {
    if source.is_durable_corruption() {
        return LifecycleError::recovery_corruption_with(
            "WAL segment failed to decode during recovery",
            source,
        );
    }
    wal_error(source)
}

fn wal_repair_error(source: WalServiceError) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::Service,
        "WAL latest-tail repair failed",
        source,
    )
}

fn quarantine_error(source: QuarantineServiceError) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::Service,
        "quarantine inventory recovery failed",
        source,
    )
}

fn branch_error(source: crate::branch::error::BranchRuntimeError) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::BranchRuntime,
        "checkpoint install failed",
        source,
    )
}

fn table_runtime_error(source: crate::table::TableRuntimeError) -> LifecycleError {
    LifecycleError::lower_layer_with(
        LifecycleLowerLayer::TableRuntime,
        "invalid recovery table identity",
        source,
    )
}
