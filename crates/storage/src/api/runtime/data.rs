use super::error::{branch_error, commit_error, map_lifecycle_error};
use super::{
    BranchHistoryOptions, BranchId, BranchReadBound, BranchReadView, BranchScanBounds,
    BranchUserKeyBound, CommitAdmissionPressureReason, CommitAdmissionPressureSeverity,
    CommitAdmissionSummary, CommitBatch, CommitDurabilityClass, CommitDurabilitySummary,
    CommitExpectedVersion, CommitSummary, CommitTimelineEntry, CommitTimelineLookup,
    CommitTimelineMiss, CommitTimelineView, CommitVersion, FlushFrozenRequest,
    FlushTableIdentitySeed, FlushTableObjectId, LifecycleStoragePressureReason,
    LifecycleStoragePressureSeverity, LifecycleWriteAdmissionOutcome,
    LifecycleWriteAdmissionStatus, PhysicalKey, PointReadOutcome, PointReadRequest,
    PrefixScanReadRequest, ReadBound, ReadLimit, ResolvedReadBound, RowStorageSpaceId,
    ScanReadOutcome, ScanReadRequest, StorageApiError, StorageApiLowerLayer, StorageApiResult,
    StorageKey, StorageReadRow, StorageRow, StorageSpaceId, StorageValue, Timestamp,
    API_PHYSICAL_SPACE,
};
use crate::api::read::WallClockLookupOutcome;
use crate::api::{CommitTimelineEdge, StorageImmutableSource};
use crate::branch::read::BranchImmutableRowSource;
use crate::observability::perf_trace;
use crate::timeline_index::WallClockResolution;
use std::marker::PhantomData;
use std::sync::Arc;

#[allow(
    clippy::large_types_passed_by_value,
    reason = "the admission outcome is Copy and, on 64-bit targets, sits just over the \
              limit since a suggested materialization carries its branch generation \
              (#3934); the commit path keeps passing it by value"
)]
pub(super) fn map_commit_summary(
    outcome: &crate::commit::CommitOutcome,
    admission: Option<LifecycleWriteAdmissionOutcome>,
) -> StorageApiResult<CommitSummary> {
    let commit_version = outcome
        .commit_version()
        .ok_or(StorageApiError::InvalidRuntimeState {
            reason: "commit did not allocate a commit version",
        })?;
    let commit_timestamp =
        outcome
            .commit_timestamp()
            .ok_or(StorageApiError::InvalidRuntimeState {
                reason: "commit did not allocate a commit timestamp",
            })?;
    let counts = outcome.mutation_counts();
    Ok(CommitSummary::with_commit_facts(
        outcome.branch_id(),
        commit_version,
        commit_timestamp,
        map_commit_durability(outcome.durability()),
        counts.puts(),
        counts.deletes(),
        counts.timeline_rows(),
        matches!(outcome.kind(), crate::commit::CommitOutcomeKind::Visible),
    )
    .with_committed_at(outcome.committed_at())
    .with_admission_summary(map_commit_admission_summary(admission)))
}

#[allow(
    clippy::large_types_passed_by_value,
    reason = "the admission outcome is Copy and, on 64-bit targets, sits just over the \
              limit since a suggested materialization carries its branch generation \
              (#3934); the commit path keeps passing it by value"
)]
pub(super) const fn map_commit_admission_summary(
    admission: Option<LifecycleWriteAdmissionOutcome>,
) -> CommitAdmissionSummary {
    let Some(admission) = admission else {
        return CommitAdmissionSummary::accepted_clean(
            CommitAdmissionPressureSeverity::None,
            CommitAdmissionPressureReason::None,
            false,
        );
    };
    match admission.status() {
        LifecycleWriteAdmissionStatus::AcceptedClean => CommitAdmissionSummary::accepted_clean(
            map_commit_admission_pressure_severity(admission.pressure().severity()),
            map_commit_admission_pressure_reason(admission.pressure().reason()),
            admission.cleared_prior_rejection(),
        ),
        LifecycleWriteAdmissionStatus::AcceptedUnderPressure => {
            CommitAdmissionSummary::accepted_under_pressure(
                map_commit_admission_pressure_reason(admission.pressure().reason()),
                admission.cleared_prior_rejection(),
            )
            .with_inline_maintenance_driven(admission.inline_maintenance_driven())
        }
    }
}

pub(super) const fn map_commit_admission_pressure_severity(
    severity: LifecycleStoragePressureSeverity,
) -> CommitAdmissionPressureSeverity {
    match severity {
        LifecycleStoragePressureSeverity::None => CommitAdmissionPressureSeverity::None,
        LifecycleStoragePressureSeverity::Background => CommitAdmissionPressureSeverity::Background,
        LifecycleStoragePressureSeverity::Urgent => CommitAdmissionPressureSeverity::Urgent,
        LifecycleStoragePressureSeverity::BlockMutatingAdmission => {
            CommitAdmissionPressureSeverity::Blocking
        }
    }
}

pub(super) const fn map_commit_admission_pressure_reason(
    reason: LifecycleStoragePressureReason,
) -> CommitAdmissionPressureReason {
    match reason {
        LifecycleStoragePressureReason::None => CommitAdmissionPressureReason::None,
        LifecycleStoragePressureReason::ActiveMutableBytes => {
            CommitAdmissionPressureReason::ActiveMutableBytes
        }
        LifecycleStoragePressureReason::FrozenBacklog => {
            CommitAdmissionPressureReason::FrozenBacklog
        }
        LifecycleStoragePressureReason::LevelZeroTableBacklog => {
            CommitAdmissionPressureReason::LevelZeroTableBacklog
        }
        LifecycleStoragePressureReason::NonZeroLevelTableBacklog => {
            CommitAdmissionPressureReason::NonZeroLevelTableBacklog
        }
        LifecycleStoragePressureReason::InheritedLayerBacklog => {
            CommitAdmissionPressureReason::InheritedLayerBacklog
        }
        LifecycleStoragePressureReason::MaintenanceQueueBacklog => {
            CommitAdmissionPressureReason::MaintenanceQueueBacklog
        }
    }
}

pub(super) const fn map_commit_durability(
    durability: CommitDurabilityClass,
) -> CommitDurabilitySummary {
    match durability {
        CommitDurabilityClass::NotDurable => CommitDurabilitySummary::NotDurable,
        CommitDurabilityClass::Standard => CommitDurabilitySummary::Standard,
        CommitDurabilityClass::Always => CommitDurabilitySummary::Always,
        CommitDurabilityClass::Uncertain => CommitDurabilitySummary::Uncertain,
    }
}

pub(super) fn physical_key(
    branch_id: BranchId,
    storage_space: &StorageSpaceId,
    key: &StorageKey,
) -> StorageApiResult<PhysicalKey> {
    PhysicalKey::new(
        branch_id,
        API_PHYSICAL_SPACE,
        map_storage_space(storage_space)?,
        key.as_bytes().to_vec(),
    )
    .map_err(|error| {
        StorageApiError::lower_layer_with(
            StorageApiLowerLayer::Branch,
            "physical key construction failed",
            error,
        )
    })
}

pub(super) fn map_storage_space(
    storage_space: &StorageSpaceId,
) -> StorageApiResult<RowStorageSpaceId> {
    let bytes = storage_space.as_bytes();
    let [raw] = bytes else {
        return Err(StorageApiError::InvalidArgument {
            field: "storage_space",
            reason: "storage space must be a single engine-owned byte",
        });
    };
    RowStorageSpaceId::engine(*raw).map_err(|_| StorageApiError::InvalidArgument {
        field: "storage_space",
        reason: "storage space must use an engine-owned id",
    })
}

pub(super) fn read_row_from_storage(row: &StorageRow) -> StorageApiResult<StorageReadRow> {
    let storage_space = StorageSpaceId::new(vec![row.physical_key().storage_space_id().raw()])?;
    let key = StorageKey::new(row.physical_key().user_key().to_vec())?;
    let expires_at = (row.expires_at() != Timestamp::EPOCH).then_some(row.expires_at());
    let value = if row.is_tombstone() {
        None
    } else {
        Some(StorageValue::new(row.value().to_vec()))
    };
    Ok(StorageReadRow::new(
        storage_space,
        key,
        value,
        row.commit_version(),
        row.commit_timestamp(),
        expires_at,
        row.is_tombstone(),
    ))
}

/// B4: the move-based point-read exit — expiry/tombstone checks run on the
/// reference BEFORE this call; the row's key and value Vecs move straight
/// into the public row (no per-read key/value copies). Scan and history
/// paths keep the by-ref builder above.
pub(super) fn point_read_row_from_storage_owned(
    row: StorageRow,
) -> StorageApiResult<StorageReadRow> {
    let (space_id, user_key, value, commit_version, commit_timestamp, expires_at, tombstone) =
        row.into_read_parts();
    let storage_space = StorageSpaceId::new(vec![space_id.raw()])?;
    let key = StorageKey::new(user_key)?;
    let expires_at = (expires_at != Timestamp::EPOCH).then_some(expires_at);
    let value = if tombstone {
        None
    } else {
        Some(StorageValue::new(value))
    };
    Ok(StorageReadRow::new(
        storage_space,
        key,
        value,
        commit_version,
        commit_timestamp,
        expires_at,
        tombstone,
    ))
}

pub(super) fn read_row_from_storage_if_visible(
    row: &StorageRow,
    selected_timestamp: Option<Timestamp>,
) -> StorageApiResult<Option<StorageReadRow>> {
    if row_is_expired_at_selected_frontier(row, selected_timestamp) {
        Ok(None)
    } else {
        read_row_from_storage(row).map(Some)
    }
}

pub(super) fn row_is_expired_at_selected_frontier(
    row: &StorageRow,
    selected_timestamp: Option<Timestamp>,
) -> bool {
    selected_timestamp.is_some_and(|timestamp| {
        !row.is_tombstone() && row.expires_at() != Timestamp::EPOCH && row.expires_at() <= timestamp
    })
}

/// Cap a resolved (versioned) read bound at the visible version `V`, so an off-lock versioned read
/// never observes rows newer than the writer has acknowledged (an `applied_not_visible` commit, or
/// a batch mid-apply on another thread). A no-op when the requested version is already `≤ V`.
/// `resolve_read_bound` always yields `AtVersion` for a versioned request; the other arms are
/// defensive.
///
/// KNOWN GAP (deferred): when the version is capped down (`req > V`, reachable only in
/// `applied_not_visible` with a landed timeline entry), the caller keeps `selected_timestamp` at
/// `req`'s rather than the served version `V`'s — a narrow, conservative TTL-frontier over-hide.
/// The `AtVersion` vs `AtTimestamp` frontier semantics are subtle (for `AtTimestamp` the requested
/// time may be the correct frontier), so the fix is intentionally left to a focused later slice.
pub(super) fn cap_bound_at_visible(bound: BranchReadBound, visible: u64) -> BranchReadBound {
    match bound {
        BranchReadBound::AtVersion(version) => {
            BranchReadBound::at_version(CommitVersion::new(version.as_u64().min(visible)))
        }
        BranchReadBound::Latest => BranchReadBound::at_version(CommitVersion::new(visible)),
        BranchReadBound::AtTimestamp(_) => bound,
    }
}

/// Answers one point read of `key` (a request's physical key) at `bound`
/// from an already loaded published snapshot `view`, whose visible frontier
/// was `visible` when it was loaded. `read_point` loads one view per read;
/// `read_points` loads one per batch (#3582).
#[inline]
pub(super) fn read_point_in_view(
    view: &BranchReadView,
    visible: u64,
    bound: ReadBound,
    key: &PhysicalKey,
) -> StorageApiResult<PointReadOutcome> {
    if bound == ReadBound::Latest {
        let row = view
            .read_point_or_tombstone(
                key,
                BranchReadBound::at_version(CommitVersion::new(visible)),
            )
            .map_err(branch_error)?;
        // B4: the branch row is owned — move its key and value into the
        // public row instead of copying at the boundary.
        let row = row
            .map(|row| point_read_row_from_storage_owned(row.into_storage_row()))
            .transpose()?;
        return Ok(PointReadOutcome::new(row));
    }
    let resolved = resolve_read_bound(view, bound)?;
    let capped = cap_bound_at_visible(resolved.branch_bound, visible);
    let row = match view.read_point(key, capped).map_err(branch_error)? {
        Some(row) => {
            // Expiry is decided on the reference (scalar reads), then the
            // surviving row moves out.
            if row_is_expired_at_selected_frontier(row.row(), resolved.selected_timestamp) {
                None
            } else {
                Some(point_read_row_from_storage_owned(row.into_storage_row())?)
            }
        }
        None => visible_tombstone_at_bound(view, key, capped)?,
    };
    Ok(PointReadOutcome::new(row))
}

/// The answers to a batch of point reads, all from one published snapshot
/// (#3582); see [`StorageRuntime::read_points`](super::StorageRuntime::read_points).
/// Each answer is read when it is pulled, in request order, so a caller can
/// consume one before the next is read: the batch holds one view and its
/// keys, never every row at once. It borrows the runtime, so the runtime
/// cannot close while a batch is still answering.
pub struct PointBatchRead<'r> {
    points: std::vec::IntoIter<(ReadBound, PhysicalKey)>,
    view: Option<(u64, Arc<BranchReadView>)>,
    runtime: PhantomData<&'r ()>,
}

impl PointBatchRead<'_> {
    /// `view` is the loaded `(visible frontier, snapshot)` pair, absent only
    /// for an empty batch.
    pub(super) fn new(
        points: Vec<(ReadBound, PhysicalKey)>,
        view: Option<(u64, Arc<BranchReadView>)>,
    ) -> Self {
        Self {
            points: points.into_iter(),
            view,
            runtime: PhantomData,
        }
    }
}

impl Iterator for PointBatchRead<'_> {
    type Item = StorageApiResult<PointReadOutcome>;

    fn next(&mut self) -> Option<Self::Item> {
        let (bound, key) = self.points.next()?;
        let (visible, view) = self.view.as_ref()?;
        // Timed as the lone `read_point` this answer replaces, less its share
        // of the batch's key validation and snapshot load.
        let read_timer = perf_trace::start_timer();
        let answer = read_point_in_view(view, *visible, bound, &key);
        perf_trace::record_api_read_point_runtime_elapsed(read_timer);
        Some(answer)
    }
}

/// Answers one prefix scan of `prefix` (the request's physical prefix) from
/// an already loaded published snapshot `view`, whose visible frontier was
/// `visible` when it was loaded. Every prefix scan reaches it through a
/// [`BranchReadSnapshot`], whether the snapshot serves one scan or several
/// (#3758).
#[inline]
fn scan_prefix_in_view(
    view: &BranchReadView,
    visible: u64,
    request: &PrefixScanReadRequest,
    prefix: &PhysicalKey,
) -> StorageApiResult<ScanReadOutcome> {
    let bounds = BranchScanBounds::prefix(prefix);
    // The Latest fast path does not apply a version lower bound, so route `after_version`
    // reads through the resolving view path (which honors the bound at selection).
    if matches!(request.bound(), ReadBound::Latest) && request.after_version().is_none() {
        let scan_timer = perf_trace::start_timer();
        let rows = view
            .scan_including_tombstones_visible(
                &bounds,
                BranchReadBound::at_version(CommitVersion::new(visible)),
                request.limit().map(ReadLimit::get),
            )
            .map_err(branch_error)?;
        perf_trace::record_api_scan_runtime_elapsed(scan_timer);
        let map_timer = perf_trace::start_timer();
        let outcome = map_scan_rows(
            rows.iter().map(crate::branch::read::BranchHistoryRow::row),
            request.limit(),
            None,
        );
        perf_trace::record_api_scan_map_elapsed(map_timer);
        return outcome;
    }

    let resolved = resolve_read_bound(view, request.bound())?;
    let capped = cap_bound_at_visible(resolved.branch_bound, visible);
    // #3560: thread the limit into the branch scan, as the Latest arm does. The scan resolves
    // each key at `capped` before counting it and counts against the same TTL frontier
    // `map_scan_rows` filters with, so the page stops early yet maps to exactly the rows the
    // unbounded scan would have produced.
    let rows = view
        .scan_including_tombstones_limited(
            &bounds,
            capped,
            request.after_version(),
            request.limit().map(ReadLimit::get),
            resolved.selected_timestamp,
        )
        .map_err(branch_error)?;
    map_scan_rows(
        rows.iter().map(crate::branch::read::BranchHistoryRow::row),
        request.limit(),
        resolved.selected_timestamp,
    )
}

/// The physical key range a range scan reads: from the request's start key,
/// included, to its end key, excluded, either open when absent.
pub(super) fn scan_range_bounds(request: &ScanReadRequest) -> StorageApiResult<BranchScanBounds> {
    let storage_space = map_storage_space(request.storage_space())?;
    BranchScanBounds::range(
        request.branch_id(),
        API_PHYSICAL_SPACE,
        storage_space,
        request
            .range()
            .start()
            .map_or(BranchUserKeyBound::Unbounded, |key| {
                BranchUserKeyBound::included(key.as_bytes())
            }),
        request
            .range()
            .end()
            .map_or(BranchUserKeyBound::Unbounded, |key| {
                BranchUserKeyBound::excluded(key.as_bytes())
            }),
    )
    .map_err(branch_error)
}

/// Answers one range scan over `bounds` (the request's physical range) from
/// an already loaded published snapshot `view`, whose visible frontier was
/// `visible` when it was loaded. A lone
/// [`StorageRuntime::scan_range`](super::StorageRuntime::scan_range) and a
/// [`BranchReadSnapshot`] both answer through it.
#[inline]
pub(super) fn scan_range_in_view(
    view: &BranchReadView,
    visible: u64,
    request: &ScanReadRequest,
    bounds: &BranchScanBounds,
) -> StorageApiResult<ScanReadOutcome> {
    if matches!(request.bound(), ReadBound::Latest) {
        let scan_timer = perf_trace::start_timer();
        let rows = view
            .scan_including_tombstones_visible(
                bounds,
                BranchReadBound::at_version(CommitVersion::new(visible)),
                request.limit().map(ReadLimit::get),
            )
            .map_err(branch_error)?;
        perf_trace::record_api_scan_runtime_elapsed(scan_timer);
        let map_timer = perf_trace::start_timer();
        let outcome = map_scan_rows(
            rows.iter().map(crate::branch::read::BranchHistoryRow::row),
            request.limit(),
            None,
        );
        perf_trace::record_api_scan_map_elapsed(map_timer);
        return outcome;
    }

    let resolved = resolve_read_bound(view, request.bound())?;
    let capped = cap_bound_at_visible(resolved.branch_bound, visible);
    // #3560: the limit bounds the branch scan, not just the mapping (see `scan_prefix`).
    let rows = view
        .scan_including_tombstones_limited(
            bounds,
            capped,
            None,
            request.limit().map(ReadLimit::get),
            resolved.selected_timestamp,
        )
        .map_err(branch_error)?;
    map_scan_rows(
        rows.iter().map(crate::branch::read::BranchHistoryRow::row),
        request.limit(),
        resolved.selected_timestamp,
    )
}

/// One branch's published snapshot, loaded once, for a read operation made
/// of several reads: every point read, prefix scan and range scan answers
/// from the frontier loaded when the snapshot was taken, so a commit that
/// lands between two of them is visible to every read or to none (#3758,
/// #3782). Each read answers exactly what the lone
/// [`StorageRuntime`](super::StorageRuntime) read of the same request
/// answers at that frontier. It borrows the runtime, so the runtime cannot
/// close while it is held.
pub struct BranchReadSnapshot<'r> {
    branch_id: BranchId,
    visible: u64,
    view: Arc<BranchReadView>,
    runtime: PhantomData<&'r ()>,
}

impl BranchReadSnapshot<'_> {
    /// `visible` and `view` are the frontier and snapshot loaded together.
    pub(super) fn new(branch_id: BranchId, (visible, view): (u64, Arc<BranchReadView>)) -> Self {
        Self {
            branch_id,
            visible,
            view,
            runtime: PhantomData,
        }
    }

    /// Scans one prefix at this snapshot's frontier. A request on another
    /// branch is refused, since the snapshot holds one branch's view.
    pub fn scan_prefix(
        &self,
        request: &PrefixScanReadRequest,
    ) -> StorageApiResult<ScanReadOutcome> {
        self.require_own_branch(request.branch_id())?;
        let prefix = physical_key(
            request.branch_id(),
            request.storage_space(),
            request.prefix(),
        )?;
        scan_prefix_in_view(&self.view, self.visible, request, &prefix)
    }

    /// Reads one point at this snapshot's frontier. A request on another
    /// branch is refused, since the snapshot holds one branch's view.
    pub fn read_point(&self, request: &PointReadRequest) -> StorageApiResult<PointReadOutcome> {
        self.require_own_branch(request.branch_id())?;
        let key = physical_key(request.branch_id(), request.storage_space(), request.key())?;
        read_point_in_view(&self.view, self.visible, request.bound(), &key)
    }

    /// Scans one key range at this snapshot's frontier. A request on another
    /// branch is refused, since the snapshot holds one branch's view.
    pub fn scan_range(&self, request: &ScanReadRequest) -> StorageApiResult<ScanReadOutcome> {
        self.require_own_branch(request.branch_id())?;
        let bounds = scan_range_bounds(request)?;
        scan_range_in_view(&self.view, self.visible, request, &bounds)
    }

    fn require_own_branch(&self, branch_id: BranchId) -> StorageApiResult<()> {
        if branch_id == self.branch_id {
            Ok(())
        } else {
            Err(StorageApiError::InvalidArgument {
                field: "branch_id",
                reason: "a read snapshot reads one branch",
            })
        }
    }
}

pub(super) fn visible_tombstone_at_bound(
    view: &BranchReadView,
    key: &PhysicalKey,
    bound: BranchReadBound,
) -> StorageApiResult<Option<StorageReadRow>> {
    let rows = view
        .history(key, BranchHistoryOptions::all())
        .map_err(branch_error)?;
    for row in rows {
        if !row_matches_read_bound(row.row(), bound) {
            continue;
        }
        if row.row().is_tombstone() {
            // B4: tombstone rows exit by move too.
            return point_read_row_from_storage_owned(row.into_storage_row()).map(Some);
        }
        return Ok(None);
    }
    Ok(None)
}

pub(super) fn row_matches_read_bound(row: &StorageRow, bound: BranchReadBound) -> bool {
    match bound {
        BranchReadBound::Latest => true,
        BranchReadBound::AtVersion(version) => row.commit_version() <= version,
        BranchReadBound::AtTimestamp(timestamp) => row.commit_timestamp() <= timestamp,
    }
}

pub(super) fn map_scan_rows<'a>(
    rows: impl Iterator<Item = &'a StorageRow>,
    limit: Option<ReadLimit>,
    selected_timestamp: Option<Timestamp>,
) -> StorageApiResult<ScanReadOutcome> {
    let mut mapped = Vec::new();
    for row in rows {
        if limit.is_some_and(|limit| mapped.len() >= limit.get()) {
            break;
        }
        if let Some(read_row) = read_row_from_storage_if_visible(row, selected_timestamp)? {
            mapped.push(read_row);
        }
    }
    Ok(ScanReadOutcome::new(mapped))
}

pub(super) fn map_immutable_sources(
    sources: &[BranchImmutableRowSource],
    selected_timestamp: Option<Timestamp>,
) -> StorageApiResult<Vec<StorageImmutableSource>> {
    let mut mapped = Vec::with_capacity(sources.len());
    for source in sources {
        let mut rows = Vec::new();
        for row in source.rows() {
            if let Some(read_row) = read_row_from_storage_if_visible(row.row(), selected_timestamp)?
            {
                rows.push(read_row);
            }
        }
        if rows.is_empty() {
            continue;
        }
        mapped.push(StorageImmutableSource::new(
            source.source_id().to_owned(),
            source.source_branch_id(),
            source.source_generation(),
            source.fork_version_cap(),
            rows,
        ));
    }
    Ok(mapped)
}

/// #3502 Slice A: is `version` below the branch's published MVCC pruning floor?
/// Below-floor versions were pruned — compaction keeps only one below-floor
/// survivor per key (CMP-002) — so an `as_of` below the floor must RAISE rather
/// than serve that survivor, honoring the locked no-clamp/raise temporal
/// contract. The timeline minimum is a separate lower bound enforced by each
/// caller; since `v < max(min, floor)` iff `v < min || v < floor`, this cheap
/// floor-only check composes with it and adds no timeline materialization to
/// the read path. `None` floor = unbounded (nothing pruned).
fn version_below_retained_floor(view: &BranchReadView, version: CommitVersion) -> bool {
    view.retained_history_floor()
        .is_some_and(|floor| version < floor)
}

/// #3588: whether a miss before everything the branch's timeline holds proves
/// the point is before the branch's first commit. Two things stop it: a
/// published retained-history floor, because pruning can shed the earliest
/// commits' stamps; and, on a fork child, a timeline that leaves out the
/// history it inherited. #3766: the index's provenance says which it is
/// (`provenance_proves_history`): an index labelled `UnverifiedFork` does not
/// prove it, even once its inherited rows are materialized. An unproven index
/// leaves the lookup to a scan of the branch's rows, own and inherited, which
/// hold its whole history (#3790).
pub(super) fn timeline_proves_branch_birth(view: &BranchReadView) -> bool {
    view.retained_history_floor().is_none()
        && crate::timeline_index::provenance_proves_history(
            view.retained_timeline()
                .and_then(|(index, _)| index.provenance()),
        )
}

/// #3588: the refusal for a point earlier than anything the branch's timeline
/// holds. When the timeline proves where the branch began, the point is before
/// its first commit, and the retention refusal
/// would send the caller after history that never existed. When it cannot,
/// earlier history may exist that this timeline does not show, and the
/// retention refusal is the honest answer.
pub(super) fn before_timeline_error(
    branch_id: BranchId,
    timeline_proves_birth: bool,
    reason: &'static str,
) -> StorageApiError {
    if timeline_proves_birth {
        outside_timeline(branch_id, CommitTimelineEdge::BeforeFirstCommit, reason)
    } else {
        StorageApiError::TimestampHistoryUnavailable { branch_id, reason }
    }
}

pub(super) const fn outside_timeline(
    branch_id: BranchId,
    edge: CommitTimelineEdge,
    reason: &'static str,
) -> StorageApiError {
    StorageApiError::OutsideCommitTimeline {
        branch_id,
        edge,
        reason,
    }
}

/// #3767: where a version the branch holds no commit at falls against its
/// history. The version clock is shared by every branch, so a branch's own
/// commits skip versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VersionMiss {
    /// Earlier than everything the branch's timeline holds.
    BeforeTimeline,
    /// Later than the branch's latest commit.
    AfterLatestCommit,
    /// Neither: inside the branch's history but not one of its commits
    /// (#3878), above a timeline tip its rows outlive (#2853), or on a branch
    /// with no commits (#3765).
    WithinHistory,
}

/// #3767: classify a version miss against the timeline's earliest commit and
/// the branch's `latest` commit.
pub(super) fn classify_version_miss(
    version: CommitVersion,
    timeline_min: Option<CommitVersion>,
    latest: Option<CommitVersion>,
) -> VersionMiss {
    if latest.is_some_and(|latest| version > latest) {
        VersionMiss::AfterLatestCommit
    } else if timeline_min.is_some_and(|min| version < min) {
        VersionMiss::BeforeTimeline
    } else {
        VersionMiss::WithinHistory
    }
}

/// #3767: the refusal for a version `view`'s branch holds no commit at. As
/// for a time (#3588), a version past the latest commit names that edge, and
/// one before the timeline names the first commit only when `proves_birth`
/// (`timeline_proves_branch_birth`, which no branch with a retained-history
/// floor satisfies). Every other miss keeps the retryable retention refusal.
///
/// The latest commit is the higher of the timeline's tip and the branch's
/// newest row: a version above the tip may be a commit whose mapping was
/// legally shed while its rows survive (#2853), which is not after the latest
/// commit.
pub(super) fn version_miss_error(
    view: &BranchReadView,
    version: CommitVersion,
    timeline: &CommitTimelineView,
    proves_birth: bool,
) -> StorageApiError {
    let bounds = timeline.bounds();
    let latest = bounds.max_version().max(view.facts().max_commit_version());
    let branch_id = view.branch_id();
    match classify_version_miss(version, bounds.min_version(), latest) {
        VersionMiss::AfterLatestCommit => outside_timeline(
            branch_id,
            CommitTimelineEdge::AfterLatestCommit,
            "commit version is after the latest commit on the branch",
        ),
        VersionMiss::BeforeTimeline if proves_birth => outside_timeline(
            branch_id,
            CommitTimelineEdge::BeforeFirstCommit,
            "commit version is before the earliest commit on the branch timeline",
        ),
        VersionMiss::BeforeTimeline | VersionMiss::WithinHistory => {
            StorageApiError::RetainedHistoryUnavailable {
                branch_id,
                reason: "commit version is outside retained timeline history",
            }
        }
    }
}

/// A history bound below the retained-history floor was pruned; one below the
/// timeline is before the first commit when the timeline proves it (#3767). A
/// bound past the latest commit bounds the whole history, so it is not a miss.
pub(super) fn require_version_retained(
    view: &BranchReadView,
    version: CommitVersion,
) -> StorageApiResult<()> {
    if version_below_retained_floor(view, version) {
        return Err(StorageApiError::RetainedHistoryUnavailable {
            branch_id: view.branch_id(),
            reason: "commit version is outside retained history",
        });
    }
    // Before the timeline: a scan behind it seeds the index.
    let proves_birth = timeline_proves_branch_birth(view);
    let timeline = timeline_view_or_index(view)?;
    let below_timeline_minimum = timeline
        .bounds()
        .min_version()
        .is_some_and(|min_version| version < min_version);
    if below_timeline_minimum {
        return Err(version_miss_error(view, version, &timeline, proves_birth));
    }
    Ok(())
}

pub(super) fn resolve_read_bound(
    view: &BranchReadView,
    bound: ReadBound,
) -> StorageApiResult<ResolvedReadBound> {
    match bound {
        ReadBound::Latest => Ok(ResolvedReadBound {
            branch_bound: BranchReadBound::Latest,
            selected_timestamp: None,
        }),
        ReadBound::AtVersion(version) => {
            if version_below_retained_floor(view, version) {
                return Err(StorageApiError::RetainedHistoryUnavailable {
                    branch_id: view.branch_id(),
                    reason: "commit version was pruned below the retained history floor",
                });
            }
            // Before the lookup: its scan fallback seeds the index.
            let proves_birth = timeline_proves_branch_birth(view);
            let Some(selected_timestamp) = timeline_timestamp_for_version(view, version)? else {
                let timeline = timeline_view_or_index(view)?;
                return Err(version_miss_error(view, version, &timeline, proves_birth));
            };
            Ok(ResolvedReadBound {
                branch_bound: BranchReadBound::AtVersion(version),
                selected_timestamp: Some(selected_timestamp),
            })
        }
        ReadBound::AtTimestamp(timestamp) => {
            let proves_birth = timeline_proves_branch_birth(view);
            let lookup = timeline_version_at_or_before(view, timestamp)?;
            match lookup.miss() {
                CommitTimelineMiss::Matched => {
                    let matched_version = lookup.matched_version().ok_or(
                        StorageApiError::TimestampHistoryUnavailable {
                            branch_id: view.branch_id(),
                            reason: "timestamp lookup did not return a retained version",
                        },
                    )?;
                    // #3502 Slice A: a timestamp that resolves to a version
                    // below the pruning floor was pruned — raise rather than
                    // return the below-floor survivor.
                    if version_below_retained_floor(view, matched_version) {
                        return Err(StorageApiError::TimestampHistoryUnavailable {
                            branch_id: view.branch_id(),
                            reason: "timestamp resolves to a version pruned below the retained history floor",
                        });
                    }
                    Ok(ResolvedReadBound {
                        branch_bound: BranchReadBound::AtVersion(matched_version),
                        selected_timestamp: Some(lookup.matched_timestamp().ok_or(
                            StorageApiError::TimestampHistoryUnavailable {
                                branch_id: view.branch_id(),
                                reason: "timestamp lookup did not return a retained timestamp",
                            },
                        )?),
                    })
                }
                CommitTimelineMiss::BeforeRetainedHistory => Err(before_timeline_error(
                    view.branch_id(),
                    proves_birth,
                    "timestamp is before the earliest commit on the branch timeline",
                )),
                // A branch with no commits is not "before its first commit"
                // for a future time, which a later commit makes after-latest
                // or readable, so it keeps the retryable refusal (#3765).
                CommitTimelineMiss::Empty => Err(StorageApiError::TimestampHistoryUnavailable {
                    branch_id: view.branch_id(),
                    reason: "branch timeline has no commits",
                }),
                CommitTimelineMiss::AfterLatestRetained => Err(outside_timeline(
                    view.branch_id(),
                    CommitTimelineEdge::AfterLatestCommit,
                    "timestamp is after the latest commit on the branch timeline",
                )),
            }
        }
    }
}

/// W3.1a: `version_at_or_before` through the retained-timeline index when it
/// can prove equivalence with a scan of this view; otherwise the scan — which
/// then seeds the index so the next caller takes the fast path. Pinned views
/// clamp the index to their captured max commit version; live-snapshot views
/// (whose scans race forward with the shared memtable) serve the index tip.
pub(super) fn timeline_version_at_or_before(
    view: &BranchReadView,
    timestamp: Timestamp,
) -> StorageApiResult<CommitTimelineLookup> {
    let Some((index, live_active)) = view.retained_timeline() else {
        return Ok(timeline_view_from_read_view(view)?.version_at_or_before(timestamp));
    };
    if let Some(lookup) = index.lookup_at_or_before(timestamp, pinned_view_bound(view, live_active))
    {
        return Ok(retained_lookup_to_commit_lookup(timestamp, lookup));
    }
    let scanned = timeline_view_from_read_view(view)?;
    seed_retained_timeline(index, &scanned);
    Ok(scanned.version_at_or_before(timestamp))
}

/// #3112 S3a: resolve a wall-clock instant to a commit boundary.
///
/// Unlike every other timeline lookup here there is **no scan fallback**:
/// `committed_at` is commit-scoped and never written to timeline rows
/// (storage-format spec §10 req 13), so a scan cannot supply it even where the
/// scan itself succeeds. An index that cannot prove exactness therefore
/// refuses — falling through to logical semantics would silently answer a
/// different question than the one asked.
///
/// Each refusal carries its own `reason`, because they are different facts
/// about the store and a client acts on them differently: retry later, widen
/// the window, or stop asking in wall-clock terms on this branch.
pub(super) fn timeline_resolve_wall_clock(
    view: &BranchReadView,
    instant: Timestamp,
) -> StorageApiResult<WallClockLookupOutcome> {
    let unavailable = |reason: &'static str| StorageApiError::TimestampHistoryUnavailable {
        branch_id: view.branch_id(),
        reason,
    };
    let Some((index, live_active)) = view.retained_timeline() else {
        return Err(unavailable(
            "wall-clock history is unavailable on this branch",
        ));
    };
    let resolution = index
        .resolve_wall_clock(instant, pinned_view_bound(view, live_active))
        .ok_or_else(|| unavailable("wall-clock history is unavailable on this branch"))?;
    match resolution {
        WallClockResolution::Matched(entry) => Ok(WallClockLookupOutcome::new(
            entry.commit_version(),
            entry.commit_timestamp(),
            entry
                .committed_at()
                .ok_or_else(|| unavailable("resolved commit carries no wall-clock instant"))?,
        )),
        WallClockResolution::AfterLatestDated => Err(outside_timeline(
            view.branch_id(),
            CommitTimelineEdge::AfterLatestCommit,
            "wall-clock instant is after the latest dated commit",
        )),
        WallClockResolution::BeforeDatedWithUndatedPrefix => Err(outside_timeline(
            view.branch_id(),
            CommitTimelineEdge::UndatedHistory,
            "wall-clock instant is before the first dated commit; earlier history is undated",
        )),
        // Resolution answers only from a proven index, never a scan, so the
        // order of this check against the lookup does not matter here.
        WallClockResolution::BeforeDatedHistory => Err(before_timeline_error(
            view.branch_id(),
            timeline_proves_branch_birth(view),
            "wall-clock instant is before the first dated commit",
        )),
        WallClockResolution::NoDatedHistory => Err(outside_timeline(
            view.branch_id(),
            CommitTimelineEdge::UndatedHistory,
            "branch has no commits carrying a wall-clock instant",
        )),
        // As for a logical time on an empty branch (#3765).
        WallClockResolution::NoCommits => Err(unavailable("branch has no commits")),
        // #3798: commits recovered from their rows carry no instant.
        WallClockResolution::AmongUndatedCommits => Err(outside_timeline(
            view.branch_id(),
            CommitTimelineEdge::UndatedHistory,
            "wall-clock instant falls among commits that record no wall-clock instant",
        )),
    }
}

/// #3112 S4: the wall-clock instants for a batch of commit versions.
///
/// Instants live only in the retained-timeline index, so an unproven index
/// yields all-unknown rather than an error: history itself is still perfectly
/// readable, only its dates are missing. That is a weaker failure than a
/// wall-clock `as_of`, which refuses — asking "when did this happen" and
/// getting "unknown" is a usable answer; asking "what did it look like then"
/// and getting the wrong commit is not.
pub(super) fn timeline_committed_at_for_versions(
    view: &BranchReadView,
    versions: &[CommitVersion],
) -> Vec<Option<Timestamp>> {
    let unknown = || vec![None; versions.len()];
    let Some((index, live_active)) = view.retained_timeline() else {
        return unknown();
    };
    index
        .committed_at_for_versions(versions, pinned_view_bound(view, live_active))
        .unwrap_or_else(unknown)
}

/// W3.1a: `timestamp_for_version` with the same index-or-scan-and-seed shape.
pub(super) fn timeline_timestamp_for_version(
    view: &BranchReadView,
    version: CommitVersion,
) -> StorageApiResult<Option<Timestamp>> {
    let Some((index, live_active)) = view.retained_timeline() else {
        return Ok(timeline_view_from_read_view(view)?.timestamp_for_version(version));
    };
    match index.timestamp_for_version(version, pinned_view_bound(view, live_active)) {
        crate::timeline_index::RetainedVersionLookup::Found(timestamp) => {
            return Ok(Some(timestamp));
        }
        crate::timeline_index::RetainedVersionLookup::Absent => return Ok(None),
        crate::timeline_index::RetainedVersionLookup::Unproven => {}
    }
    let scanned = timeline_view_from_read_view(view)?;
    seed_retained_timeline(index, &scanned);
    Ok(scanned.timestamp_for_version(version))
}

/// W3.1c: materialize a `CommitTimelineView` for the cold public timeline
/// surfaces (lookups, bounds, fork-at-timestamp). Index-first: commits no
/// longer write timeline rows, so a provably complete index is the ONLY
/// current source; the scan remains exact for testkit views and legacy
/// pre-elision rows, and seeds the index when it runs.
pub(super) fn timeline_view_or_index(
    view: &BranchReadView,
) -> StorageApiResult<CommitTimelineView> {
    if let Some((index, live_active)) = view.retained_timeline() {
        if let Some(entries) = index.materialized_entries(pinned_view_bound(view, live_active)) {
            let entries = entries
                .iter()
                .map(|entry| {
                    CommitTimelineEntry::new(
                        view.branch_id(),
                        entry.commit_version(),
                        entry.commit_timestamp(),
                    )
                    .map_err(commit_error)
                })
                .collect::<StorageApiResult<Vec<_>>>()?;
            return Ok(CommitTimelineView::from_entries(view.branch_id(), entries));
        }
        let scanned = timeline_view_from_read_view(view)?;
        seed_retained_timeline(index, &scanned);
        return Ok(scanned);
    }
    timeline_view_from_read_view(view)
}

/// A pinned view answers as of its captured facts; an empty branch pins to
/// version zero (an empty index prefix), matching an empty scan.
fn pinned_view_bound(view: &BranchReadView, live_active: bool) -> Option<CommitVersion> {
    if live_active {
        None
    } else {
        Some(
            view.facts()
                .max_commit_version()
                .unwrap_or(CommitVersion::ZERO),
        )
    }
}

fn retained_lookup_to_commit_lookup(
    query_timestamp: Timestamp,
    lookup: crate::timeline_index::RetainedTimelineLookup,
) -> CommitTimelineLookup {
    use crate::timeline_index::RetainedTimelineLookup as Retained;
    match lookup {
        Retained::Matched(entry) => CommitTimelineLookup::from_retained_parts(
            query_timestamp,
            Some((entry.commit_version(), entry.commit_timestamp())),
            CommitTimelineMiss::Matched,
        ),
        Retained::AfterLatestRetained(entry) => CommitTimelineLookup::from_retained_parts(
            query_timestamp,
            Some((entry.commit_version(), entry.commit_timestamp())),
            CommitTimelineMiss::AfterLatestRetained,
        ),
        Retained::BeforeRetainedHistory => CommitTimelineLookup::from_retained_parts(
            query_timestamp,
            None,
            CommitTimelineMiss::BeforeRetainedHistory,
        ),
        Retained::Empty => CommitTimelineLookup::from_retained_parts(
            query_timestamp,
            None,
            CommitTimelineMiss::Empty,
        ),
    }
}

/// The scan covers the branch's own rows and those its inherited layers serve,
/// so the index proves its whole history (#3790).
fn seed_retained_timeline(
    index: &std::sync::Arc<crate::timeline_index::RetainedCommitTimeline>,
    scanned: &CommitTimelineView,
) {
    let entries = scanned
        .entries_by_version()
        .iter()
        .map(|entry| {
            crate::timeline_index::RetainedTimelineEntry::new(
                entry.commit_version(),
                entry.commit_timestamp(),
            )
        })
        .collect::<Vec<_>>();
    index.seed_from_scan(&entries, crate::timeline_index::TimelineProvenance::OwnRows);
}

pub(super) fn timeline_view_from_read_view(
    view: &BranchReadView,
) -> StorageApiResult<CommitTimelineView> {
    // #3519: W3.1c elided the COMMIT_TIMELINE rows, so the version→timestamp
    // facts now live on the branch's data rows (and, when captured, a
    // checkpoint timeline group). Rebuild the timeline from the branch's own
    // rows — exact for its own retained history — rather than scanning the
    // now-empty timeline space, which fabricated an empty view and made every
    // as_of read of a flushed-but-uncheckpointed commit raise
    // `RetainedHistoryUnavailable` even under KeepAll, where nothing was pruned.
    // #3790: and from the rows its inherited layers serve, so a fork child's
    // rebuild holds the history it inherited too.
    let stamps = view.commit_timestamps().map_err(branch_error)?;
    let mut entries = Vec::with_capacity(stamps.len());
    for (version, timestamp) in stamps {
        entries.push(
            CommitTimelineEntry::new(view.branch_id(), version, timestamp).map_err(commit_error)?,
        );
    }
    Ok(CommitTimelineView::from_entries(view.branch_id(), entries))
}

pub(super) fn map_api_commit_batch(
    batch: &CommitBatch,
    timestamp_base: Timestamp,
    timestamp_policy: crate::commit::CommitTimestampPolicy,
    durability: crate::commit::CommitDurabilityMode,
) -> StorageApiResult<crate::commit::CommitBatch> {
    let mut mutations = Vec::with_capacity(batch.mutations().len());
    for mutation in batch.mutations() {
        match mutation {
            crate::api::CommitMutation::Put {
                storage_space,
                key,
                value,
                ttl,
            } => mutations.push(crate::commit::CommitMutation::put(
                physical_key(batch.branch_id(), storage_space, key)?,
                value.as_bytes().to_vec(),
                map_expiry(timestamp_base, *ttl)?,
                crate::commit::CommitRetentionHint::Append,
            )),
            crate::api::CommitMutation::Delete { storage_space, key } => {
                mutations.push(crate::commit::CommitMutation::delete(physical_key(
                    batch.branch_id(),
                    storage_space,
                    key,
                )?));
            }
        }
    }

    let mut cas_set = Vec::with_capacity(batch.conditions().len());
    for condition in batch.conditions() {
        let expected = match condition.expected() {
            CommitExpectedVersion::Absent => crate::commit::CommitObservedVersion::Missing,
            CommitExpectedVersion::Present(version) => {
                crate::commit::CommitObservedVersion::Present(version)
            }
        };
        cas_set.push(crate::commit::CommitCasFact::new(
            physical_key(
                batch.branch_id(),
                condition.storage_space(),
                condition.key(),
            )?,
            expected,
        ));
    }

    let conflict_validation =
        if batch.options().conflict_check_required() || !batch.conditions().is_empty() {
            crate::commit::CommitConflictValidationMode::Validate
        } else {
            crate::commit::CommitConflictValidationMode::Skip
        };
    let options = crate::commit::CommitBatchOptions::new(
        durability,
        conflict_validation,
        crate::commit::CommitDuplicateKeyPolicy::Reject,
        timestamp_policy,
        crate::commit::CommitOrigin::StorageRuntime,
    )
    .with_committed_at(batch.options().committed_at());
    Ok(crate::commit::CommitBatch::mutating(
        batch.branch_id(),
        mutations,
        crate::commit::CommitValidationFacts::new(Vec::new(), cas_set),
        options,
    ))
}

pub(super) fn map_expiry(
    timestamp: Timestamp,
    ttl: Option<std::time::Duration>,
) -> StorageApiResult<crate::commit::CommitExpiry> {
    let Some(ttl) = ttl else {
        return Ok(crate::commit::CommitExpiry::None);
    };
    if ttl.is_zero() {
        return Err(StorageApiError::InvalidArgument {
            field: "ttl",
            reason: "ttl duration must be greater than zero",
        });
    }
    let ttl_micros =
        u64::try_from(ttl.as_micros()).map_err(|_| StorageApiError::InvalidArgument {
            field: "ttl",
            reason: "ttl duration is too large",
        })?;
    let expires_at = timestamp
        .as_micros()
        .checked_add(ttl_micros)
        .map(Timestamp::from_micros)
        .ok_or(StorageApiError::InvalidArgument {
            field: "ttl",
            reason: "ttl expiration overflows timestamp",
        })?;
    Ok(crate::commit::CommitExpiry::At(expires_at))
}

pub(super) fn flush_request_for_boundary(
    branch_id: BranchId,
) -> StorageApiResult<FlushFrozenRequest> {
    FlushFrozenRequest::new(
        branch_id,
        None,
        FlushTableIdentitySeed::new(format!("storage-boundary-flush-{branch_id}"))
            .map_err(map_lifecycle_error)?,
        FlushTableObjectId::new(format!("storage-boundary-flush-{branch_id}"))
            .map_err(map_lifecycle_error)?,
    )
    .map_err(map_lifecycle_error)
}

#[cfg(test)]
mod tests {
    use super::{
        classify_version_miss, row_is_expired_at_selected_frontier, CommitVersion, PhysicalKey,
        StorageRow, Timestamp, VersionMiss,
    };
    use crate::branch::read::row_counts_toward_visible_limit;
    use crate::row::StorageSpaceId as RowStorageSpaceId;

    fn key() -> PhysicalKey {
        PhysicalKey::new(
            super::super::StorageRuntime::default_branch_id_for_test(),
            "default".to_owned(),
            RowStorageSpaceId::engine(0x20).expect("engine storage space"),
            b"k".to_vec(),
        )
        .expect("valid physical key")
    }

    fn put(expires_at: u64) -> StorageRow {
        StorageRow::put(
            key(),
            CommitVersion::new(1),
            Timestamp::from_micros(10),
            Timestamp::from_micros(expires_at),
            b"v".to_vec(),
        )
    }

    fn tombstone() -> StorageRow {
        StorageRow::tombstone(key(), CommitVersion::new(1), Timestamp::from_micros(10))
    }

    /// #3767 truth table for `classify_version_miss`: both edges are strict, a
    /// missing bound proves no edge, and a version above the timeline's tip but
    /// not above `latest` is no edge either.
    #[test]
    fn classify_version_miss_truth_table() {
        let v = |version| Some(CommitVersion::new(version));
        let cases = [
            (0, v(1), v(9), VersionMiss::BeforeTimeline),
            (4, v(5), v(9), VersionMiss::BeforeTimeline),
            (5, v(5), v(9), VersionMiss::WithinHistory),
            (7, v(5), v(9), VersionMiss::WithinHistory),
            (9, v(5), v(9), VersionMiss::WithinHistory),
            (10, v(5), v(9), VersionMiss::AfterLatestCommit),
            (u64::MAX, v(5), v(9), VersionMiss::AfterLatestCommit),
            // Rows without a timeline: only the after edge is provable.
            (0, None, v(9), VersionMiss::WithinHistory),
            (10, None, v(9), VersionMiss::AfterLatestCommit),
            // No commits at all (#3765).
            (0, None, None, VersionMiss::WithinHistory),
            (u64::MAX, None, None, VersionMiss::WithinHistory),
        ];
        for (version, timeline_min, latest, expected) in cases {
            assert_eq!(
                classify_version_miss(CommitVersion::new(version), timeline_min, latest),
                expected,
                "version {version}, min {timeline_min:?}, latest {latest:?}"
            );
        }
    }

    /// #3560 truth table for the branch scan's limit count (see `row_counts_toward_visible_limit`).
    #[test]
    fn row_counts_toward_visible_limit_truth_table() {
        let at = |micros| Some(Timestamp::from_micros(micros));
        let cases: [(&str, StorageRow, Option<Timestamp>, bool); 7] = [
            ("tombstone, no frontier", tombstone(), None, false),
            ("tombstone, frontier", tombstone(), at(50), false),
            ("live, no frontier, expired-looking", put(20), None, true),
            ("live, no expiry, frontier", put(0), at(50), true),
            ("live, expires after frontier", put(51), at(50), true),
            ("live, expires at frontier", put(50), at(50), false),
            ("live, expired before frontier", put(20), at(50), false),
        ];
        for (name, row, frontier, counts) in cases {
            assert_eq!(
                row_counts_toward_visible_limit(&row, frontier),
                counts,
                "{name}"
            );
        }
    }

    /// The coupling the limited historical scan relies on: every row the branch scan counts toward
    /// the limit is one `map_scan_rows` keeps at the same frontier. Were it not, the scan could
    /// stop on rows the mapping then drops and return a short page.
    #[test]
    fn a_counted_row_is_never_dropped_by_the_scan_mapping() {
        let frontiers = [None, Some(Timestamp::from_micros(50))];
        let rows = [tombstone(), put(0), put(20), put(50), put(51)];
        for frontier in frontiers {
            for row in &rows {
                if row_counts_toward_visible_limit(row, frontier) {
                    assert!(
                        !row_is_expired_at_selected_frontier(row, frontier),
                        "counted row {row:?} dropped at {frontier:?}"
                    );
                }
            }
        }
    }
}
