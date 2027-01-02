//! Adapter from engine persistence plans to the storage crate.

use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard};

use strata_core::BranchId;
use strata_core::{CommitVersion, Timestamp};
use strata_storage::api::{
    BranchAction, BranchCleanupSummary as StorageBranchCleanupSummary,
    BranchGeneration as StorageBranchGeneration, BranchOutcome as StorageBranchOutcome,
    BranchReadSnapshot, BranchRequest, BranchStatus as StorageBranchStatus,
    BranchSummary as StorageBranchSummary, CommitBatch, CommitDurabilitySummary,
    CommitInstantsRequest, CommitMutation, CommitOptions, CommitTimelineEdge, HistoryReadRequest,
    ImmutableSourceScanReadRequest, PointReadOutcome, PointReadRequest, PrefixScanReadRequest,
    ReadBound, ReadLimit, ScanRange, ScanReadOutcome, ScanReadRequest, StorageApiError,
    StorageApiErrorClass, StorageBudgetPolicy, StorageBudgetSource, StorageCachePreheatPolicy,
    StorageCloseSummary, StorageDurabilityPolicy, StorageImmutableSource, StorageKey,
    StorageMemoryBudget, StorageOpenDisposition, StorageOpenOptions, StorageReadRow,
    StorageRuntime, StorageRuntimeState, StorageSpaceId, StorageValue, TimelineBoundsRequest,
    WallClockLookupRequest,
};
use strata_storage::api::{
    DiagnosticsDetail, DiagnosticsOutcome, DiagnosticsRequest, DiagnosticsScope,
    MaintenanceRequest, MaintenanceScope,
    MaintenanceSummaryStatus as StorageMaintenanceSummaryStatus, MaintenanceTask,
    StorageMaintenanceSchedulingPolicy,
};

use crate::branch::catalog::{DEFAULT_BRANCH_GENERATION, SYSTEM_BRANCH_ID};
use crate::commit::CommitOutcome;
use crate::diagnostics::{size_limit_details, with_size_suffix, EngineError, ErrorDetail};
use crate::time_compat::{SystemTime, UNIX_EPOCH};

use super::fault::FaultOp;
#[cfg(any(test, feature = "testkit"))]
use super::fault::{CorruptionSchedule, FaultSchedule, RowCorruption, StorageFaultKind};
use super::writer::{BranchWriter, BranchWriters};
use super::{CommitPlan, ReadSelector, RowAddress, RowClass, RowMutation};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PersistenceOpenTarget {
    Cache,
    /// A durable directory, its commit durability, and the storage test
    /// seams a `testkit` build selected (all `None` in production).
    DurableLocal(PathBuf, crate::api::DurabilityMode, StorageTestSeams),
}

/// The storage-level test seams a durable open carries (space-reclamation
/// contract §3.5). Every field is `None` in production: the background
/// scheduler and storage's default WAL segment size.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct StorageTestSeams {
    /// The maintenance scheduling policy (`None` = the background scheduler).
    pub(crate) scheduling: Option<StorageMaintenanceSchedulingPolicy>,
    /// The WAL segment size in bytes (`None` = storage's default).
    pub(crate) wal_segment_size: Option<u64>,
}

/// The storage test seams the `testkit` options selected, when the seams are
/// compiled in; production builds always answer the default (no seam).
#[cfg(any(test, feature = "testkit"))]
pub(crate) fn storage_test_seams(
    options: &crate::api::DurableLocalOpenOptions,
) -> StorageTestSeams {
    StorageTestSeams {
        scheduling: options
            .maintenance_scheduling_for_test()
            .map(|scheduling| match scheduling {
                crate::api::MaintenanceScheduling::Background => {
                    StorageMaintenanceSchedulingPolicy::Background
                }
                crate::api::MaintenanceScheduling::DeterministicInline => {
                    StorageMaintenanceSchedulingPolicy::DeterministicInline
                }
            }),
        wal_segment_size: wal_segment_size_seam(options),
    }
}

#[cfg(feature = "testkit")]
const fn wal_segment_size_seam(options: &crate::api::DurableLocalOpenOptions) -> Option<u64> {
    options.wal_segment_size_for_test()
}

/// Engine unit tests without `testkit` link storage without its segment-size
/// seam, so the seam is absent there.
#[cfg(all(test, not(feature = "testkit")))]
const fn wal_segment_size_seam(_options: &crate::api::DurableLocalOpenOptions) -> Option<u64> {
    None
}

/// The `testkit` seams are compiled out: production always runs the
/// background scheduler with storage's default segment size.
#[cfg(not(any(test, feature = "testkit")))]
pub(crate) fn storage_test_seams(
    _options: &crate::api::DurableLocalOpenOptions,
) -> StorageTestSeams {
    StorageTestSeams::default()
}

/// Apply the WAL segment-size seam to the storage open options.
#[cfg(feature = "testkit")]
fn apply_wal_segment_size_seam(
    options: StorageOpenOptions,
    wal_segment_size: Option<u64>,
) -> StorageOpenOptions {
    match wal_segment_size {
        Some(bytes) => options.with_wal_segment_size_for_test(bytes),
        None => options,
    }
}

/// Without `testkit` storage has no segment-size seam; the value is always
/// `None` there.
#[cfg(not(feature = "testkit"))]
const fn apply_wal_segment_size_seam(
    options: StorageOpenOptions,
    _wal_segment_size: Option<u64>,
) -> StorageOpenOptions {
    options
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PersistenceOpenSummary {
    created: bool,
    durable: bool,
    memory_budget_source: MemoryBudgetSource,
}

/// Engine-owned mirror of the storage budget provenance (#2905): consumers of
/// the engine never see storage types.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryBudgetSource {
    /// The caller set a memory budget explicitly.
    Explicit {
        /// The explicit total, in bytes.
        total_bytes: u64,
    },
    /// Derived at open from host memory (25% of usable memory, clamped to `[1 MiB, 8 GiB]`).
    DerivedFromHost {
        /// The derived total, in bytes.
        total_bytes: u64,
        /// The usable host memory the derivation started from (the smaller of
        /// available memory and the cgroup limit), in bytes.
        usable_host_bytes: u64,
    },
    /// The fixed built-in default (the host reported no memory facts, or a deterministic open).
    FixedDefault {
        /// The fixed default total, in bytes.
        total_bytes: u64,
    },
}

impl MemoryBudgetSource {
    /// The resolved total, whatever its provenance.
    #[must_use]
    pub const fn total_bytes(self) -> u64 {
        match self {
            Self::Explicit { total_bytes }
            | Self::DerivedFromHost { total_bytes, .. }
            | Self::FixedDefault { total_bytes } => total_bytes,
        }
    }

    const fn from_storage(source: StorageBudgetSource) -> Self {
        match source {
            StorageBudgetSource::Explicit { total_bytes } => Self::Explicit { total_bytes },
            StorageBudgetSource::DerivedFromHost {
                total_bytes,
                usable_host_bytes,
            } => Self::DerivedFromHost {
                total_bytes,
                usable_host_bytes,
            },
            StorageBudgetSource::FixedDefault { total_bytes } => Self::FixedDefault { total_bytes },
            // Storage's enum is non_exhaustive; an unknown future provenance is
            // reported as the fixed default rather than failing the open.
            _ => Self::FixedDefault {
                total_bytes: source.total_bytes(),
            },
        }
    }
}

impl PersistenceOpenSummary {
    #[must_use]
    pub(crate) const fn memory_budget_source(self) -> MemoryBudgetSource {
        self.memory_budget_source
    }

    #[must_use]
    pub(crate) const fn created(self) -> bool {
        self.created
    }

    #[must_use]
    pub(crate) const fn durable(self) -> bool {
        self.durable
    }
}

/// The host wall-clock instant to stamp on a commit as `committed_at` (UTC
/// epoch micros), or `None` when the clock is before the Unix epoch or overflows
/// `u64` micros (never in practice). Read through the wasm-safe `time_compat`
/// shim. It is never the MVCC clock — `committed_at` never affects ordering or
/// visibility (#3112). Determinism for the IDL tooling is handled downstream by
/// masking `committed_at` (a genuinely volatile value); an injectable clock for
/// replay determinism lands with the durable slice (S2/S3).
fn sample_committed_at() -> Option<Timestamp> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_micros()).ok())
        .map(Timestamp::from_micros)
}

pub(crate) struct StoragePersistence {
    runtime: StorageRuntime<'static>,
    durable: bool,
    /// Armed by artifact import replay: the NEXT commit is stamped with
    /// this timestamp (consumed exactly once). See `crate::artifact`.
    ///
    /// Behind a lock so `commit` can consume it through `&self` (#3126).
    /// Arming stays `&mut self` deliberately — see `arm_replay_commit_timestamp`.
    replay_commit_timestamp: Mutex<Option<Timestamp>>,
    /// Held during multi-branch import setup: any commit without a one-shot
    /// replay timestamp (branch and space bookkeeping) is stamped with this
    /// value so structural writes never advance the floor past the content
    /// that replays next. Not consumed; cleared explicitly. See #3070.
    replay_structural_timestamp: Mutex<Option<Timestamp>>,
    /// One writer per branch (#3782): a write operation holds its branch's
    /// writer from its first read to its last commit, and `commit` requires
    /// it. See `persistence/writer.rs`.
    branch_writers: BranchWriters,
    #[cfg(any(test, feature = "testkit"))]
    faults: FaultSchedule,
    #[cfg(any(test, feature = "testkit"))]
    corruption: CorruptionSchedule,
    /// Rows handed to the engine by scan verbs since the last reset — the
    /// storage work a paginated read actually did, so a test can assert a
    /// page costs page-sized work rather than a whole-prefix walk (#3458,
    /// #3473, #3489).
    #[cfg(any(test, feature = "testkit"))]
    scanned_rows: std::sync::atomic::AtomicU64,
    /// The most rows one scan verb call has handed the engine since the last
    /// reset — what a read holds per page, so a test can assert a read that
    /// walks a whole prefix does it a page at a time (#3904).
    #[cfg(any(test, feature = "testkit"))]
    largest_scan: std::sync::atomic::AtomicU64,
    /// Writes that found their branch's writer held and had to wait for it,
    /// so the concurrency conformance harness can tell a write queued behind
    /// a paused one from a write still running.
    #[cfg(any(test, feature = "testkit"))]
    writer_waits: std::sync::atomic::AtomicU64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PersistenceBranchStatus {
    Active,
    Deleted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PersistenceBranchParent {
    source_branch_id: BranchId,
    fork_version: CommitVersion,
}

impl PersistenceBranchParent {
    pub(crate) const fn fork_version(self) -> CommitVersion {
        self.fork_version
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PersistenceBranchSummary {
    branch_id: BranchId,
    generation: u64,
    status: PersistenceBranchStatus,
    parent: Option<PersistenceBranchParent>,
    created_at: Option<CommitVersion>,
    deleted_at: Option<CommitVersion>,
    state_revision: u64,
}

impl PersistenceBranchSummary {
    pub(crate) const fn generation(self) -> u64 {
        self.generation
    }

    pub(crate) const fn status(self) -> PersistenceBranchStatus {
        self.status
    }

    pub(crate) const fn parent(self) -> Option<PersistenceBranchParent> {
        self.parent
    }

    pub(crate) const fn created_at(self) -> Option<CommitVersion> {
        self.created_at
    }

    pub(crate) const fn deleted_at(self) -> Option<CommitVersion> {
        self.deleted_at
    }

    pub(crate) const fn state_revision(self) -> u64 {
        self.state_revision
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PersistenceBranchCleanup {
    removed_refs: usize,
    releasable_tables: usize,
    protected_tables: usize,
}

impl PersistenceBranchCleanup {
    pub(crate) const fn removed_refs(self) -> usize {
        self.removed_refs
    }

    pub(crate) const fn releasable_tables(self) -> usize {
        self.releasable_tables
    }

    pub(crate) const fn protected_tables(self) -> usize {
        self.protected_tables
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PersistenceBranchOutcome {
    branch: PersistenceBranchSummary,
    generation_before: Option<u64>,
    generation_after: Option<u64>,
    source_branch_id: Option<BranchId>,
    fork_version: Option<CommitVersion>,
    fork_timestamp: Option<Timestamp>,
    cleanup: Option<PersistenceBranchCleanup>,
}

impl PersistenceBranchOutcome {
    pub(crate) const fn branch(&self) -> PersistenceBranchSummary {
        self.branch
    }

    pub(crate) const fn generation_before(&self) -> Option<u64> {
        self.generation_before
    }

    pub(crate) const fn generation_after(&self) -> Option<u64> {
        self.generation_after
    }

    pub(crate) const fn fork_version(&self) -> Option<CommitVersion> {
        self.fork_version
    }

    pub(crate) const fn fork_timestamp(&self) -> Option<Timestamp> {
        self.fork_timestamp
    }

    pub(crate) const fn cleanup(&self) -> Option<PersistenceBranchCleanup> {
        self.cleanup
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PersistenceReadRow {
    key: Vec<u8>,
    value: Option<Vec<u8>>,
    commit_version: CommitVersion,
    commit_timestamp: Timestamp,
    tombstone: bool,
}

impl PersistenceReadRow {
    fn from_storage(row: &StorageReadRow) -> Self {
        Self {
            key: row.key().as_bytes().to_vec(),
            value: row.value().map(|value| value.as_bytes().to_vec()),
            commit_version: row.commit_version(),
            commit_timestamp: row.commit_timestamp(),
            tombstone: row.is_tombstone(),
        }
    }

    /// B4: the move-based twin for point reads — key and value Vecs move
    /// across the crate boundary instead of being re-copied. Scan and
    /// history paths keep the by-ref constructor above.
    fn from_storage_owned(row: StorageReadRow) -> Self {
        let (key, value, commit_version, commit_timestamp, tombstone) = row.into_read_parts();
        Self {
            key: key.into_bytes(),
            value: value.map(StorageValue::into_bytes),
            commit_version,
            commit_timestamp,
            tombstone,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(key: Vec<u8>, value: Option<Vec<u8>>, tombstone: bool) -> Self {
        Self {
            key,
            value,
            commit_version: CommitVersion::new(1),
            commit_timestamp: Timestamp::from_micros(1),
            tombstone,
        }
    }

    pub(crate) fn key(&self) -> &[u8] {
        &self.key
    }

    pub(crate) fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    pub(crate) const fn commit_version(&self) -> CommitVersion {
        self.commit_version
    }

    pub(crate) const fn commit_timestamp(&self) -> Timestamp {
        self.commit_timestamp
    }

    pub(crate) const fn is_tombstone(&self) -> bool {
        self.tombstone
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PersistenceImmutableSource {
    source_id: String,
    source_branch_id: BranchId,
    source_generation: CommitVersion,
    fork_version_cap: Option<CommitVersion>,
    rows: Vec<PersistenceReadRow>,
}

impl PersistenceImmutableSource {
    fn from_storage(source: &StorageImmutableSource) -> Self {
        Self {
            source_id: source.source_id().to_owned(),
            source_branch_id: source.source_branch_id(),
            source_generation: source.source_generation(),
            fork_version_cap: source.fork_version_cap(),
            rows: source
                .rows()
                .iter()
                .map(PersistenceReadRow::from_storage)
                .collect(),
        }
    }

    pub(crate) fn source_id(&self) -> &str {
        &self.source_id
    }

    pub(crate) const fn source_branch_id(&self) -> BranchId {
        self.source_branch_id
    }

    pub(crate) const fn source_generation(&self) -> CommitVersion {
        self.source_generation
    }

    #[allow(dead_code)]
    pub(crate) const fn fork_version_cap(&self) -> Option<CommitVersion> {
        self.fork_version_cap
    }

    pub(crate) fn rows(&self) -> &[PersistenceReadRow] {
        &self.rows
    }
}

/// One branch's storage snapshot for a read operation made of several reads
/// (#3758, #3782): every point read, prefix scan and range scan answers from
/// the frontier loaded when the view was taken, so a commit that lands
/// between two of them is visible to every read or to none. Each read answers
/// what the same [`StoragePersistence`] read answers at that frontier and
/// passes the fault seam as that read does. A read of another branch is
/// refused.
pub(crate) struct PersistenceReadView<'a> {
    persistence: &'a StoragePersistence,
    snapshot: BranchReadSnapshot<'a>,
}

impl PersistenceReadView<'_> {
    fn read_row(
        &self,
        address: RowAddress,
        selector: ReadSelector,
    ) -> Result<Option<PersistenceReadRow>, EngineError> {
        self.persistence
            .read_row_with(address, selector, |request| {
                self.snapshot.read_point(request)
            })
    }

    fn scan_prefix(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        prefix: Vec<u8>,
        selector: ReadSelector,
        limit: Option<usize>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.persistence.scan_rows(limit, |limit| {
            let request = prefix_scan_request(branch_id, row_class, prefix, selector, limit, None)?;
            self.snapshot
                .scan_prefix(&request)
                .map_err(map_storage_error)
        })
    }

    fn scan_range(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        selector: ReadSelector,
        limit: Option<usize>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.persistence.scan_rows(limit, |limit| {
            let request = scan_range_request(branch_id, row_class, start, end, selector, limit)?;
            self.snapshot
                .scan_range(&request)
                .map_err(map_storage_error)
        })
    }
}

/// Where a capability service's reads are answered (#3782): storage as it is
/// at each read, or one [`PersistenceReadView`]. A service reads live; a read
/// operation made of several reads runs against a view, so it answers from
/// one snapshot. Writes read live, under their branch's writer.
#[derive(Clone, Copy)]
pub(crate) enum RowReads<'a> {
    Live(&'a StoragePersistence),
    View(&'a PersistenceReadView<'a>),
}

impl RowReads<'_> {
    pub(crate) fn read_row(
        &self,
        address: RowAddress,
        selector: ReadSelector,
    ) -> Result<Option<PersistenceReadRow>, EngineError> {
        match self {
            Self::Live(persistence) => persistence.read_row(address, selector),
            Self::View(view) => view.read_row(address, selector),
        }
    }

    pub(crate) fn scan_prefix(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        prefix: Vec<u8>,
        selector: ReadSelector,
        limit: Option<usize>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        match self {
            Self::Live(persistence) => {
                persistence.scan_prefix(branch_id, row_class, prefix, selector, limit)
            }
            Self::View(view) => view.scan_prefix(branch_id, row_class, prefix, selector, limit),
        }
    }

    pub(crate) fn scan_range(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        selector: ReadSelector,
        limit: Option<usize>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        match self {
            Self::Live(persistence) => {
                persistence.scan_range(branch_id, row_class, start, end, selector, limit)
            }
            Self::View(view) => view.scan_range(branch_id, row_class, start, end, selector, limit),
        }
    }
}

/// Borrows a replay-timestamp cell, recovering from poisoning.
///
/// The cell holds an `Option<Timestamp>` and no invariant a panic could break,
/// so a panicking caller must not make replay permanently unusable for the rest
/// of the process.
fn replay(cell: &Mutex<Option<Timestamp>>) -> MutexGuard<'_, Option<Timestamp>> {
    cell.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl StoragePersistence {
    /// Waits until no other thread writes `branch_id`, then holds its writer
    /// (#3782). A write operation takes this first, before any read, and
    /// keeps it until its last commit; `commit` requires it.
    pub(crate) fn begin_write(&self, branch_id: BranchId) -> BranchWriter {
        self.branch_writers.acquire(branch_id, || {
            #[cfg(any(test, feature = "testkit"))]
            self.writer_waits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        })
    }

    /// Writes that have waited for a held branch writer so far.
    #[cfg(test)]
    pub(crate) fn writer_waits_for_test(&self) -> u64 {
        self.writer_waits.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How many `op` persistence calls have reached the fault seam so far.
    #[cfg(test)]
    pub(crate) fn persistence_calls_for_test(&self, op: FaultOp) -> u64 {
        self.faults.calls(op)
    }

    /// Whether some thread holds `branch_id`'s writer right now.
    #[cfg(test)]
    pub(crate) fn branch_writer_is_held_for_test(&self, branch_id: BranchId) -> bool {
        self.branch_writers.is_held(branch_id)
    }

    /// Whether `branch_id` still has a writer lock, held or not (#3785).
    #[cfg(test)]
    pub(crate) fn branch_writer_is_tracked_for_test(&self, branch_id: BranchId) -> bool {
        self.branch_writers.tracks(branch_id)
    }

    /// Commits `plan` under its own branch's writer, for tests that write
    /// rows directly rather than through a service.
    #[cfg(test)]
    pub(crate) fn commit_for_test(&self, plan: &CommitPlan) -> Result<CommitOutcome, EngineError> {
        let writer = self.begin_write(plan.branch_id());
        self.commit(&writer, plan)
    }

    #[cfg(test)]
    pub(crate) fn open(
        target: PersistenceOpenTarget,
    ) -> Result<(Self, PersistenceOpenSummary), EngineError> {
        Self::open_with_budget(target, None, None, None, crate::api::CachePreheat::WhenIdle)
    }

    pub(crate) fn open_with_budget(
        target: PersistenceOpenTarget,
        memory_budget_bytes: Option<u64>,
        data_block_bytes: Option<u32>,
        version_retention_window: Option<u64>,
        cache_preheat: crate::api::CachePreheat,
    ) -> Result<(Self, PersistenceOpenSummary), EngineError> {
        let (runtime, summary, durable) = match target {
            PersistenceOpenTarget::Cache => {
                let options =
                    apply_memory_budget(StorageOpenOptions::cache(), memory_budget_bytes)?;
                let outcome = StorageRuntime::open(options).map_err(map_storage_error)?;
                let (runtime, summary) = outcome.into_parts();
                (runtime, summary, false)
            }
            PersistenceOpenTarget::DurableLocal(path, durability, seams) => {
                let policy = match durability {
                    crate::api::DurabilityMode::Standard => StorageDurabilityPolicy::Standard,
                    crate::api::DurabilityMode::Always => StorageDurabilityPolicy::Always,
                };
                let mut options = apply_memory_budget(
                    StorageOpenOptions::durable_local(policy),
                    memory_budget_bytes,
                )?;
                if let Some(bytes) = data_block_bytes {
                    // B2: durable-only data-block byte target (see options doc).
                    options = options.with_data_block_bytes(bytes);
                }
                // #3502: durable-only MVCC version pruning opt-in. `None` keeps
                // every version (the default); `Some(window)` retains versions
                // newer than the head-relative floor and prunes older ones in
                // compaction, publishing a retained-history floor.
                options = options.with_version_retention_window(version_retention_window);
                // C2: durable-only idle cache preheat (cache mode has no
                // disk-resident tables to warm from).
                options = options.with_cache_preheat_policy(match cache_preheat {
                    crate::api::CachePreheat::WhenIdle => StorageCachePreheatPolicy::WhenIdle,
                    crate::api::CachePreheat::Disabled => StorageCachePreheatPolicy::Disabled,
                });
                // Test seam only (space-reclamation contract §3.5): production
                // passes `None` and keeps storage's background scheduler.
                if let Some(scheduling) = seams.scheduling {
                    options = options.with_maintenance_scheduling_policy(scheduling);
                }
                options = apply_wal_segment_size_seam(options, seams.wal_segment_size);
                let outcome = StorageRuntime::open_durable_local_with_options(path, options)
                    .map_err(map_storage_error)?;
                let (runtime, summary) = outcome.into_parts();
                (runtime, summary, true)
            }
        };
        let created = matches!(summary.disposition(), StorageOpenDisposition::Created);
        let memory_budget_source = MemoryBudgetSource::from_storage(summary.budget_source());
        Ok((
            Self {
                runtime,
                durable,
                replay_commit_timestamp: Mutex::new(None),
                replay_structural_timestamp: Mutex::new(None),
                branch_writers: BranchWriters::default(),
                #[cfg(any(test, feature = "testkit"))]
                faults: FaultSchedule::default(),
                #[cfg(any(test, feature = "testkit"))]
                corruption: CorruptionSchedule::default(),
                #[cfg(any(test, feature = "testkit"))]
                scanned_rows: std::sync::atomic::AtomicU64::new(0),
                #[cfg(any(test, feature = "testkit"))]
                largest_scan: std::sync::atomic::AtomicU64::new(0),
                #[cfg(any(test, feature = "testkit"))]
                writer_waits: std::sync::atomic::AtomicU64::new(0),
            },
            PersistenceOpenSummary {
                created,
                durable,
                memory_budget_source,
            },
        ))
    }

    /// Runs a test hook armed for `op`, then returns an injected fault for
    /// `op` as a mapped engine error, if a test armed one.
    #[cfg(any(test, feature = "testkit"))]
    fn guard_fault(&self, op: FaultOp) -> Result<(), EngineError> {
        self.faults.run_hook(op);
        if let Some(error) = self.faults.take(op) {
            return Err(map_storage_error(error));
        }
        Ok(())
    }

    /// Production builds carry no fault schedule, so this is a no-op. The
    /// `unused_self`/`unnecessary_wraps` relaxations are intentional: the method
    /// must keep the same `self.guard_fault(op)?` call shape as the test build so
    /// callers need no `cfg` branching.
    #[cfg(not(any(test, feature = "testkit")))]
    #[allow(clippy::unused_self, clippy::unnecessary_wraps)]
    fn guard_fault(&self, _op: FaultOp) -> Result<(), EngineError> {
        Ok(())
    }

    /// Arms a storage fault that fires after `skip` matching persistence calls.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn arm_storage_fault(&self, op: FaultOp, kind: StorageFaultKind, skip: usize) {
        self.faults.arm(op, kind, skip);
    }

    /// Arms a closure that runs at the fault seam of the persistence call that
    /// follows `skip` matching ones (see `FaultSchedule::arm_hook`).
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn arm_hook(&self, op: FaultOp, skip: usize, hook: Box<dyn FnOnce() + Send>) {
        self.faults.arm_hook(op, skip, hook);
    }

    /// Arms a content corruption applied to the rows the next matching read
    /// returns (after `skip` matching reads pass). The read still succeeds; its
    /// rows come back corrupted, so the engine's decoders run on the real path.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn arm_row_corruption(&self, op: FaultOp, corruption: RowCorruption, skip: usize) {
        self.corruption.arm(op, corruption, skip);
    }

    /// Applies an armed corruption to a batch of just-read rows, if one is due.
    #[cfg(any(test, feature = "testkit"))]
    fn corrupt_rows(&self, op: FaultOp, rows: &mut [PersistenceReadRow]) {
        if let Some(corruption) = self.corruption.take(op) {
            for row in rows.iter_mut() {
                corruption.apply(&mut row.key, &mut row.value);
            }
        }
    }

    /// Counts rows a scan verb handed to the engine (see `scanned_rows`).
    #[cfg(any(test, feature = "testkit"))]
    fn record_scanned_rows(&self, rows: usize) {
        let rows = u64::try_from(rows).unwrap_or(u64::MAX);
        self.scanned_rows
            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
        self.largest_scan
            .fetch_max(rows, std::sync::atomic::Ordering::Relaxed);
    }

    /// Production builds keep no scan counter, so this is a no-op — the call
    /// shape matches the test build so scan verbs need no `cfg` branching.
    #[cfg(not(any(test, feature = "testkit")))]
    #[allow(clippy::unused_self)]
    const fn record_scanned_rows(&self, _rows: usize) {}

    /// Rows scan verbs have handed to the engine since the last reset.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn scanned_rows_for_test(&self) -> u64 {
        self.scanned_rows.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The most rows one scan verb call handed the engine since the last
    /// reset.
    #[cfg(test)]
    pub(crate) fn largest_scan_for_test(&self) -> u64 {
        self.largest_scan.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Zeroes the scanned-row counters so a test can measure one operation.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn reset_scanned_rows_for_test(&self) {
        self.scanned_rows
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.largest_scan
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// Production builds carry no corruption schedule, so this is a no-op — the
    /// call shape matches the test build so read paths need no `cfg` branching.
    #[cfg(not(any(test, feature = "testkit")))]
    #[allow(clippy::unused_self)]
    fn corrupt_rows(&self, _op: FaultOp, _rows: &mut [PersistenceReadRow]) {}

    pub(crate) fn create_system_branch_for_new_database(&mut self) -> Result<(), EngineError> {
        self.ensure_branch_created(SYSTEM_BRANCH_ID, DEFAULT_BRANCH_GENERATION)
    }

    pub(crate) fn ensure_branch_created(
        &mut self,
        branch_id: BranchId,
        generation: u64,
    ) -> Result<(), EngineError> {
        if self.branch_exists(branch_id)? {
            return Ok(());
        }
        let request = BranchRequest::new(
            branch_id,
            BranchAction::Create,
            Some(StorageBranchGeneration::new(generation)),
        );
        match self.runtime.branch(&request) {
            Ok(_) | Err(StorageApiError::BranchAlreadyExists { .. }) => Ok(()),
            Err(error) => Err(map_storage_error(error)),
        }
    }

    pub(crate) fn branch_exists(&self, branch_id: BranchId) -> Result<bool, EngineError> {
        let request = BranchRequest::new(branch_id, BranchAction::Describe, None);
        match self.runtime.branch(&request) {
            Ok(outcome) => Ok(outcome
                .branch()
                .is_some_and(|branch| branch.status() == StorageBranchStatus::Active)),
            Err(StorageApiError::BranchNotFound { .. }) => Ok(false),
            Err(error) => Err(map_storage_error(error)),
        }
    }

    /// The generation storage holds for `branch_id`, live or deleted, or
    /// `None` when it holds no record of it (ARCH-019).
    pub(crate) fn branch_generation(
        &self,
        branch_id: BranchId,
    ) -> Result<Option<u64>, EngineError> {
        Ok(self
            .stored_branch(branch_id)?
            .map(|(generation, _)| generation))
    }

    /// The generation storage holds `branch_id` live at, or `None` when it
    /// holds no live branch there (ARCH-019).
    pub(crate) fn live_branch_generation(
        &self,
        branch_id: BranchId,
    ) -> Result<Option<u64>, EngineError> {
        Ok(self
            .stored_branch(branch_id)?
            .and_then(|(generation, live)| live.then_some(generation)))
    }

    /// Storage's generation for `branch_id` and whether the branch is live.
    /// Like [`Self::branch_exists`] it reads past the fault seam: it is a fact
    /// the caller checks, not an operation a fault schedule counts.
    fn stored_branch(&self, branch_id: BranchId) -> Result<Option<(u64, bool)>, EngineError> {
        let request = BranchRequest::new(branch_id, BranchAction::Describe, None);
        match self.runtime.branch(&request) {
            Ok(outcome) => Ok(outcome.branch().map(|branch| {
                (
                    branch.generation().as_u64(),
                    branch.status() == StorageBranchStatus::Active,
                )
            })),
            Err(StorageApiError::BranchNotFound { .. }) => Ok(None),
            Err(error) => Err(map_storage_error(error)),
        }
    }

    pub(crate) fn create_branch(
        &mut self,
        branch_id: BranchId,
        generation: u64,
    ) -> Result<PersistenceBranchOutcome, EngineError> {
        self.branch_action(
            branch_id,
            BranchAction::Create,
            Some(StorageBranchGeneration::new(generation)),
        )
    }

    pub(crate) fn describe_branch(
        &self,
        branch_id: BranchId,
    ) -> Result<PersistenceBranchSummary, EngineError> {
        let outcome = self.branch_action(branch_id, BranchAction::Describe, None)?;
        Ok(outcome.branch())
    }

    /// The most-recent committed version and timestamp on a branch's timeline, or
    /// `(None, None)` when the branch has no committed history.
    ///
    /// Promotion recovery uses this to learn whether a target branch's data
    /// commit landed before a crash: a version higher than the pre-promote
    /// baseline means the data committed and the merge edge should be finalized.
    pub(crate) fn branch_timeline_head(
        &self,
        branch_id: BranchId,
    ) -> Result<(Option<CommitVersion>, Option<Timestamp>), EngineError> {
        let outcome = self
            .runtime
            .timeline_bounds(TimelineBoundsRequest::new(branch_id))
            .map_err(map_storage_error)?;
        Ok((outcome.max_version(), outcome.max_timestamp()))
    }

    /// #3112 S3a: resolve a wall-clock instant to the LOGICAL commit timestamp
    /// a time-travel read should run at.
    ///
    /// Returning the logical timestamp — rather than threading a wall-clock
    /// bound down the read path — is what keeps `as_of_time` exactly
    /// equivalent to an `as_of` at the resolved value. Every temporal rule
    /// already locked (at-or-before, greatest-version-wins on ties, MVCC
    /// visibility at the frontier, tombstone and TTL handling) is inherited
    /// rather than restated, so the two forms cannot drift apart.
    pub(crate) fn resolve_wall_clock(
        &self,
        branch_id: BranchId,
        instant: Timestamp,
    ) -> Result<Timestamp, EngineError> {
        let outcome = self
            .runtime
            .resolve_wall_clock(WallClockLookupRequest::new(branch_id, instant))
            .map_err(map_storage_error)?;
        Ok(outcome.timestamp())
    }

    /// #3112 S4: the wall-clock instants for a batch of commit versions, in
    /// the order asked.
    ///
    /// Instants are commit-scoped, so a row cannot carry its own — history
    /// joins them here instead. An unknown instant is reported as `None`
    /// rather than failing: the history row is exact either way, and a date
    /// the branch cannot vouch for is better shown as absent than guessed.
    pub(crate) fn committed_at_for_versions(
        &self,
        branch_id: BranchId,
        versions: &[CommitVersion],
    ) -> Result<Vec<Option<Timestamp>>, EngineError> {
        if versions.is_empty() {
            return Ok(Vec::new());
        }
        self.runtime
            .commit_instants(&CommitInstantsRequest::new(branch_id, versions.to_vec()))
            .map_err(map_storage_error)
    }

    pub(crate) fn fork_branch_current(
        &mut self,
        branch_id: BranchId,
        source: BranchId,
        generation: u64,
    ) -> Result<PersistenceBranchOutcome, EngineError> {
        self.branch_action(
            branch_id,
            BranchAction::ForkCurrent { source },
            Some(StorageBranchGeneration::new(generation)),
        )
    }

    pub(crate) fn fork_branch_at_version(
        &mut self,
        branch_id: BranchId,
        source: BranchId,
        version: CommitVersion,
        generation: u64,
    ) -> Result<PersistenceBranchOutcome, EngineError> {
        self.branch_action(
            branch_id,
            BranchAction::ForkAtVersion { source, version },
            Some(StorageBranchGeneration::new(generation)),
        )
    }

    pub(crate) fn fork_branch_at_timestamp(
        &mut self,
        branch_id: BranchId,
        source: BranchId,
        timestamp: Timestamp,
        generation: u64,
    ) -> Result<PersistenceBranchOutcome, EngineError> {
        self.branch_action(
            branch_id,
            BranchAction::ForkAtTimestamp { source, timestamp },
            Some(StorageBranchGeneration::new(generation)),
        )
    }

    pub(crate) fn delete_branch(
        &mut self,
        branch_id: BranchId,
        generation: u64,
    ) -> Result<PersistenceBranchOutcome, EngineError> {
        let outcome = self.branch_action(
            branch_id,
            BranchAction::Delete,
            Some(StorageBranchGeneration::new(generation)),
        )?;
        // A deleted branch keeps no writer lock (#3785).
        self.branch_writers.forget_if_idle(branch_id);
        Ok(outcome)
    }

    /// #3156: `&self` because that is what it honestly is — the only reason it
    /// ever took `&mut` was the test-only `guard_fault`, and the storage call
    /// beneath it is `&self`. The branch *mutation* entry points above keep
    /// `&mut self` for now: relaxing writes is a separate change with its own
    /// reviewer question, and a `&mut self` caller may call a `&self` method.
    fn branch_action(
        &self,
        branch_id: BranchId,
        action: BranchAction,
        generation: Option<StorageBranchGeneration>,
    ) -> Result<PersistenceBranchOutcome, EngineError> {
        self.guard_fault(FaultOp::Branch)?;
        let request = BranchRequest::new(branch_id, action, generation);
        let outcome = self.runtime.branch(&request).map_err(map_storage_error)?;
        map_branch_outcome(&outcome)
    }

    /// Arms the next commit with an explicit replay timestamp (consumed
    /// exactly once by [`Self::commit`]).
    ///
    /// **`&mut self` is deliberate, not a technical requirement.** The field is
    /// behind a lock, so `&self` would compile. But this is *ambient* state
    /// consumed by whichever commit happens next, and once `commit` takes
    /// `&self` (#3126) a concurrent writer could consume a timestamp armed for
    /// someone else. Requiring exclusivity to arm means replay state can only
    /// be established by a holder that excludes all other writers — which is
    /// exactly what `Database::import_branch_artifact(&mut self, …)` is.
    ///
    /// If this ever needs to be armed without exclusivity, the honest fix is to
    /// thread the timestamp through the commit call rather than to relax this
    /// signature.
    pub(crate) fn arm_replay_commit_timestamp(&mut self, timestamp: Timestamp) {
        *replay(&self.replay_commit_timestamp) = Some(timestamp);
    }

    /// Holds (or clears with `None`) the structural replay timestamp used for
    /// import setup commits that carry no one-shot timestamp. See #3070.
    ///
    /// `&mut self` for the same reason as [`Self::arm_replay_commit_timestamp`].
    pub(crate) fn set_replay_structural_timestamp(&mut self, timestamp: Option<Timestamp>) {
        *replay(&self.replay_structural_timestamp) = timestamp;
    }

    /// Commits `plan` to the branch `writer` holds. The writer is the proof
    /// that nothing else commits to the branch between this write's reads and
    /// this commit (#3782).
    pub(crate) fn commit(
        &self,
        writer: &BranchWriter,
        plan: &CommitPlan,
    ) -> Result<CommitOutcome, EngineError> {
        assert_eq!(
            writer.branch_id(),
            plan.branch_id(),
            "a commit is made under its own branch's writer"
        );
        self.guard_fault(FaultOp::Commit)?;
        let mut mutations = Vec::with_capacity(plan.mutations().len());
        for mutation in plan.mutations() {
            mutations.push(to_storage_mutation(mutation)?);
        }
        // A per-item replay timestamp (consumed once) wins; otherwise a held
        // structural timestamp (branch/space setup during import) keeps those
        // bookkeeping commits from advancing the floor past the content that
        // replays next. Neither set ⇒ ordinary generated allocation. See #3070.
        let replay_timestamp = replay(&self.replay_commit_timestamp)
            .take()
            .or_else(|| *replay(&self.replay_structural_timestamp));
        let mut options = CommitOptions::default();
        if let Some(generation) = plan.expected_generation() {
            options = options.with_expected_generation(StorageBranchGeneration::new(generation));
        }
        // Stamp the wall-clock instant only on ordinary generated commits. A
        // replayed/imported commit has no authentic wall-clock here (its
        // original instant is recovered in S2), so it is left unknown rather
        // than backdated to now (#3112).
        if replay_timestamp.is_none() {
            if let Some(committed_at) = sample_committed_at() {
                options = options.with_committed_at(committed_at);
            }
        }
        let batch =
            CommitBatch::new(plan.branch_id(), mutations, options).map_err(map_storage_error)?;
        let summary = match replay_timestamp {
            Some(timestamp) => self
                .runtime
                .commit_at(&batch, timestamp)
                .map_err(map_storage_error)?,
            None => self.runtime.commit(&batch).map_err(map_storage_error)?,
        };
        Ok(CommitOutcome::new(
            summary.commit_version(),
            summary.commit_timestamp(),
            summary.put_count(),
            summary.delete_count(),
            commit_durability(summary.durability()),
        )
        .with_committed_at(summary.committed_at()))
    }

    pub(crate) fn read(
        &self,
        address: RowAddress,
        selector: ReadSelector,
    ) -> Result<Option<Vec<u8>>, EngineError> {
        Ok(self
            .read_row(address, selector)?
            .and_then(|row| (!row.is_tombstone()).then_some(row))
            .and_then(|row| row.value().map(<[u8]>::to_vec)))
    }

    pub(crate) fn read_row(
        &self,
        address: RowAddress,
        selector: ReadSelector,
    ) -> Result<Option<PersistenceReadRow>, EngineError> {
        self.read_row_with(address, selector, |request| {
            self.runtime.read_point(request)
        })
    }

    /// What every point read shares around the storage call `read`: the fault
    /// seam, the row mapping and the read-corruption injector.
    fn read_row_with(
        &self,
        address: RowAddress,
        selector: ReadSelector,
        read: impl FnOnce(&PointReadRequest) -> Result<PointReadOutcome, StorageApiError>,
    ) -> Result<Option<PersistenceReadRow>, EngineError> {
        self.guard_fault(FaultOp::Read)?;
        let outcome = read(&point_read_request(address, selector)?).map_err(map_storage_error)?;
        let mut row = outcome
            .into_row()
            .map(PersistenceReadRow::from_storage_owned);
        if let Some(inner) = row.as_mut() {
            self.corrupt_rows(FaultOp::Read, std::slice::from_mut(inner));
        }
        Ok(row)
    }

    /// Reads several rows of one branch from one storage snapshot, so every
    /// answer comes from one version: a commit that lands while the batch
    /// runs is visible to every row or to none (#3582). Answers come in the
    /// order of `addresses` and each is read when it is pulled, so a caller
    /// that decodes each answer before pulling the next holds one row at a
    /// time. Each answer then passes the fault seam as one point read.
    ///
    /// Every address is on `branch_id`. A batch with no address still checks
    /// `selector` on that branch, as one point read through the fault seam,
    /// so a position outside the branch's history fails an empty batch as it
    /// fails a full one (#3763). An unpinned empty batch needs only the
    /// branch's published snapshot, which every catalog branch has.
    pub(crate) fn read_rows(
        &self,
        branch_id: BranchId,
        addresses: Vec<RowAddress>,
        selector: ReadSelector,
    ) -> Result<
        impl Iterator<Item = Result<Option<PersistenceReadRow>, EngineError>> + '_,
        EngineError,
    > {
        debug_assert!(
            addresses
                .iter()
                .all(|address| address.branch_id() == branch_id),
            "every address of a row batch is on its branch"
        );
        if addresses.is_empty() {
            self.guard_fault(FaultOp::Read)?;
            self.runtime
                .validate_read_bound(branch_id, storage_read_bound(selector))
                .map_err(map_storage_error)?;
        }
        let requests = addresses
            .into_iter()
            .map(|address| point_read_request(address, selector))
            .collect::<Result<Vec<_>, _>>()?;
        let answers = self
            .runtime
            .read_points(requests)
            .map_err(map_storage_error)?;
        Ok(answers.map(move |answer| {
            self.guard_fault(FaultOp::Read)?;
            let mut row = answer
                .map_err(map_storage_error)?
                .into_row()
                .map(PersistenceReadRow::from_storage_owned);
            if let Some(inner) = row.as_mut() {
                self.corrupt_rows(FaultOp::Read, std::slice::from_mut(inner));
            }
            Ok(row)
        }))
    }

    pub(crate) fn read_history(
        &self,
        address: &RowAddress,
        include_tombstones: bool,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.guard_fault(FaultOp::Read)?;
        let request = HistoryReadRequest::new(
            address.branch_id(),
            storage_space(address)?,
            storage_key(address)?,
        )
        .include_tombstones(include_tombstones);
        let outcome = self
            .runtime
            .read_history(&request)
            .map_err(map_storage_error)?;
        Ok(outcome
            .rows()
            .iter()
            .map(PersistenceReadRow::from_storage)
            .collect())
    }

    pub(crate) fn scan_prefix(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        prefix: Vec<u8>,
        selector: ReadSelector,
        limit: Option<usize>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.scan_prefix_inner(branch_id, row_class, prefix, selector, limit, None)
    }

    /// Scan a prefix returning only rows whose committed version is strictly greater than
    /// `after_version` — i.e. the "active delta" written after a watermark. Lets a caller that
    /// already holds covering index artifacts skip re-reading the sealed rows.
    pub(crate) fn scan_prefix_after_version(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        prefix: Vec<u8>,
        selector: ReadSelector,
        limit: Option<usize>,
        after_version: CommitVersion,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.scan_prefix_inner(
            branch_id,
            row_class,
            prefix,
            selector,
            limit,
            Some(after_version),
        )
    }

    fn scan_prefix_inner(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        prefix: Vec<u8>,
        selector: ReadSelector,
        limit: Option<usize>,
        after_version: Option<CommitVersion>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.scan_rows(limit, |limit| {
            let request =
                prefix_scan_request(branch_id, row_class, prefix, selector, limit, after_version)?;
            self.runtime
                .scan_prefix(&request)
                .map_err(map_storage_error)
        })
    }

    /// What every prefix and range scan shares around the storage call
    /// `scan`: the fault seam, the zero-limit answer, the row mapping, the
    /// read-corruption injector and the scanned-row count.
    fn scan_rows(
        &self,
        limit: Option<usize>,
        scan: impl FnOnce(Option<ReadLimit>) -> Result<ScanReadOutcome, EngineError>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.guard_fault(FaultOp::Scan)?;
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let outcome = scan(read_limit(limit)?)?;
        let mut rows: Vec<PersistenceReadRow> = outcome
            .rows()
            .iter()
            .map(PersistenceReadRow::from_storage)
            .collect();
        self.corrupt_rows(FaultOp::Scan, &mut rows);
        self.record_scanned_rows(rows.len());
        Ok(rows)
    }

    /// Loads one storage snapshot of `branch_id` for a read operation made of
    /// several reads, so they all answer from one frontier (#3758, #3782).
    pub(crate) fn read_view(
        &self,
        branch_id: BranchId,
    ) -> Result<PersistenceReadView<'_>, EngineError> {
        let snapshot = self
            .runtime
            .read_snapshot(branch_id)
            .map_err(map_storage_error)?;
        Ok(PersistenceReadView {
            persistence: self,
            snapshot,
        })
    }

    pub(crate) fn scan_range(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        selector: ReadSelector,
        limit: Option<usize>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.scan_rows(limit, |limit| {
            self.runtime
                .scan_range(&scan_range_request(
                    branch_id, row_class, start, end, selector, limit,
                )?)
                .map_err(map_storage_error)
        })
    }

    pub(crate) fn scan_immutable_sources(
        &self,
        branch_id: BranchId,
        row_class: RowClass,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        selector: ReadSelector,
    ) -> Result<Vec<PersistenceImmutableSource>, EngineError> {
        self.guard_fault(FaultOp::Scan)?;
        let outcome = self
            .runtime
            .scan_immutable_sources(&immutable_source_scan_request(
                branch_id, row_class, start, end, selector,
            )?)
            .map_err(map_storage_error)?;
        Ok(outcome
            .sources()
            .iter()
            .map(PersistenceImmutableSource::from_storage)
            .collect())
    }

    pub(crate) fn close(&mut self) -> Result<StorageCloseSummary, EngineError> {
        self.runtime.close().map_err(map_storage_error)
    }

    /// Creation durability barrier: force the just-seeded control plane
    /// durable before the new database is handed to the caller. A checkpoint
    /// syncs the active WAL segment before publishing its snapshot, so the
    /// seed commits stop depending on the user-space WAL staging that a
    /// process kill vaporizes — a store's durable manifest must never
    /// outlive its control plane. Cache targets have nothing to force.
    pub(crate) fn force_creation_durability(&mut self) -> Result<(), EngineError> {
        if !self.durable() {
            return Ok(());
        }
        let summary = self
            .runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Checkpoint,
                MaintenanceScope::Global,
            ))
            .map_err(map_storage_error)?;
        // A deferred or failed creation checkpoint means the seed is NOT
        // durable — silently accepting it would quietly reopen the
        // first-session-kill window. Fail creation loudly instead.
        if summary.status() != StorageMaintenanceSummaryStatus::Completed {
            return Err(EngineError::corruption(
                "data_loss.engine.control_plane_missing",
                "creation durability checkpoint did not complete; the new database's \
                 control plane is not yet durable",
            ));
        }
        // The completed checkpoint IS the barrier: its snapshot is durably
        // published with the seed rows. Follow-up hygiene tasks it enqueued
        // run under the normal scheduler; draining here would only add
        // failure surface to creation.
        Ok(())
    }

    /// The storage diagnostics at the requested tier (space-reclamation
    /// contract §3.5): the one passthrough the engine's storage footprint
    /// rides on. Read-only; the `Audit` tier lists and stats objects.
    pub(crate) fn storage_diagnostics(
        &self,
        scope: DiagnosticsScope,
        detail: DiagnosticsDetail,
    ) -> Result<DiagnosticsOutcome, EngineError> {
        self.runtime
            .diagnostics(DiagnosticsRequest::new(scope).with_detail(detail))
            .map_err(map_storage_error)
    }

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn flush_branch_for_test(
        &mut self,
        branch_id: BranchId,
    ) -> Result<usize, EngineError> {
        self.runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch_id),
            ))
            .map_err(map_storage_error)?;
        let summary = self
            .runtime
            .drain_maintenance()
            .map_err(map_storage_error)?;
        Ok(summary.drained_tasks().saturating_add(1))
    }

    /// #3502 Slice D2: deterministically drive one foreground compaction of a
    /// branch through the storage pruning dispatch, so the engine's opt-in
    /// retention test can prune at a known watermark without racing storage
    /// pressure. Durable-only (pruning is a durable-branch behavior). Gated on
    /// `testkit` (not `test`) because the storage seam it calls is exposed only
    /// through `strata-storage/testkit`, which the engine's own `testkit`
    /// feature pulls in.
    #[cfg(all(feature = "testkit", feature = "localfs"))]
    pub(crate) fn force_branch_compaction_for_test(
        &mut self,
        branch_id: BranchId,
    ) -> Result<(), EngineError> {
        self.runtime
            .force_branch_compaction_for_test(branch_id)
            .map_err(map_storage_error)
    }

    #[must_use]
    pub(crate) const fn durable(&self) -> bool {
        self.durable
    }
}

fn map_branch_outcome(
    outcome: &StorageBranchOutcome,
) -> Result<PersistenceBranchOutcome, EngineError> {
    let branch = outcome.branch().ok_or_else(|| {
        EngineError::corruption(
            "data_loss.engine.branch_catalog",
            "storage branch operation did not return a branch summary",
        )
    })?;
    Ok(PersistenceBranchOutcome {
        branch: map_branch_summary(branch)?,
        generation_before: outcome
            .generation_before()
            .map(StorageBranchGeneration::as_u64),
        generation_after: outcome
            .generation_after()
            .map(StorageBranchGeneration::as_u64),
        source_branch_id: outcome.source_branch_id(),
        fork_version: outcome.fork_version(),
        fork_timestamp: outcome.fork_timestamp(),
        cleanup: outcome.cleanup().map(map_branch_cleanup),
    })
}

fn map_branch_summary(
    summary: StorageBranchSummary,
) -> Result<PersistenceBranchSummary, EngineError> {
    let status = match summary.status() {
        StorageBranchStatus::Active => PersistenceBranchStatus::Active,
        StorageBranchStatus::Deleted => PersistenceBranchStatus::Deleted,
        _ => {
            return Err(EngineError::incompatible_layout(
                "failed_precondition.engine.branch_status",
                "storage branch status is not supported by this engine",
            ))
        }
    };
    let parent = summary.parent().map(|parent| PersistenceBranchParent {
        source_branch_id: parent.source_branch_id(),
        fork_version: parent.fork_version(),
    });
    Ok(PersistenceBranchSummary {
        branch_id: summary.branch_id(),
        generation: summary.generation().as_u64(),
        status,
        parent,
        created_at: summary.created_at(),
        deleted_at: summary.deleted_at(),
        state_revision: summary.state_revision(),
    })
}

fn map_branch_cleanup(cleanup: StorageBranchCleanupSummary) -> PersistenceBranchCleanup {
    PersistenceBranchCleanup {
        removed_refs: cleanup.removed_refs(),
        releasable_tables: cleanup.releasable_tables(),
        protected_tables: cleanup.protected_tables(),
    }
}

fn to_storage_mutation(mutation: &RowMutation) -> Result<CommitMutation, EngineError> {
    match mutation {
        RowMutation::Put { address, value } => Ok(CommitMutation::Put {
            storage_space: storage_space(address)?,
            key: storage_key(address)?,
            value: StorageValue::new(value.clone()),
            ttl: None,
        }),
        RowMutation::Delete { address } => Ok(CommitMutation::Delete {
            storage_space: storage_space(address)?,
            key: storage_key(address)?,
        }),
    }
}

fn storage_space(address: &RowAddress) -> Result<StorageSpaceId, EngineError> {
    storage_space_for_class(address.row_class())
}

fn storage_space_for_class(row_class: RowClass) -> Result<StorageSpaceId, EngineError> {
    StorageSpaceId::new(vec![row_class.storage_space_id()]).map_err(map_storage_error)
}

fn storage_key(address: &RowAddress) -> Result<StorageKey, EngineError> {
    storage_key_from_bytes(address.key().to_vec())
}

fn storage_key_from_bytes(bytes: Vec<u8>) -> Result<StorageKey, EngineError> {
    StorageKey::new(bytes).map_err(map_storage_error)
}

fn point_read_request(
    address: RowAddress,
    selector: ReadSelector,
) -> Result<PointReadRequest, EngineError> {
    // B4: the encoded key is allocated once (encode_kv_key and friends) and
    // MOVED through the request instead of re-copied.
    Ok(PointReadRequest::new(
        address.branch_id(),
        storage_space_for_class(address.row_class())?,
        storage_key_from_bytes(address.into_key())?,
        storage_read_bound(selector),
    ))
}

fn prefix_scan_request(
    branch_id: BranchId,
    row_class: RowClass,
    prefix: Vec<u8>,
    selector: ReadSelector,
    limit: Option<ReadLimit>,
    after_version: Option<CommitVersion>,
) -> Result<PrefixScanReadRequest, EngineError> {
    let request = PrefixScanReadRequest::new(
        branch_id,
        storage_space_for_class(row_class)?,
        storage_key_from_bytes(prefix)?,
        storage_read_bound(selector),
        limit,
    );
    Ok(match after_version {
        Some(after_version) => request.with_after_version(after_version),
        None => request,
    })
}

fn scan_range_request(
    branch_id: BranchId,
    row_class: RowClass,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    selector: ReadSelector,
    limit: Option<ReadLimit>,
) -> Result<ScanReadRequest, EngineError> {
    let range = ScanRange::new(
        start.map(storage_key_from_bytes).transpose()?,
        end.map(storage_key_from_bytes).transpose()?,
    )
    .map_err(map_storage_error)?;
    Ok(ScanReadRequest::new(
        branch_id,
        storage_space_for_class(row_class)?,
        range,
        storage_read_bound(selector),
        limit,
    ))
}

fn immutable_source_scan_request(
    branch_id: BranchId,
    row_class: RowClass,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    selector: ReadSelector,
) -> Result<ImmutableSourceScanReadRequest, EngineError> {
    let range = ScanRange::new(
        start.map(storage_key_from_bytes).transpose()?,
        end.map(storage_key_from_bytes).transpose()?,
    )
    .map_err(map_storage_error)?;
    Ok(ImmutableSourceScanReadRequest::new(
        branch_id,
        storage_space_for_class(row_class)?,
        range,
        storage_read_bound(selector),
    ))
}

fn storage_read_bound(selector: ReadSelector) -> ReadBound {
    match selector {
        ReadSelector::Latest => ReadBound::Latest,
        ReadSelector::AtVersion(version) => ReadBound::AtVersion(version),
        ReadSelector::AtTimestamp(timestamp) => ReadBound::AtTimestamp(timestamp),
    }
}

fn read_limit(limit: Option<usize>) -> Result<Option<ReadLimit>, EngineError> {
    match limit {
        Some(limit) => ReadLimit::new(limit).map(Some).map_err(map_storage_error),
        None => Ok(None),
    }
}

/// Faithful per-commit durability mapping. #2756: the old fold to a bool
/// (`Standard | Always => true`) attested unsynced Standard-mode commits as
/// durable; each storage state now reaches the caller unchanged.
const fn commit_durability(summary: CommitDurabilitySummary) -> crate::commit::CommitDurability {
    match summary {
        CommitDurabilitySummary::NotDurable => crate::commit::CommitDurability::NotDurable,
        CommitDurabilitySummary::Standard => crate::commit::CommitDurability::Standard,
        CommitDurabilitySummary::Always => crate::commit::CommitDurability::Always,
        _ => crate::commit::CommitDurability::Uncertain,
    }
}

fn apply_memory_budget(
    options: StorageOpenOptions,
    memory_budget_bytes: Option<u64>,
) -> Result<StorageOpenOptions, EngineError> {
    match memory_budget_bytes {
        Some(bytes) => {
            let budget = StorageMemoryBudget::new(bytes).map_err(map_storage_error)?;
            Ok(options.with_memory_budget(budget))
        }
        // No explicit budget: the product path derives the default from host
        // memory at open (#2905) — a ceiling, never a reservation.
        None => Ok(options.with_budget_policy(StorageBudgetPolicy::DerivedFromHost)),
    }
}

/// Maps a storage failure onto its engine error.
///
/// The adapter chooses the code, the message, the structured details and the
/// site hints; the row behind the code (class, retry policy, commit outcome,
/// suggested fix) is the registry's, so `strata agents errors` and a live
/// error cannot disagree (#3280).
pub(crate) fn map_storage_error(error: StorageApiError) -> EngineError {
    let details = storage_error_details(&error);
    let hints = persistence_hints(&error);
    let (code, message) = persistence_code(&error);
    let message = persistence_message(&error, message);
    EngineError::with_context(code, message, details, hints, error)
}

/// The user-facing message for a mapped storage error: the code's own
/// message, plus — for a size refusal — what was too large and by how much,
/// so a reader who never sees the structured details can still act (#3397).
/// The storage `reason` stays in the details: it is mechanical wording, not
/// phrasing for a reader.
fn persistence_message(error: &StorageApiError, message: &'static str) -> String {
    match error {
        StorageApiError::SizeLimitExceeded {
            field,
            actual_bytes,
            limit_bytes,
            ..
        } => with_size_suffix(
            &format!("{message}: the {field} is too large to encode"),
            *actual_bytes,
            *limit_bytes,
        ),
        _ => message.to_owned(),
    }
}

const fn persistence_code(error: &StorageApiError) -> (&'static str, &'static str) {
    match error {
        // V1 cutover (hard rule 42): pre-V1 database layouts surface a
        // structured layout error, never a generic persistence failure.
        StorageApiError::IncompatibleLayout { .. } => (
            "failed_precondition.engine.layout_version",
            "this directory holds a database from a pre-V1 version of Strata",
        ),
        // #3659: a newer Strata wrote this database. Permanent, never the
        // retryable lower-layer failure its decode error would otherwise be.
        StorageApiError::IncompatibleFormat { .. } => (
            "failed_precondition.engine.format_version",
            "this database was written by a newer version of Strata",
        ),
        StorageApiError::BranchGenerationMismatch { .. } => (
            "conflict.engine.branch_generation",
            "branch generation changed before the write could commit",
        ),
        // Its own code, not the FailedPrecondition class default: the IPC
        // broker recognises exactly this condition to decide whether to hand a
        // command to a running host, and the class code is shared with
        // branch-not-writable, guard-unavailable and quiesce-unavailable
        // (#3005, #3167).
        StorageApiError::WriterLockHeld => (
            "failed_precondition.engine.writer_lock",
            "the database is open by another process or handle",
        ),
        StorageApiError::RecoveryDegraded { .. } => (
            "corruption.engine.persistence_recovery",
            "persistence recovery reported degraded state",
        ),
        StorageApiError::LowerLayer { .. } => (
            "unavailable.engine.persistence",
            "persistence lower layer is unavailable",
        ),
        // #3588: a point outside the commit timeline names the end it missed.
        // Nothing was pruned, so the retained-window code — kept for history
        // that was — would send the caller after history that never existed.
        StorageApiError::OutsideCommitTimeline { edge, .. } => match edge {
            CommitTimelineEdge::BeforeFirstCommit => (
                "history_unavailable.engine.before_first_commit",
                "the requested time or version is before the branch's first commit",
            ),
            CommitTimelineEdge::AfterLatestCommit => (
                "history_unavailable.engine.after_latest_commit",
                "the requested time or version is after the branch's latest commit",
            ),
            CommitTimelineEdge::UndatedHistory => (
                "history_unavailable.engine.undated_history",
                "the branch's commits record no wall-clock time to compare the requested time against",
            ),
            // `CommitTimelineEdge` is `#[non_exhaustive]`; every edge it has
            // today is matched above.
            _ => (
                "history_unavailable.engine.persistence_history",
                "requested persistence history is unavailable",
            ),
        },
        _ => match error.class() {
            StorageApiErrorClass::InvalidArgument => (
                "invalid_argument.engine.persistence",
                "persistence request was invalid",
            ),
            StorageApiErrorClass::NotFound => (
                "not_found.engine.persistence",
                "persistence target was not found",
            ),
            StorageApiErrorClass::AlreadyExists => (
                "already_exists.engine.persistence",
                "persistence target already exists",
            ),
            StorageApiErrorClass::Conflict => (
                "conflict.engine.persistence",
                "persistence target conflicted with existing state",
            ),
            StorageApiErrorClass::Unsupported => (
                "unsupported.engine.persistence_capability",
                "requested persistence capability is unavailable",
            ),
            StorageApiErrorClass::HistoryUnavailable => (
                "history_unavailable.engine.persistence_history",
                "requested persistence history is unavailable",
            ),
            StorageApiErrorClass::AmbiguousCommit => (
                "ambiguous_commit.engine.persistence",
                "persistence could not prove whether the commit succeeded",
            ),
            StorageApiErrorClass::FailedPrecondition => (
                "failed_precondition.engine.persistence",
                "persistence is temporarily unable to accept the request",
            ),
            StorageApiErrorClass::ResourceExhausted => (
                "resource_exhausted.engine.persistence_budget",
                "persistence resource budget is exhausted",
            ),
            // `LowerLayer` — the only Internal-class variant — is matched by
            // name above; this arm exists solely because `StorageApiError`
            // is `#[non_exhaustive]`.
            _ => (
                "internal.engine.persistence",
                "persistence returned an internal failure",
            ),
        },
    }
}

/// Site-level remediation the registry row cannot express: what to do about
/// the specific storage condition, not the code. A hint that would only
/// restate the row's `suggested_fix` is omitted.
fn persistence_hints(error: &StorageApiError) -> Vec<String> {
    let hint = match error {
        StorageApiError::InvalidRuntimeState { .. }
        | StorageApiError::MaintenanceRejected { .. }
        | StorageApiError::StoragePressure { .. } => {
            "Wait for the database to become ready, then retry."
        }
        StorageApiError::BranchNotFound { .. } => "Target an existing branch before retrying.",
        StorageApiError::BranchGenerationMismatch { .. } => {
            "Reload the branch state before retrying this write."
        }
        _ => return Vec::new(),
    };
    vec![hint.to_owned()]
}

/// #3397: the argument a storage size cap refused, the mechanical reason, and
/// the two numbers every size refusal carries — what it measured and the cap.
fn size_refusal_details(error: &StorageApiError) -> Vec<ErrorDetail> {
    let StorageApiError::SizeLimitExceeded {
        field,
        actual_bytes,
        limit_bytes,
        reason,
    } = error
    else {
        return Vec::new();
    };
    let mut details = vec![
        ErrorDetail::new("field", *field),
        ErrorDetail::new("reason", *reason),
    ];
    details.extend(size_limit_details(*actual_bytes, *limit_bytes));
    details
}

/// #3659: the format a newer Strata wrote, its version, and the newest
/// version this build reads.
fn format_details(error: &StorageApiError) -> Vec<ErrorDetail> {
    let StorageApiError::IncompatibleFormat {
        format,
        version,
        max_supported,
    } = error
    else {
        return Vec::new();
    };
    vec![
        ErrorDetail::new("format", *format),
        ErrorDetail::new("format_version", version.to_string()),
        ErrorDetail::new("max_supported_version", max_supported.to_string()),
    ]
}

#[expect(
    clippy::too_many_lines,
    reason = "one arm per storage error variant keeps the detail mapping in one registry"
)]
fn storage_error_details(error: &StorageApiError) -> Vec<ErrorDetail> {
    let mut details = Vec::new();
    match error {
        StorageApiError::InvalidArgument { field, reason } => {
            details.push(ErrorDetail::new("field", *field));
            details.push(ErrorDetail::new("reason", *reason));
        }
        StorageApiError::SizeLimitExceeded { .. } => details.extend(size_refusal_details(error)),
        StorageApiError::UnsupportedCapability { capability, reason } => {
            details.push(ErrorDetail::new("capability", *capability));
            details.push(ErrorDetail::new("reason", *reason));
        }
        StorageApiError::WriterLockHeld => {
            details.push(ErrorDetail::new(
                "reason",
                "the database writer lock is held by another opener",
            ));
        }
        StorageApiError::InvalidRuntimeState { reason }
        | StorageApiError::RetainedHistoryUnavailable { reason, .. }
        | StorageApiError::TimestampHistoryUnavailable { reason, .. }
        | StorageApiError::OutsideCommitTimeline { reason, .. }
        | StorageApiError::DurableUncertain { reason, .. }
        | StorageApiError::RecoveryDegraded { reason }
        | StorageApiError::MaintenanceRejected { reason } => {
            details.push(ErrorDetail::new("reason", *reason));
        }
        StorageApiError::BranchNotFound { branch_id }
        | StorageApiError::BranchAlreadyExists { branch_id } => {
            details.push(ErrorDetail::new("branch_id", branch_id.to_string()));
        }
        StorageApiError::IncompatibleFormat { .. } => details.extend(format_details(error)),
        StorageApiError::BranchGenerationMismatch {
            branch_id,
            expected,
            actual,
        } => {
            details.push(ErrorDetail::new("branch_id", branch_id.to_string()));
            details.push(ErrorDetail::new(
                "expected_generation",
                expected.to_string(),
            ));
            details.push(ErrorDetail::new("actual_generation", actual.to_string()));
        }
        StorageApiError::Conflict {
            branch_id,
            storage_space,
            key_fingerprint,
            user_key_len,
            reason,
        } => {
            details.push(ErrorDetail::new("branch_id", branch_id.to_string()));
            if let Some(space) = storage_space {
                details.push(ErrorDetail::new("space_id", space.to_string()));
            }
            if let Some(fingerprint) = key_fingerprint {
                details.push(ErrorDetail::new("key_fingerprint", fingerprint.to_string()));
            }
            if let Some(length) = user_key_len {
                details.push(ErrorDetail::new("user_key_len", length.to_string()));
            }
            details.push(ErrorDetail::new("reason", *reason));
        }
        StorageApiError::StoragePressure {
            branch_id,
            severity,
            pressure_reason,
            reason,
            retryable,
        } => {
            details.push(ErrorDetail::new("branch_id", branch_id.to_string()));
            details.push(ErrorDetail::new("severity", format!("{severity:?}")));
            details.push(ErrorDetail::new(
                "pressure_reason",
                format!("{pressure_reason:?}"),
            ));
            details.push(ErrorDetail::new("reason", *reason));
            details.push(ErrorDetail::new("retryable", retryable.to_string()));
        }
        StorageApiError::ResourceExhausted {
            resource,
            requested_bytes,
            used_bytes,
            limit_bytes,
            reason,
        } => {
            details.push(ErrorDetail::new("resource", *resource));
            details.push(ErrorDetail::new(
                "requested_bytes",
                requested_bytes.to_string(),
            ));
            details.push(ErrorDetail::new("used_bytes", used_bytes.to_string()));
            details.push(ErrorDetail::new("limit_bytes", limit_bytes.to_string()));
            details.push(ErrorDetail::new("reason", *reason));
        }
        StorageApiError::LowerLayer { layer, reason, .. } => {
            details.push(ErrorDetail::new("layer", format!("{layer:?}")));
            details.push(ErrorDetail::new("reason", *reason));
        }
        _ => {}
    }
    details
}

pub(crate) fn close_summary_is_durable(summary: StorageCloseSummary) -> bool {
    summary.state() == StorageRuntimeState::Closed && summary.durable_synced()
}

#[cfg(test)]
mod tests {
    use strata_core::BranchId;
    use strata_storage::api::{
        CommitAdmissionPressureReason, CommitAdmissionPressureSeverity, CommitTimelineEdge,
        StorageApiError, StorageApiLowerLayer,
    };

    use super::map_storage_error;
    use crate::diagnostics::{
        error_code_registry_entry, CommitOutcomeStatus, EngineError, EngineErrorClass, ErrorClass,
        RetryPolicy,
    };

    fn branch() -> BranchId {
        BranchId::from_bytes([0x11; BranchId::BYTE_LEN])
    }

    /// One adapter row: the storage variant, the code its mapping must land
    /// on, and the hints the mapping owns — the variant-level remediation the
    /// registry row cannot express. Everything else the adapter used to say
    /// restated the row and is gone with the site's fix table (#3280, #3241).
    type AdapterRow = (StorageApiError, &'static str, &'static [&'static str]);

    const READY_HINT: &[&str] = &["Wait for the database to become ready, then retry."];

    /// Every storage variant the adapter can be handed. Keep in sync with
    /// `StorageApiError`: an added variant needs a row here and an arm in
    /// `persistence_code`.
    fn every_storage_error() -> Vec<AdapterRow> {
        request_and_ready_state_errors()
            .into_iter()
            .chain(branch_errors())
            .chain(history_commit_and_layout_errors())
            .collect()
    }

    fn request_and_ready_state_errors() -> Vec<AdapterRow> {
        vec![
            (
                StorageApiError::InvalidArgument {
                    field: "test field",
                    reason: "test reason",
                },
                "invalid_argument.engine.persistence",
                &[],
            ),
            (
                StorageApiError::SizeLimitExceeded {
                    field: "row",
                    actual_bytes: 16_777_217,
                    limit_bytes: 16_777_216,
                    reason: "test reason",
                },
                "invalid_argument.engine.persistence",
                &[],
            ),
            (
                StorageApiError::UnsupportedCapability {
                    capability: "test capability",
                    reason: "test reason",
                },
                "unsupported.engine.persistence_capability",
                &[],
            ),
            (
                StorageApiError::InvalidRuntimeState {
                    reason: "test runtime state",
                },
                "failed_precondition.engine.persistence",
                READY_HINT,
            ),
            (
                StorageApiError::MaintenanceRejected {
                    reason: "test maintenance rejection",
                },
                "failed_precondition.engine.persistence",
                READY_HINT,
            ),
            (
                StorageApiError::StoragePressure {
                    branch_id: branch(),
                    severity: CommitAdmissionPressureSeverity::Blocking,
                    pressure_reason: CommitAdmissionPressureReason::MaintenanceQueueBacklog,
                    reason: "test pressure",
                    retryable: true,
                },
                "failed_precondition.engine.persistence",
                READY_HINT,
            ),
            (
                StorageApiError::ResourceExhausted {
                    resource: "memory",
                    requested_bytes: 4096,
                    used_bytes: 1024,
                    limit_bytes: 2048,
                    reason: "test budget exhaustion",
                },
                "resource_exhausted.engine.persistence_budget",
                &[],
            ),
        ]
    }

    fn branch_errors() -> Vec<AdapterRow> {
        vec![
            (
                StorageApiError::BranchNotFound {
                    branch_id: branch(),
                },
                "not_found.engine.persistence",
                &["Target an existing branch before retrying."],
            ),
            (
                StorageApiError::BranchAlreadyExists {
                    branch_id: branch(),
                },
                "already_exists.engine.persistence",
                &[],
            ),
            (
                StorageApiError::BranchGenerationMismatch {
                    branch_id: branch(),
                    expected: 1,
                    actual: 2,
                },
                "conflict.engine.branch_generation",
                &["Reload the branch state before retrying this write."],
            ),
            (
                StorageApiError::Conflict {
                    branch_id: branch(),
                    storage_space: Some(1),
                    key_fingerprint: Some(7),
                    user_key_len: Some(3),
                    reason: "test conflict",
                },
                "conflict.engine.persistence",
                &[],
            ),
        ]
    }

    fn history_commit_and_layout_errors() -> Vec<AdapterRow> {
        vec![
            (
                StorageApiError::RetainedHistoryUnavailable {
                    branch_id: branch(),
                    reason: "test retained history",
                },
                "history_unavailable.engine.persistence_history",
                &[],
            ),
            (
                StorageApiError::TimestampHistoryUnavailable {
                    branch_id: branch(),
                    reason: "test timestamp history",
                },
                "history_unavailable.engine.persistence_history",
                &[],
            ),
            (
                outside_timeline(CommitTimelineEdge::BeforeFirstCommit),
                "history_unavailable.engine.before_first_commit",
                &[],
            ),
            (
                outside_timeline(CommitTimelineEdge::AfterLatestCommit),
                "history_unavailable.engine.after_latest_commit",
                &[],
            ),
            (
                outside_timeline(CommitTimelineEdge::UndatedHistory),
                "history_unavailable.engine.undated_history",
                &[],
            ),
            (
                StorageApiError::durable_uncertain("test uncertainty"),
                "ambiguous_commit.engine.persistence",
                &[],
            ),
            (
                StorageApiError::RecoveryDegraded {
                    reason: "test recovery degradation",
                },
                "corruption.engine.persistence_recovery",
                &[],
            ),
            (
                StorageApiError::IncompatibleLayout {
                    reason: "test pre-V1 layout",
                },
                "failed_precondition.engine.layout_version",
                &[],
            ),
            (
                StorageApiError::IncompatibleFormat {
                    format: "database_manifest",
                    version: 9,
                    max_supported: 3,
                },
                "failed_precondition.engine.format_version",
                &[],
            ),
            (
                StorageApiError::lower_layer_with(
                    StorageApiLowerLayer::Service,
                    "test lower layer",
                    std::io::Error::other("test source"),
                ),
                "unavailable.engine.persistence",
                &[],
            ),
        ]
    }

    /// The adapter is a construction site, not a second registry (#3280).
    /// For every storage variant the mapping must land on its code and the
    /// mapped status must carry that code's registry row — class, retry
    /// policy, commit outcome, suggested fix — plus the site's own facts: the
    /// message, the structured details, and only the hints the row cannot
    /// express. This is the hint-parity lane #3241 found missing: a
    /// variant-specific remedy reaches the wire as a hint, never by shadowing
    /// the row's `suggested_fix`.
    #[test]
    fn every_storage_error_maps_to_its_registry_row() {
        let mut violations = Vec::new();
        for (error, expected_code, expected_hints) in every_storage_error() {
            let label = format!("{error:?}");
            let mapped = map_storage_error(error);
            if mapped.code() != expected_code {
                violations.push(format!(
                    "{label}: code `{}` != `{expected_code}`",
                    mapped.code()
                ));
                continue;
            }
            let row = error_code_registry_entry(expected_code)
                .unwrap_or_else(|| panic!("{label}: code `{expected_code}` is unregistered"));
            let mut mismatches = Vec::new();
            if mapped.public_class() != row.class {
                mismatches.push(format!(
                    "class {:?} != {:?}",
                    mapped.public_class(),
                    row.class
                ));
            }
            if mapped.retry_policy() != row.retry_policy {
                mismatches.push(format!(
                    "retry {:?} != {:?}",
                    mapped.retry_policy(),
                    row.retry_policy
                ));
            }
            if mapped.commit_outcome() != row.commit_outcome {
                mismatches.push(format!(
                    "commit {:?} != {:?}",
                    mapped.commit_outcome(),
                    row.commit_outcome
                ));
            }
            if mapped.suggested_fix() != row.suggested_fix {
                mismatches.push(format!(
                    "suggested_fix `{}` != row `{}`",
                    mapped.suggested_fix(),
                    row.suggested_fix
                ));
            }
            if mapped.hints() != expected_hints {
                mismatches.push(format!("hints {:?} != {expected_hints:?}", mapped.hints()));
            }
            if mapped.message().is_empty() {
                mismatches.push("empty message".to_owned());
            }
            if mapped.source_arc().is_none() {
                mismatches.push("storage source dropped".to_owned());
            }
            if !mismatches.is_empty() {
                violations.push(format!(
                    "{label} -> {}: {}",
                    row.code,
                    mismatches.join("; ")
                ));
            }
        }
        assert!(
            violations.is_empty(),
            "mapped storage errors diverge from the registry row:\n  {}",
            violations.join("\n  ")
        );
    }

    fn assert_v1_status(
        error: &EngineError,
        class: ErrorClass,
        retry_policy: RetryPolicy,
        commit_outcome: CommitOutcomeStatus,
    ) {
        assert_eq!(error.public_class(), class);
        assert_eq!(error.retry_policy(), retry_policy);
        assert_eq!(error.commit_outcome(), commit_outcome);
        assert!(
            !error.suggested_fix().is_empty(),
            "mapped storage errors should carry remediation"
        );
        assert!(
            !error.details().is_empty(),
            "mapped storage errors should carry structured details"
        );
        assert_public_details_do_not_leak_storage_terms(error);
    }

    /// #3659: a newer-format refusal carries the format and both versions as
    /// structured details, so a caller can report "format 9; this build reads
    /// up to 3" without parsing the message.
    #[test]
    fn newer_format_refusal_details_name_the_format_and_both_versions() {
        let mapped = map_storage_error(StorageApiError::IncompatibleFormat {
            format: "database_manifest",
            version: 9,
            max_supported: 3,
        });
        let details: Vec<(&str, &str)> = mapped
            .details()
            .iter()
            .map(|detail| (detail.key(), detail.value()))
            .collect();
        assert_eq!(
            details,
            vec![
                ("format", "database_manifest"),
                ("format_version", "9"),
                ("max_supported_version", "3"),
            ]
        );
    }

    fn assert_public_details_do_not_leak_storage_terms(error: &EngineError) {
        for detail in error.details() {
            assert!(
                !detail.key().contains("storage"),
                "public detail key leaked storage vocabulary: {detail:?}"
            );
            assert!(
                !detail.value().contains("storage_api"),
                "public detail value leaked storage API vocabulary: {detail:?}"
            );
        }
        assert!(
            !error.suggested_fix().contains("StorageApiError"),
            "suggested fix leaked storage API type name"
        );
    }

    #[test]
    fn storage_conflict_maps_to_engine_conflict() {
        let error = map_storage_error(StorageApiError::Conflict {
            branch_id: BranchId::from_bytes([0x11; BranchId::BYTE_LEN]),
            storage_space: None,
            key_fingerprint: None,
            user_key_len: None,
            reason: "test conflict",
        });
        assert_eq!(error.class(), EngineErrorClass::Conflict);
        assert_eq!(error.code(), "conflict.engine.persistence");
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::Conflict,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::DefinitelyNotCommitted,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn storage_pressure_maps_to_retryable_unavailable() {
        let error = map_storage_error(StorageApiError::StoragePressure {
            branch_id: BranchId::from_bytes([0x11; BranchId::BYTE_LEN]),
            severity: CommitAdmissionPressureSeverity::Blocking,
            pressure_reason: CommitAdmissionPressureReason::MaintenanceQueueBacklog,
            reason: "test pressure",
            retryable: true,
        });
        assert_eq!(error.class(), EngineErrorClass::Unavailable);
        assert_eq!(error.code(), "failed_precondition.engine.persistence");
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::FailedPrecondition,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::DefinitelyNotCommitted,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn ambiguous_storage_commit_reports_unknown_retry_and_maybe_committed() {
        let error = map_storage_error(StorageApiError::durable_uncertain("test uncertainty"));
        assert_eq!(error.class(), EngineErrorClass::AmbiguousCommit);
        assert_eq!(error.code(), "ambiguous_commit.engine.persistence");
        assert!(!error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::AmbiguousCommit,
            RetryPolicy::Unknown,
            CommitOutcomeStatus::MaybeCommitted,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn storage_branch_generation_mismatch_maps_to_conflict() {
        let error = map_storage_error(StorageApiError::BranchGenerationMismatch {
            branch_id: BranchId::from_bytes([0x11; BranchId::BYTE_LEN]),
            expected: 1,
            actual: 2,
        });
        assert_eq!(error.class(), EngineErrorClass::Conflict);
        assert_eq!(error.code(), "conflict.engine.branch_generation");
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::Conflict,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::DefinitelyNotCommitted,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn degraded_recovery_maps_to_corruption() {
        let error = map_storage_error(StorageApiError::RecoveryDegraded {
            reason: "test recovery degradation",
        });
        assert_eq!(error.class(), EngineErrorClass::Corruption);
        assert_eq!(error.code(), "corruption.engine.persistence_recovery");
        assert!(!error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::Corruption,
            RetryPolicy::Never,
            CommitOutcomeStatus::NotApplicable,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn lower_layer_storage_error_maps_to_retryable_unavailable() {
        let error = map_storage_error(StorageApiError::lower_layer_with(
            StorageApiLowerLayer::Service,
            "test lower layer",
            std::io::Error::new(std::io::ErrorKind::Other, "test source"),
        ));
        assert_eq!(error.class(), EngineErrorClass::Unavailable);
        assert_eq!(error.code(), "unavailable.engine.persistence");
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::Unavailable,
            RetryPolicy::SameRequest,
            CommitOutcomeStatus::NotApplicable,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn storage_invalid_argument_maps_to_invalid_input() {
        let error = map_storage_error(StorageApiError::InvalidArgument {
            field: "test field",
            reason: "test reason",
        });
        assert_eq!(error.class(), EngineErrorClass::InvalidInput);
        assert_eq!(error.code(), "invalid_argument.engine.persistence");
        assert!(!error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::InvalidArgument,
            RetryPolicy::Never,
            CommitOutcomeStatus::NotStarted,
        );
        assert!(error.source_arc().is_some());
    }

    /// #3397: a storage size refusal keeps the plain invalid-argument
    /// contract — same code, class, retry policy — and carries what was too
    /// large and by how much as structured details, not only as prose.
    #[test]
    fn storage_size_refusal_carries_actual_and_limit_bytes() {
        use crate::diagnostics::{ACTUAL_BYTES_DETAIL, LIMIT_BYTES_DETAIL};

        let error = map_storage_error(StorageApiError::SizeLimitExceeded {
            field: "key",
            actual_bytes: 65_600,
            limit_bytes: 65_536,
            reason: "test reason",
        });
        assert_eq!(error.class(), EngineErrorClass::InvalidInput);
        assert_eq!(error.code(), "invalid_argument.engine.persistence");
        assert_v1_status(
            &error,
            ErrorClass::InvalidArgument,
            RetryPolicy::Never,
            CommitOutcomeStatus::NotStarted,
        );
        let detail = |key: &str| {
            error
                .details()
                .iter()
                .find(|detail| detail.key() == key)
                .map(|detail| detail.value().to_owned())
        };
        assert_eq!(detail("field").as_deref(), Some("key"));
        assert_eq!(detail(ACTUAL_BYTES_DETAIL).as_deref(), Some("65600"));
        assert_eq!(detail(LIMIT_BYTES_DETAIL).as_deref(), Some("65536"));
        assert!(error.source_arc().is_some());

        // The human rendering shows the message and hides the details, so the
        // numbers must reach the message too. This pins the two values — data
        // the caller acts on — not the wording around them (Hard Rule 29).
        assert!(
            error.message().contains("65600") && error.message().contains("65536"),
            "a reader who never sees the details must still see both sizes: {:?}",
            error.message()
        );
    }

    #[test]
    fn storage_unsupported_capability_maps_to_unavailable_capability() {
        let error = map_storage_error(StorageApiError::UnsupportedCapability {
            capability: "test capability",
            reason: "test reason",
        });
        assert_eq!(error.class(), EngineErrorClass::Unavailable);
        assert_eq!(error.code(), "unsupported.engine.persistence_capability");
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::Unsupported,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::NotApplicable,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn storage_branch_not_found_maps_to_not_found() {
        let error = map_storage_error(StorageApiError::BranchNotFound {
            branch_id: BranchId::from_bytes([0x11; BranchId::BYTE_LEN]),
        });
        assert_eq!(error.class(), EngineErrorClass::NotFound);
        assert_eq!(error.code(), "not_found.engine.persistence");
        assert!(!error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::NotFound,
            RetryPolicy::Never,
            CommitOutcomeStatus::NotApplicable,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn storage_branch_already_exists_maps_to_conflict() {
        let error = map_storage_error(StorageApiError::BranchAlreadyExists {
            branch_id: BranchId::from_bytes([0x11; BranchId::BYTE_LEN]),
        });
        assert_eq!(error.class(), EngineErrorClass::Conflict);
        assert_eq!(error.code(), "already_exists.engine.persistence");
        assert!(!error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::AlreadyExists,
            RetryPolicy::Never,
            CommitOutcomeStatus::NotStarted,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn storage_retained_history_unavailable_maps_to_not_found_history() {
        let error = map_storage_error(StorageApiError::RetainedHistoryUnavailable {
            branch_id: BranchId::from_bytes([0x11; BranchId::BYTE_LEN]),
            reason: "test retained history",
        });
        assert_eq!(error.class(), EngineErrorClass::NotFound);
        assert_eq!(
            error.code(),
            "history_unavailable.engine.persistence_history"
        );
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::HistoryUnavailable,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::NotApplicable,
        );
        assert!(error.source_arc().is_some());
    }

    #[test]
    fn storage_timestamp_history_unavailable_maps_to_not_found_history() {
        let error = map_storage_error(StorageApiError::TimestampHistoryUnavailable {
            branch_id: BranchId::from_bytes([0x11; BranchId::BYTE_LEN]),
            reason: "test timestamp history",
        });
        assert_eq!(error.class(), EngineErrorClass::NotFound);
        assert_eq!(
            error.code(),
            "history_unavailable.engine.persistence_history"
        );
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::HistoryUnavailable,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::NotApplicable,
        );
    }

    fn outside_timeline(edge: CommitTimelineEdge) -> StorageApiError {
        StorageApiError::OutsideCommitTimeline {
            branch_id: branch(),
            edge,
            reason: "test timeline edge",
        }
    }

    /// #3588: each edge of the commit timeline maps to its own code in the
    /// history class. Only a time past the latest commit can become readable —
    /// a later commit covers it — so only that one is retryable.
    #[test]
    fn storage_timeline_edges_map_to_distinct_history_codes() {
        for (edge, code, retry_policy) in [
            (
                CommitTimelineEdge::BeforeFirstCommit,
                "history_unavailable.engine.before_first_commit",
                RetryPolicy::Never,
            ),
            (
                CommitTimelineEdge::AfterLatestCommit,
                "history_unavailable.engine.after_latest_commit",
                RetryPolicy::AfterStateChange,
            ),
            (
                CommitTimelineEdge::UndatedHistory,
                "history_unavailable.engine.undated_history",
                RetryPolicy::Never,
            ),
        ] {
            let error = map_storage_error(outside_timeline(edge));
            assert_eq!(error.code(), code, "{edge:?}");
            assert_eq!(error.class(), EngineErrorClass::NotFound, "{edge:?}");
            assert_eq!(
                error.retryable(),
                retry_policy == RetryPolicy::AfterStateChange,
                "{edge:?}"
            );
            assert_v1_status(
                &error,
                ErrorClass::HistoryUnavailable,
                retry_policy,
                CommitOutcomeStatus::NotApplicable,
            );
            assert!(error.source_arc().is_some(), "{edge:?}");
        }
    }

    #[test]
    fn storage_maintenance_rejected_maps_to_retryable_unavailable() {
        let error = map_storage_error(StorageApiError::MaintenanceRejected {
            reason: "test maintenance rejection",
        });
        assert_eq!(error.class(), EngineErrorClass::Unavailable);
        assert_eq!(error.code(), "failed_precondition.engine.persistence");
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::FailedPrecondition,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::DefinitelyNotCommitted,
        );
    }

    #[test]
    fn storage_invalid_runtime_state_maps_to_retryable_unavailable() {
        let error = map_storage_error(StorageApiError::InvalidRuntimeState {
            reason: "test runtime state",
        });
        assert_eq!(error.class(), EngineErrorClass::Unavailable);
        assert_eq!(error.code(), "failed_precondition.engine.persistence");
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::FailedPrecondition,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::DefinitelyNotCommitted,
        );
    }

    // Storage resource-budget exhaustion is a transient pressure condition, so
    // it maps to a retryable `unavailable`, not a non-retryable internal failure
    // (which would tell callers to treat a recoverable budget limit as a bug).
    // This resolves the open scope item in `engine-test-plan.md` (§11.1).
    #[test]
    fn storage_resource_exhausted_maps_to_retryable_unavailable() {
        let error = map_storage_error(StorageApiError::ResourceExhausted {
            resource: "memory",
            requested_bytes: 4096,
            used_bytes: 1024,
            limit_bytes: 2048,
            reason: "test budget exhaustion",
        });
        assert_eq!(error.class(), EngineErrorClass::Unavailable);
        assert_eq!(error.code(), "resource_exhausted.engine.persistence_budget");
        assert!(error.retryable());
        assert_v1_status(
            &error,
            ErrorClass::ResourceExhausted,
            RetryPolicy::AfterStateChange,
            CommitOutcomeStatus::DefinitelyNotCommitted,
        );
        assert!(error.source_arc().is_some());
    }
}
