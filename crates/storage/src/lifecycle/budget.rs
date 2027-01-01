//! Storage-local memory and cache budget accounting.
//!
//! The ledger exposes two complementary admission models:
//!
//! 1. RAII reservations via `StorageBudgetLedger::reserve` and the returned
//!    `StorageBudgetReservation`. Acquired bytes and count stay charged to
//!    a pool until the guard drops, at which point usage is released on
//!    every path — panics, early returns, and failed nested work all
//!    converge through `Drop`. Tests exercise this mode to prove the
//!    accounting contract, and later lazy-block-reader work will use it
//!    to track range reservations.
//! 2. Admission checks via `check_available`, plus the
//!    `require_table_reader_budget`, `require_generated_artifact_budget`,
//!    and `require_manifest_catalog_budget` helpers. These verify that a
//!    single requested allocation fits under the pool limit but do not
//!    hold the budget after the call returns.
//!
//! V1 production paths use admission checks for the `TableReader`,
//! `GeneratedArtifact`, and `ManifestCatalog` pools: each whole-object reader,
//! generated artifact, or manifest-catalog allocation is admitted in a single
//! check against its pool limit, and the ledger usage for those pools stays at
//! zero after the call. This per-allocation admission is intentional, not a
//! stopgap. The cumulative, steady-state cost those allocations represent is
//! already captured by the database-wide runtime total (resident owned-table
//! readers via [`branch_resident_bytes`] plus memtables and the block cache; in
//! cache mode, every distinct table a live branch holds, owned or inherited, via
//! [`distinct_table_resident_bytes`]; see
//! [`StorageBudgetLedger::total_used_bytes`]), so charging them cumulatively to
//! the ledger would double-count: a flush / rewrite / recovery "artifact" or
//! "reader" becomes a resident owned table the runtime total already counts
//! (flush even checks the same bytes under both the artifact and reader pools).
//! The only genuinely-transient buffers (checkpoint snapshot, manifest encode)
//! are maintenance / durability relief operations that must not be refused
//! against the global total, or they could block the very work that reclaims
//! memory. RAII reservations remain the mechanism for future lazy-block-reader
//! ranges, whose reserved bytes are not otherwise resident.
//!
//! `ActiveMutable`, `FrozenMutable`, and `MaintenanceQueue` usage are
//! reported by [`snapshot_with_runtime_usage`] from runtime state — the
//! current `BranchLocalState` and `MaintenanceExecutorStatus` — rather
//! than from the ledger. The ledger snapshot still serves limit and
//! pressure facts for those pools, but used bytes and counts derive from
//! the live runtime, which is exact under the current single-threaded
//! admission ordering and would need synchronized reservations to hold
//! under multi-threaded admission.

use super::{LifecycleError, LifecycleLowerLayer, LifecycleResult, MaintenanceExecutorStatus};
use crate::branch::config::BranchRuntimeConfig;
use crate::branch::state::BranchLocalState;
use crate::commit::{
    CommitBatch, CommitBranchApplyTarget, CommitBranchGeneration, CommitExpiry, CommitLowerLayer,
    CommitMutation, CommitRuntimeError, CommitRuntimeResult,
};
use crate::row::StorageRow;
use crate::table::{TableBlockCache, TableCacheConfig, TableRow};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use strata_core::{BranchId, CommitVersion, Timestamp};

// BS4.5a: pool split remodelled for the disk-resident regime. Before the flip, table readers held
// every table fully decoded in RAM, so the reader pool was the dominant one (1/4 of total) and the
// block cache was a minor accelerator (1/8). After BS4.4j/4.4l durable tables are disk-resident:
// on-demand data blocks flow through the block cache (now the RAM bound and read hot path, ~half the
// total) and readers charge only metadata (so the reader pool shrinks to 1/16). The sum stays within
// the total and `from_total_bytes` scales these proportions across every memory tier. These are a
// sensible starting split; final fractions are tuned in BS4.6.
const DEFAULT_TOTAL_BYTES: u64 = 512 * 1024 * 1024;
const DEFAULT_BLOCK_CACHE_BYTES: u64 = 240 * 1024 * 1024;
const DEFAULT_TABLE_READER_BYTES: u64 = 32 * 1024 * 1024;
const DEFAULT_ACTIVE_MUTABLE_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_FROZEN_MUTABLE_BYTES: u64 = 80 * 1024 * 1024;
const DEFAULT_MAINTENANCE_QUEUE_BYTES: u64 = 1024 * 1024;
const DEFAULT_GENERATED_ARTIFACT_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_MANIFEST_CATALOG_BYTES: u64 = 16 * 1024 * 1024;

// Cache-mode profile numerators (per cent of the declared total). Cache mode has NO durable
// tables: the block-cache and table-reader pools are dead weight, and the durable profile's
// split hands the active memtable only total/8 — a 32GiB cache database hard-failed with
// `resource_exhausted` at 4.29GB resident (10M x 1KB YCSB, billion-scale-ledger.md § 10M
// three-way). The mutable pools take ~88% here; generated-artifact keeps a working slice for
// the explicit (testkit-only) flush/compaction paths, and the durable-only pools keep 1%
// floors so shared validation and accounting seams never see a zero pool. Sum = 97%,
// preserving the default profile's small reserve.
// Cache-mode pool split for the inline-drain regime (#2541): data settles in
// in-memory L0 tables (counted by the database-wide runtime total), while the
// mutable pools are working buffers sized around one rotation. The rotation
// threshold is derived as min(active pool, frozen pool, 64MB) — see
// `active_rotation_bytes_from_budget_for_cache` — so at every budget size the
// frozen pool holds the rotated table and the artifact/reader admission gates
// (per-allocation ceilings; ledger usage stays zero, see module docs) admit
// one rotation-sized flush artifact.
const CACHE_ACTIVE_MUTABLE_PERCENT: u64 = 40;
const CACHE_FROZEN_MUTABLE_PERCENT: u64 = 16;
const CACHE_GENERATED_ARTIFACT_PERCENT: u64 = 18;
const CACHE_BLOCK_CACHE_PERCENT: u64 = 2;
const CACHE_TABLE_READER_PERCENT: u64 = 18;
const CACHE_MAINTENANCE_QUEUE_PERCENT: u64 = 2;
const CACHE_MANIFEST_CATALOG_PERCENT: u64 = 2;
// BS4.5a: readers are metadata-only and byte-charged, so the count cap is only a backstop now. Raised
// well above the ~1,600 always-open readers at the 100M tier (a bounded reader cache is the deferred
// G15 1B-tier follow-up); the byte budget, not this count, is the effective bound.
const DEFAULT_MAX_OPEN_READERS: u32 = 65_536;
const DEFAULT_MAX_FROZEN_TABLES: u32 = 1024;
const DEFAULT_MAX_PENDING_MAINTENANCE_TASKS: u32 = 1024;
const MAINTENANCE_TASK_METADATA_BYTES: u64 = 256;
const COMMIT_TIMELINE_ACTIVE_BYTE_RESERVE: u64 = 1024;
const POOL_COUNT: usize = 7;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StorageRuntimeBudget {
    total_bytes: u64,
    block_cache_bytes: u64,
    table_reader_bytes: u64,
    active_mutable_bytes: u64,
    frozen_mutable_bytes: u64,
    maintenance_queue_bytes: u64,
    generated_artifact_bytes: u64,
    manifest_catalog_bytes: u64,
    max_open_readers: u32,
    max_frozen_tables: u32,
    max_pending_maintenance_tasks: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StorageRuntimeBudgetParts {
    pub(crate) total_bytes: u64,
    pub(crate) block_cache_bytes: u64,
    pub(crate) table_reader_bytes: u64,
    pub(crate) active_mutable_bytes: u64,
    pub(crate) frozen_mutable_bytes: u64,
    pub(crate) maintenance_queue_bytes: u64,
    pub(crate) generated_artifact_bytes: u64,
    pub(crate) manifest_catalog_bytes: u64,
    pub(crate) max_open_readers: u32,
    pub(crate) max_frozen_tables: u32,
    pub(crate) max_pending_maintenance_tasks: u32,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub(crate) enum StorageBudgetPool {
    BlockCache,
    TableReader,
    ActiveMutable,
    FrozenMutable,
    MaintenanceQueue,
    GeneratedArtifact,
    ManifestCatalog,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub(crate) enum StorageBudgetPressureSeverity {
    Normal,
    Evicting,
    DeferOptionalMaintenance,
    RejectOptionalWork,
    RejectMutatingAdmission,
}

impl StorageBudgetPressureSeverity {
    /// Whether this database-wide pressure level should hold back optional (background)
    /// maintenance. At or above the high-water mark the global budget cannot absorb the
    /// transient cost of an optional flush/compaction (inputs and output are resident at
    /// once), so the scheduler defers that work; required write-admission maintenance is
    /// unaffected.
    pub(crate) const fn defers_optional_maintenance(self) -> bool {
        matches!(
            self,
            Self::DeferOptionalMaintenance
                | Self::RejectOptionalWork
                | Self::RejectMutatingAdmission
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StorageBudgetUsage {
    pool: StorageBudgetPool,
    used_bytes: u64,
    limit_bytes: u64,
    used_count: u64,
    limit_count: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StorageBudgetSnapshot {
    budget: StorageRuntimeBudget,
    usages: [StorageBudgetUsage; POOL_COUNT],
}

#[derive(Clone, Debug)]
pub(crate) struct StorageBudgetLedger {
    budget: StorageRuntimeBudget,
    state: Arc<Mutex<StorageBudgetCounters>>,
    // Database-wide runtime memory contribution (memtables + resident owned tables + block cache,
    // summed across all branches), refreshed by the maintenance loop. Shared across ledger clones
    // so the per-branch commit-admission path can read a database-wide total. The ledger `state`
    // above holds only the in-flight operation reservations; the global total is their sum plus
    // this value (see `total_used_bytes`).
    runtime_total_bytes: Arc<AtomicU64>,
}

type StorageBudgetCounters = ([u64; POOL_COUNT], [u64; POOL_COUNT]);

#[derive(Debug)]
pub(crate) struct StorageBudgetReservation {
    ledger: StorageBudgetLedger,
    pool: StorageBudgetPool,
    bytes: u64,
    count: u64,
    released: bool,
}

pub(crate) struct BudgetedCommitBranch<'a> {
    branch: &'a mut BranchLocalState,
    ledger: &'a StorageBudgetLedger,
}

pub(crate) fn branch_config_with_storage_budget(
    branch_config: BranchRuntimeConfig,
    budget: StorageRuntimeBudget,
) -> LifecycleResult<BranchRuntimeConfig> {
    branch_config
        .with_active_rotation_bytes(active_rotation_bytes_from_budget(budget))
        .map_err(|source| {
            LifecycleError::lower_layer_with(
                LifecycleLowerLayer::BranchRuntime,
                "branch configuration rejected active mutable budget",
                source,
            )
        })
}

/// Cache-mode variant: rotation threshold bounded by the frozen pool too
/// (see [`active_rotation_bytes_from_budget_for_cache`]).
pub(crate) fn branch_config_with_storage_budget_for_cache(
    branch_config: BranchRuntimeConfig,
    budget: StorageRuntimeBudget,
) -> LifecycleResult<BranchRuntimeConfig> {
    branch_config
        .with_active_rotation_bytes(active_rotation_bytes_from_budget_for_cache(budget))
        .map_err(|source| {
            LifecycleError::lower_layer_with(
                LifecycleLowerLayer::BranchRuntime,
                "branch configuration rejected active mutable budget",
                source,
            )
        })
}

pub(crate) fn table_block_cache_from_storage_budget(
    budget: StorageRuntimeBudget,
) -> LifecycleResult<Option<Arc<TableBlockCache>>> {
    let config = budget.table_cache_config()?;
    if !config.enabled() {
        return Ok(None);
    }
    Ok(Some(Arc::new(TableBlockCache::new(config))))
}

impl StorageRuntimeBudget {
    pub(crate) fn from_parts(parts: StorageRuntimeBudgetParts) -> LifecycleResult<Self> {
        let budget = Self {
            total_bytes: parts.total_bytes,
            block_cache_bytes: parts.block_cache_bytes,
            table_reader_bytes: parts.table_reader_bytes,
            active_mutable_bytes: parts.active_mutable_bytes,
            frozen_mutable_bytes: parts.frozen_mutable_bytes,
            maintenance_queue_bytes: parts.maintenance_queue_bytes,
            generated_artifact_bytes: parts.generated_artifact_bytes,
            manifest_catalog_bytes: parts.manifest_catalog_bytes,
            max_open_readers: parts.max_open_readers,
            max_frozen_tables: parts.max_frozen_tables,
            max_pending_maintenance_tasks: parts.max_pending_maintenance_tasks,
        };
        budget.validate()?;
        Ok(budget)
    }

    /// Derive a budget from a single storage total by scaling the default profile's per-pool
    /// proportions, so the pools-sum-within-total invariant and the small reserve are preserved.
    /// Count limits keep their defaults. Callers must reject totals so small a pool would round to
    /// zero (the public `StorageMemoryBudget` enforces a minimum); `validate` is the backstop.
    pub(crate) fn from_total_bytes(total_bytes: u64) -> LifecycleResult<Self> {
        let scale = |default_pool: u64| -> u64 {
            let scaled = u128::from(total_bytes) * u128::from(default_pool)
                / u128::from(DEFAULT_TOTAL_BYTES);
            // A pool is at most the whole total, so `scaled <= total_bytes` and never truncates.
            u64::try_from(scaled).unwrap_or(u64::MAX)
        };
        Self::from_parts(StorageRuntimeBudgetParts {
            total_bytes,
            block_cache_bytes: scale(DEFAULT_BLOCK_CACHE_BYTES),
            table_reader_bytes: scale(DEFAULT_TABLE_READER_BYTES),
            active_mutable_bytes: scale(DEFAULT_ACTIVE_MUTABLE_BYTES),
            frozen_mutable_bytes: scale(DEFAULT_FROZEN_MUTABLE_BYTES),
            maintenance_queue_bytes: scale(DEFAULT_MAINTENANCE_QUEUE_BYTES),
            generated_artifact_bytes: scale(DEFAULT_GENERATED_ARTIFACT_BYTES),
            manifest_catalog_bytes: scale(DEFAULT_MANIFEST_CATALOG_BYTES),
            max_open_readers: DEFAULT_MAX_OPEN_READERS,
            max_frozen_tables: DEFAULT_MAX_FROZEN_TABLES,
            max_pending_maintenance_tasks: DEFAULT_MAX_PENDING_MAINTENANCE_TASKS,
        })
    }

    /// Derive a CACHE-mode budget from a single storage total. Cache mode keeps the whole
    /// working set in memory — mutable pools plus the in-memory L0 tables that inline
    /// frozen drain produces (#2541) — and the database-wide runtime total is the real
    /// ceiling; per-pool shares gate individual components. Exceeding the total still
    /// fails closed with the typed `resource_exhausted` error (cache semantics: a
    /// `:memory:`-style cap, no eviction).
    pub(crate) fn from_total_bytes_for_cache(total_bytes: u64) -> LifecycleResult<Self> {
        let percent = |numerator: u64| -> u64 {
            let scaled = u128::from(total_bytes) * u128::from(numerator) / 100;
            // A pool is at most the whole total, so `scaled <= total_bytes` and never truncates.
            u64::try_from(scaled).unwrap_or(u64::MAX)
        };
        Self::from_parts(StorageRuntimeBudgetParts {
            total_bytes,
            block_cache_bytes: percent(CACHE_BLOCK_CACHE_PERCENT),
            table_reader_bytes: percent(CACHE_TABLE_READER_PERCENT),
            active_mutable_bytes: percent(CACHE_ACTIVE_MUTABLE_PERCENT),
            frozen_mutable_bytes: percent(CACHE_FROZEN_MUTABLE_PERCENT),
            maintenance_queue_bytes: percent(CACHE_MAINTENANCE_QUEUE_PERCENT),
            generated_artifact_bytes: percent(CACHE_GENERATED_ARTIFACT_PERCENT),
            manifest_catalog_bytes: percent(CACHE_MANIFEST_CATALOG_PERCENT),
            max_open_readers: DEFAULT_MAX_OPEN_READERS,
            max_frozen_tables: DEFAULT_MAX_FROZEN_TABLES,
            max_pending_maintenance_tasks: DEFAULT_MAX_PENDING_MAINTENANCE_TASKS,
        })
    }

    /// An effectively-unlimited budget for volatile (cache) storage.
    ///
    /// Cache mode keeps the whole working set in memory (mutable state plus
    /// inline-flushed in-memory L0 tables), so memory grows with the data. Like an in-memory cache
    /// (or a `:memory:` database), the only real bound is host memory, so every
    /// pool and the overall total are set far above any real working set. This
    /// covers ordinary writes (active/frozen mutable) *and* explicit, test-only
    /// flush/compaction (which reserve the generated-artifact and table-reader
    /// pools) so neither path rejects on a source-table memory budget. Each
    /// pool is `u64::MAX / 8` so the seven-pool validation sum stays below the
    /// `u64::MAX` total without overflow. The huge active-mutable limit also
    /// lifts the active rotation threshold, so a cache branch keeps a single
    /// growing in-memory table instead of fanning out across frozen tables.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn unlimited() -> Self {
        let unbounded_pool = u64::MAX / 8;
        Self::from_parts(StorageRuntimeBudgetParts {
            total_bytes: u64::MAX,
            block_cache_bytes: unbounded_pool,
            table_reader_bytes: unbounded_pool,
            active_mutable_bytes: unbounded_pool,
            frozen_mutable_bytes: unbounded_pool,
            maintenance_queue_bytes: unbounded_pool,
            generated_artifact_bytes: unbounded_pool,
            manifest_catalog_bytes: unbounded_pool,
            max_open_readers: u32::MAX,
            max_frozen_tables: u32::MAX,
            max_pending_maintenance_tasks: u32::MAX,
        })
        .expect("unlimited storage budget is valid")
    }

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn low_memory_test_profile() -> Self {
        Self::from_parts(StorageRuntimeBudgetParts {
            total_bytes: 64 * 1024,
            block_cache_bytes: 0,
            table_reader_bytes: 8 * 1024,
            active_mutable_bytes: 8 * 1024,
            frozen_mutable_bytes: 16 * 1024,
            maintenance_queue_bytes: 1024,
            generated_artifact_bytes: 24 * 1024,
            manifest_catalog_bytes: 7 * 1024,
            max_open_readers: 4,
            max_frozen_tables: 4,
            max_pending_maintenance_tasks: 4,
        })
        .expect("low-memory storage budget profile is valid")
    }

    #[cfg(test)]
    pub(crate) fn scaled_closed_loop_test_profile() -> Self {
        Self::from_parts(StorageRuntimeBudgetParts {
            total_bytes: 4 * 1024 * 1024,
            block_cache_bytes: 0,
            table_reader_bytes: 512 * 1024,
            active_mutable_bytes: 256 * 1024,
            frozen_mutable_bytes: 768 * 1024,
            maintenance_queue_bytes: 64 * 1024,
            generated_artifact_bytes: 2 * 1024 * 1024,
            manifest_catalog_bytes: 256 * 1024,
            max_open_readers: 32,
            max_frozen_tables: 8,
            max_pending_maintenance_tasks: 64,
        })
        .expect("scaled closed-loop storage budget profile is valid")
    }

    pub(crate) fn validate(self) -> LifecycleResult<()> {
        require_nonzero("storage_budget.total_bytes", self.total_bytes)?;
        require_nonzero("storage_budget.table_reader_bytes", self.table_reader_bytes)?;
        require_nonzero(
            "storage_budget.active_mutable_bytes",
            self.active_mutable_bytes,
        )?;
        require_nonzero(
            "storage_budget.frozen_mutable_bytes",
            self.frozen_mutable_bytes,
        )?;
        require_nonzero(
            "storage_budget.maintenance_queue_bytes",
            self.maintenance_queue_bytes,
        )?;
        require_nonzero(
            "storage_budget.generated_artifact_bytes",
            self.generated_artifact_bytes,
        )?;
        require_nonzero(
            "storage_budget.manifest_catalog_bytes",
            self.manifest_catalog_bytes,
        )?;
        if self.max_open_readers == 0 {
            return Err(LifecycleError::InvalidConfig {
                field: "storage_budget.max_open_readers",
                reason: "must be nonzero",
            });
        }
        if self.max_frozen_tables == 0 {
            return Err(LifecycleError::InvalidConfig {
                field: "storage_budget.max_frozen_tables",
                reason: "must be nonzero",
            });
        }
        if self.max_pending_maintenance_tasks == 0 {
            return Err(LifecycleError::InvalidConfig {
                field: "storage_budget.max_pending_maintenance_tasks",
                reason: "must be nonzero",
            });
        }
        let sum = self
            .block_cache_bytes
            .checked_add(self.table_reader_bytes)
            .and_then(|sum| sum.checked_add(self.active_mutable_bytes))
            .and_then(|sum| sum.checked_add(self.frozen_mutable_bytes))
            .and_then(|sum| sum.checked_add(self.maintenance_queue_bytes))
            .and_then(|sum| sum.checked_add(self.generated_artifact_bytes))
            .and_then(|sum| sum.checked_add(self.manifest_catalog_bytes))
            .ok_or(LifecycleError::InvalidConfig {
                field: "storage_budget.total_bytes",
                reason: "pool byte sum overflowed",
            })?;
        if sum > self.total_bytes {
            return Err(LifecycleError::InvalidConfig {
                field: "storage_budget.total_bytes",
                reason: "pool byte sum exceeds total",
            });
        }
        Ok(())
    }

    pub(crate) const fn total_bytes(self) -> u64 {
        self.total_bytes
    }

    pub(crate) const fn pool_limit_bytes(self, pool: StorageBudgetPool) -> u64 {
        match pool {
            StorageBudgetPool::BlockCache => self.block_cache_bytes,
            StorageBudgetPool::TableReader => self.table_reader_bytes,
            StorageBudgetPool::ActiveMutable => self.active_mutable_bytes,
            StorageBudgetPool::FrozenMutable => self.frozen_mutable_bytes,
            StorageBudgetPool::MaintenanceQueue => self.maintenance_queue_bytes,
            StorageBudgetPool::GeneratedArtifact => self.generated_artifact_bytes,
            StorageBudgetPool::ManifestCatalog => self.manifest_catalog_bytes,
        }
    }

    pub(crate) const fn pool_limit_count(self, pool: StorageBudgetPool) -> Option<u64> {
        match pool {
            StorageBudgetPool::TableReader => Some(self.max_open_readers as u64),
            StorageBudgetPool::FrozenMutable => Some(self.max_frozen_tables as u64),
            StorageBudgetPool::MaintenanceQueue => Some(self.max_pending_maintenance_tasks as u64),
            StorageBudgetPool::BlockCache
            | StorageBudgetPool::ActiveMutable
            | StorageBudgetPool::GeneratedArtifact
            | StorageBudgetPool::ManifestCatalog => None,
        }
    }

    pub(crate) const fn max_frozen_tables(self) -> u32 {
        self.max_frozen_tables
    }

    pub(crate) const fn max_pending_maintenance_tasks(self) -> u32 {
        self.max_pending_maintenance_tasks
    }

    pub(crate) fn table_cache_config(self) -> LifecycleResult<TableCacheConfig> {
        let capacity =
            usize::try_from(self.block_cache_bytes).map_err(|_| LifecycleError::InvalidConfig {
                field: "storage_budget.block_cache_bytes",
                reason: "must fit in usize",
            })?;
        TableCacheConfig::new(capacity > 0, capacity).map_err(|source| {
            LifecycleError::lower_layer_with(
                super::LifecycleLowerLayer::TableRuntime,
                "table cache configuration rejected storage budget",
                source,
            )
        })
    }
}

impl Default for StorageRuntimeBudget {
    fn default() -> Self {
        Self::from_parts(StorageRuntimeBudgetParts::default())
            .expect("default storage runtime budget is valid")
    }
}

impl Default for StorageRuntimeBudgetParts {
    fn default() -> Self {
        Self {
            total_bytes: DEFAULT_TOTAL_BYTES,
            block_cache_bytes: DEFAULT_BLOCK_CACHE_BYTES,
            table_reader_bytes: DEFAULT_TABLE_READER_BYTES,
            active_mutable_bytes: DEFAULT_ACTIVE_MUTABLE_BYTES,
            frozen_mutable_bytes: DEFAULT_FROZEN_MUTABLE_BYTES,
            maintenance_queue_bytes: DEFAULT_MAINTENANCE_QUEUE_BYTES,
            generated_artifact_bytes: DEFAULT_GENERATED_ARTIFACT_BYTES,
            manifest_catalog_bytes: DEFAULT_MANIFEST_CATALOG_BYTES,
            max_open_readers: DEFAULT_MAX_OPEN_READERS,
            max_frozen_tables: DEFAULT_MAX_FROZEN_TABLES,
            max_pending_maintenance_tasks: DEFAULT_MAX_PENDING_MAINTENANCE_TASKS,
        }
    }
}

impl StorageBudgetPool {
    pub(crate) const ALL: [Self; POOL_COUNT] = [
        Self::BlockCache,
        Self::TableReader,
        Self::ActiveMutable,
        Self::FrozenMutable,
        Self::MaintenanceQueue,
        Self::GeneratedArtifact,
        Self::ManifestCatalog,
    ];

    const fn index(self) -> usize {
        match self {
            Self::BlockCache => 0,
            Self::TableReader => 1,
            Self::ActiveMutable => 2,
            Self::FrozenMutable => 3,
            Self::MaintenanceQueue => 4,
            Self::GeneratedArtifact => 5,
            Self::ManifestCatalog => 6,
        }
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::BlockCache => "block_cache",
            Self::TableReader => "table_reader",
            Self::ActiveMutable => "active_mutable",
            Self::FrozenMutable => "frozen_mutable",
            Self::MaintenanceQueue => "maintenance_queue",
            Self::GeneratedArtifact => "generated_artifact",
            Self::ManifestCatalog => "manifest_catalog",
        }
    }
}

impl StorageBudgetUsage {
    pub(crate) const fn new(
        budget: StorageRuntimeBudget,
        pool: StorageBudgetPool,
        used_bytes: u64,
        used_count: u64,
    ) -> Self {
        Self {
            pool,
            used_bytes,
            limit_bytes: budget.pool_limit_bytes(pool),
            used_count,
            limit_count: budget.pool_limit_count(pool),
        }
    }

    pub(crate) const fn pool(self) -> StorageBudgetPool {
        self.pool
    }

    pub(crate) const fn used_bytes(self) -> u64 {
        self.used_bytes
    }

    pub(crate) const fn limit_bytes(self) -> u64 {
        self.limit_bytes
    }

    pub(crate) const fn used_count(self) -> u64 {
        self.used_count
    }

    pub(crate) const fn limit_count(self) -> Option<u64> {
        self.limit_count
    }
}

impl StorageBudgetSnapshot {
    fn from_state(budget: StorageRuntimeBudget, state: StorageBudgetCounters) -> Self {
        let usages = StorageBudgetPool::ALL.map(|pool| {
            StorageBudgetUsage::new(budget, pool, state.0[pool.index()], state.1[pool.index()])
        });
        Self { budget, usages }
    }

    pub(crate) const fn budget(&self) -> StorageRuntimeBudget {
        self.budget
    }

    pub(crate) fn usage(&self, pool: StorageBudgetPool) -> StorageBudgetUsage {
        self.usages[pool.index()]
    }

    pub(crate) fn usages(&self) -> &[StorageBudgetUsage] {
        &self.usages
    }

    pub(crate) fn pressure(&self, pool: StorageBudgetPool) -> StorageBudgetPressureSeverity {
        pressure_severity(self.usage(pool))
    }

    pub(crate) fn with_usage(
        mut self,
        pool: StorageBudgetPool,
        used_bytes: u64,
        used_count: u64,
    ) -> Self {
        self.usages[pool.index()] =
            StorageBudgetUsage::new(self.budget, pool, used_bytes, used_count);
        self
    }
}

impl StorageBudgetLedger {
    pub(crate) fn new(budget: StorageRuntimeBudget) -> LifecycleResult<Self> {
        budget.validate()?;
        Ok(Self {
            budget,
            state: Arc::new(Mutex::new(empty_budget_counters())),
            runtime_total_bytes: Arc::new(AtomicU64::new(0)),
        })
    }

    pub(crate) const fn budget(&self) -> StorageRuntimeBudget {
        self.budget
    }

    /// Record the database-wide runtime memory contribution (memtables + resident owned tables +
    /// block cache, summed across all branches). The maintenance loop refreshes this so the
    /// per-branch commit-admission path can consult a database-wide total.
    pub(crate) fn set_runtime_total_bytes(&self, bytes: u64) {
        self.runtime_total_bytes.store(bytes, Ordering::Relaxed);
    }

    pub(crate) fn runtime_total_bytes(&self) -> u64 {
        self.runtime_total_bytes.load(Ordering::Relaxed)
    }

    /// Database-wide live Strata-owned bytes: the ledger-charged pools (in-flight operation
    /// reservations) plus the last-recorded runtime contribution. The basis for the global budget.
    pub(crate) fn total_used_bytes(&self) -> u64 {
        let ledger_bytes = {
            let state = self
                .state
                .lock()
                .map_or_else(|poisoned| *poisoned.into_inner(), |guard| *guard);
            state
                .0
                .iter()
                .fold(0u64, |total, &bytes| total.saturating_add(bytes))
        };
        ledger_bytes.saturating_add(self.runtime_total_bytes())
    }

    /// Database-wide memory pressure: the live total against the configured total budget.
    pub(crate) fn global_pressure(&self) -> StorageBudgetPressureSeverity {
        global_total_pressure_severity(self.total_used_bytes(), self.budget.total_bytes())
    }

    /// C3a: global pressure with `excluded_bytes` carved out of the total.
    /// The preheat gates on this with the block-cache resident bytes
    /// excluded: the cache pool is self-evicting and budget-bounded by
    /// construction, so a cache-at-capacity total is the pool's INTENDED
    /// state — gating the fill on a total the fill itself raises was a
    /// self-throttle that froze coverage at ~85% (measured: permanent
    /// deferral once resident + cache crossed the 80% high water).
    pub(crate) fn global_pressure_excluding(
        &self,
        excluded_bytes: u64,
    ) -> StorageBudgetPressureSeverity {
        global_total_pressure_severity(
            self.total_used_bytes().saturating_sub(excluded_bytes),
            self.budget.total_bytes(),
        )
    }

    /// Whether admitting `additional_bytes` would push the database-wide total over the budget.
    pub(crate) fn would_exceed_total(&self, additional_bytes: u64) -> bool {
        self.total_used_bytes().saturating_add(additional_bytes) > self.budget.total_bytes()
    }

    pub(crate) fn reserve(
        &self,
        pool: StorageBudgetPool,
        bytes: u64,
        count: u64,
        reason: &'static str,
    ) -> LifecycleResult<StorageBudgetReservation> {
        let mut state = self.lock_state()?;
        check_available(self.budget, *state, pool, bytes, count, reason)?;
        let index = pool.index();
        state.0[index] =
            state.0[index]
                .checked_add(bytes)
                .ok_or(LifecycleError::StorageBudgetExceeded {
                    pool,
                    requested_bytes: bytes,
                    used_bytes: state.0[index],
                    limit_bytes: self.budget.pool_limit_bytes(pool),
                    requested_count: count,
                    used_count: state.1[index],
                    limit_count: self.budget.pool_limit_count(pool),
                    reason: "budget byte accounting overflow",
                })?;
        state.1[index] =
            state.1[index]
                .checked_add(count)
                .ok_or(LifecycleError::StorageBudgetExceeded {
                    pool,
                    requested_bytes: bytes,
                    used_bytes: state.0[index],
                    limit_bytes: self.budget.pool_limit_bytes(pool),
                    requested_count: count,
                    used_count: state.1[index],
                    limit_count: self.budget.pool_limit_count(pool),
                    reason: "budget count accounting overflow",
                })?;
        Ok(StorageBudgetReservation {
            ledger: self.clone(),
            pool,
            bytes,
            count,
            released: false,
        })
    }

    pub(crate) fn check_available(
        &self,
        pool: StorageBudgetPool,
        bytes: u64,
        count: u64,
        reason: &'static str,
    ) -> LifecycleResult<()> {
        let state = self.lock_state()?;
        check_available(self.budget, *state, pool, bytes, count, reason)
    }

    pub(crate) fn snapshot(&self) -> StorageBudgetSnapshot {
        let state = self
            .state
            .lock()
            .map_or_else(|poisoned| *poisoned.into_inner(), |guard| *guard);
        StorageBudgetSnapshot::from_state(self.budget, state)
    }

    fn release(&self, pool: StorageBudgetPool, bytes: u64, count: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let index = pool.index();
        state.0[index] = state.0[index].saturating_sub(bytes);
        state.1[index] = state.1[index].saturating_sub(count);
    }

    fn lock_state(&self) -> LifecycleResult<MutexGuard<'_, StorageBudgetCounters>> {
        self.state
            .lock()
            .map_err(|_| LifecycleError::MaintenanceFailed {
                reason: "storage budget ledger lock is poisoned",
            })
    }
}

impl StorageBudgetReservation {
    pub(crate) const fn pool(&self) -> StorageBudgetPool {
        self.pool
    }

    pub(crate) const fn bytes(&self) -> u64 {
        self.bytes
    }

    pub(crate) const fn count(&self) -> u64 {
        self.count
    }

    pub(crate) fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if !self.released {
            self.ledger.release(self.pool, self.bytes, self.count);
            self.released = true;
        }
    }
}

impl Drop for StorageBudgetReservation {
    fn drop(&mut self) {
        self.release_inner();
    }
}

impl<'a> BudgetedCommitBranch<'a> {
    pub(crate) fn new(branch: &'a mut BranchLocalState, ledger: &'a StorageBudgetLedger) -> Self {
        Self { branch, ledger }
    }
}

impl CommitBranchApplyTarget for BudgetedCommitBranch<'_> {
    fn branch_id(&self) -> strata_core::BranchId {
        self.branch.branch_id()
    }

    fn max_commit_version(&self) -> Option<CommitVersion> {
        self.branch.max_commit_version()
    }

    fn capture_read_view(&self) -> CommitRuntimeResult<crate::branch::read::BranchReadView> {
        self.branch.capture_read_view().map_err(|source| {
            CommitRuntimeError::lower_layer_with(
                CommitLowerLayer::BranchRuntime,
                "branch read view capture failed",
                source,
            )
        })
    }

    fn validate_committed_rows_before_apply(
        &self,
        rows: &[crate::row::StorageRow],
    ) -> CommitRuntimeResult<()> {
        require_active_rows_budget(self.ledger, self.branch, rows).map_err(|source| {
            CommitRuntimeError::lower_layer_with(
                CommitLowerLayer::StorageBudget,
                "storage budget rejected commit rows",
                source,
            )
        })
    }

    fn observe_commit_instant(
        &mut self,
        commit_version: CommitVersion,
        instant: strata_core::Timestamp,
    ) {
        self.branch
            .retained_timeline()
            .observe_committed_at(commit_version, instant);
    }

    fn append_committed_rows_atomically(
        &mut self,
        rows: Vec<crate::row::StorageRow>,
    ) -> CommitRuntimeResult<()> {
        self.branch
            .append_committed_rows_atomically(rows)
            .map(|_| ())
            .map_err(|source| {
                CommitRuntimeError::lower_layer_with(
                    CommitLowerLayer::BranchRuntime,
                    "branch state rejected commit rows",
                    source,
                )
            })
    }
}

fn require_active_rows_budget(
    ledger: &StorageBudgetLedger,
    branch: &BranchLocalState,
    rows: &[crate::row::StorageRow],
) -> LifecycleResult<()> {
    let requested = estimate_rows_active_bytes(rows)?;
    let current = branch.active().approximate_size_bytes() as u64;
    let projected =
        current
            .checked_add(requested)
            .ok_or(LifecycleError::StorageBudgetExceeded {
                pool: StorageBudgetPool::ActiveMutable,
                requested_bytes: requested,
                used_bytes: current,
                limit_bytes: ledger
                    .budget()
                    .pool_limit_bytes(StorageBudgetPool::ActiveMutable),
                requested_count: 0,
                used_count: 0,
                limit_count: None,
                reason: "active mutable byte accounting overflowed",
            })?;
    if projected >= branch.config().active_rotation_bytes() as u64
        && branch.frozen().len() < branch.config().max_frozen_tables()
    {
        return require_projected_rotation_budget(ledger, branch, projected);
    }
    require_projected_usage(
        ledger.budget(),
        StorageBudgetPool::ActiveMutable,
        current,
        0,
        requested,
        0,
        "commit would exceed active mutable storage budget",
    )
}

fn require_projected_rotation_budget(
    ledger: &StorageBudgetLedger,
    branch: &BranchLocalState,
    projected_active_bytes: u64,
) -> LifecycleResult<()> {
    let frozen_bytes = frozen_bytes(branch)?;
    let frozen_count = u64::try_from(branch.frozen().len()).unwrap_or(u64::MAX);
    require_projected_usage(
        ledger.budget(),
        StorageBudgetPool::FrozenMutable,
        frozen_bytes,
        frozen_count,
        projected_active_bytes,
        1,
        "rotation after commit would exceed frozen mutable storage budget",
    )
}

pub(crate) fn require_table_reader_budget(
    ledger: &StorageBudgetLedger,
    bytes: u64,
    reason: &'static str,
) -> LifecycleResult<()> {
    ledger.check_available(StorageBudgetPool::TableReader, bytes, 1, reason)
}

pub(crate) fn require_generated_artifact_budget(
    ledger: &StorageBudgetLedger,
    bytes: u64,
    reason: &'static str,
) -> LifecycleResult<()> {
    ledger.check_available(StorageBudgetPool::GeneratedArtifact, bytes, 0, reason)
}

pub(crate) fn require_manifest_catalog_budget(
    ledger: &StorageBudgetLedger,
    bytes: u64,
    count: u64,
    reason: &'static str,
) -> LifecycleResult<()> {
    ledger.check_available(StorageBudgetPool::ManifestCatalog, bytes, count, reason)
}

pub(crate) fn require_rotate_budget(
    ledger: &StorageBudgetLedger,
    branch: &BranchLocalState,
) -> LifecycleResult<()> {
    if branch.active().is_empty() {
        return Ok(());
    }
    let active_bytes = branch.active().approximate_size_bytes() as u64;
    let frozen_bytes = frozen_bytes(branch)?;
    let frozen_count = u64::try_from(branch.frozen().len()).unwrap_or(u64::MAX);
    require_projected_usage(
        ledger.budget(),
        StorageBudgetPool::FrozenMutable,
        frozen_bytes,
        frozen_count,
        active_bytes,
        1,
        "rotation would exceed frozen mutable storage budget",
    )
}

/// How a flush should handle rotating the active table under the
/// frozen-mutable pool. Deferring (or failing) the whole flush on a rotate
/// refusal livelocks under saturation: the frozen backlog the flush would
/// drain is precisely what frees the pool, so the flush must run without
/// rotating and let a later flush rotate into the freed pool. Rotation is
/// either performed exactly as before or skipped entirely — never partially
/// applied.
#[derive(Debug)]
pub(crate) enum FlushRotationDecision {
    /// The pool affords the rotation: seal the active table, then flush.
    Rotate,
    /// The pool is exhausted but a frozen backlog exists: flush it without
    /// rotating.
    FlushBacklogWithoutRotation,
    /// The pool is exhausted and nothing is frozen: defer with the typed
    /// refusal — there is no backlog to convert into budget.
    Defer(LifecycleError),
}

pub(crate) fn decide_flush_rotation(
    ledger: &StorageBudgetLedger,
    branch: &BranchLocalState,
) -> FlushRotationDecision {
    match require_rotate_budget(ledger, branch) {
        Ok(()) => FlushRotationDecision::Rotate,
        Err(error) => {
            // Only a budget refusal may be converted into progress on the
            // backlog; any other error class defers with its typed error so
            // nothing is ever silently swallowed.
            let budget_refusal = matches!(error, LifecycleError::StorageBudgetExceeded { .. });
            if budget_refusal && branch.frozen_table_count() > 0 {
                FlushRotationDecision::FlushBacklogWithoutRotation
            } else {
                FlushRotationDecision::Defer(error)
            }
        }
    }
}

pub(crate) fn estimate_commit_batch_active_bytes(batch: &CommitBatch) -> LifecycleResult<u64> {
    if batch.mutations().is_empty() {
        return Ok(0);
    }
    let mut total = COMMIT_TIMELINE_ACTIVE_BYTE_RESERVE;
    for mutation in batch.mutations() {
        let row = storage_row_for_mutation_estimate(mutation);
        total = add_estimated_row_bytes(total, &row)?;
    }
    Ok(total)
}

pub(crate) fn projected_commit_rotation_would_exceed_frozen_budget(
    ledger: &StorageBudgetLedger,
    branch: &BranchLocalState,
    incoming_active_bytes: u64,
) -> LifecycleResult<bool> {
    if incoming_active_bytes == 0 {
        return Ok(false);
    }
    let current_active = branch.active().approximate_size_bytes() as u64;
    let projected_active = current_active.checked_add(incoming_active_bytes).ok_or(
        LifecycleError::StorageBudgetExceeded {
            pool: StorageBudgetPool::ActiveMutable,
            requested_bytes: incoming_active_bytes,
            used_bytes: current_active,
            limit_bytes: ledger
                .budget()
                .pool_limit_bytes(StorageBudgetPool::ActiveMutable),
            requested_count: 0,
            used_count: 0,
            limit_count: None,
            reason: "active mutable byte accounting overflowed",
        },
    )?;
    if projected_active < branch.config().active_rotation_bytes() as u64
        || branch.frozen().len() >= branch.config().max_frozen_tables()
    {
        return Ok(false);
    }
    let frozen_bytes = frozen_bytes(branch)?;
    let limit = ledger
        .budget()
        .pool_limit_bytes(StorageBudgetPool::FrozenMutable);
    let projected_rotation_bytes = frozen_bytes.checked_add(projected_active).ok_or(
        LifecycleError::StorageBudgetExceeded {
            pool: StorageBudgetPool::FrozenMutable,
            requested_bytes: projected_active,
            used_bytes: frozen_bytes,
            limit_bytes: limit,
            requested_count: 1,
            used_count: u64::try_from(branch.frozen().len()).unwrap_or(u64::MAX),
            limit_count: ledger
                .budget()
                .pool_limit_count(StorageBudgetPool::FrozenMutable),
            reason: "rotation after commit would exceed frozen mutable storage budget",
        },
    )?;
    Ok(projected_rotation_bytes > limit)
}

pub(crate) fn require_maintenance_enqueue_budget(
    ledger: &StorageBudgetLedger,
    maintenance_status: MaintenanceExecutorStatus,
) -> LifecycleResult<()> {
    let used_count = u64::try_from(maintenance_task_count(maintenance_status)).unwrap_or(u64::MAX);
    let used_bytes = used_count.saturating_mul(MAINTENANCE_TASK_METADATA_BYTES);
    require_projected_usage(
        ledger.budget(),
        StorageBudgetPool::MaintenanceQueue,
        used_bytes,
        used_count,
        MAINTENANCE_TASK_METADATA_BYTES,
        1,
        "maintenance queue would exceed storage budget",
    )
}

pub(crate) fn snapshot_with_runtime_usage(
    ledger: &StorageBudgetLedger,
    branch: &BranchLocalState,
    maintenance_status: MaintenanceExecutorStatus,
) -> StorageBudgetSnapshot {
    let active_bytes = branch.active().approximate_size_bytes() as u64;
    let frozen_bytes = frozen_bytes(branch).unwrap_or(u64::MAX);
    let frozen_count = u64::try_from(branch.frozen().len()).unwrap_or(u64::MAX);
    let pending_count =
        u64::try_from(maintenance_task_count(maintenance_status)).unwrap_or(u64::MAX);
    let pending_bytes = pending_count.saturating_mul(MAINTENANCE_TASK_METADATA_BYTES);
    ledger
        .snapshot()
        .with_usage(StorageBudgetPool::ActiveMutable, active_bytes, 0)
        .with_usage(StorageBudgetPool::FrozenMutable, frozen_bytes, frozen_count)
        .with_usage(
            StorageBudgetPool::MaintenanceQueue,
            pending_bytes,
            pending_count,
        )
}

fn maintenance_task_count(status: MaintenanceExecutorStatus) -> usize {
    status.pending_tasks().saturating_add(status.active_tasks())
}

fn estimate_rows_active_bytes(rows: &[crate::row::StorageRow]) -> LifecycleResult<u64> {
    let mut total = 0_u64;
    for row in rows {
        total = add_estimated_row_bytes(total, row)?;
    }
    Ok(total)
}

fn storage_row_for_mutation_estimate(mutation: &CommitMutation) -> StorageRow {
    let estimate_version = CommitVersion::new(1);
    let estimate_timestamp = Timestamp::from_micros(1);
    match mutation {
        CommitMutation::Put {
            key,
            value,
            expires_at,
            ..
        } => StorageRow::put(
            key.clone(),
            estimate_version,
            estimate_timestamp,
            expiry_timestamp_for_estimate(*expires_at),
            value.clone(),
        ),
        CommitMutation::Delete { key } => {
            StorageRow::tombstone(key.clone(), estimate_version, estimate_timestamp)
        }
    }
}

const fn expiry_timestamp_for_estimate(expiry: CommitExpiry) -> Timestamp {
    match expiry {
        CommitExpiry::None => Timestamp::EPOCH,
        CommitExpiry::At(timestamp) => timestamp,
    }
}

fn add_estimated_row_bytes(total: u64, row: &crate::row::StorageRow) -> LifecycleResult<u64> {
    let row_bytes = TableRow::new(row.clone()).approximate_size_bytes() as u64;
    total
        .checked_add(row_bytes)
        .ok_or(LifecycleError::StorageBudgetExceeded {
            pool: StorageBudgetPool::ActiveMutable,
            requested_bytes: row_bytes,
            used_bytes: total,
            limit_bytes: u64::MAX,
            requested_count: 0,
            used_count: 0,
            limit_count: None,
            reason: "commit byte estimate overflowed",
        })
}

fn frozen_bytes(branch: &BranchLocalState) -> LifecycleResult<u64> {
    branch.frozen().iter().try_fold(0_u64, |total, table| {
        total
            .checked_add(table.approximate_size_bytes() as u64)
            .ok_or(LifecycleError::StorageBudgetExceeded {
                pool: StorageBudgetPool::FrozenMutable,
                requested_bytes: table.approximate_size_bytes() as u64,
                used_bytes: total,
                limit_bytes: u64::MAX,
                requested_count: 0,
                used_count: 0,
                limit_count: None,
                reason: "frozen byte accounting overflowed",
            })
    })
}

fn require_projected_usage(
    budget: StorageRuntimeBudget,
    pool: StorageBudgetPool,
    used_bytes: u64,
    used_count: u64,
    requested_bytes: u64,
    requested_count: u64,
    reason: &'static str,
) -> LifecycleResult<()> {
    let state = state_with_usage(pool, used_bytes, used_count);
    check_available(
        budget,
        state,
        pool,
        requested_bytes,
        requested_count,
        reason,
    )
}

fn state_with_usage(
    pool: StorageBudgetPool,
    used_bytes: u64,
    used_count: u64,
) -> StorageBudgetCounters {
    let mut state = empty_budget_counters();
    state.0[pool.index()] = used_bytes;
    state.1[pool.index()] = used_count;
    state
}

fn check_available(
    budget: StorageRuntimeBudget,
    state: StorageBudgetCounters,
    pool: StorageBudgetPool,
    requested_bytes: u64,
    requested_count: u64,
    reason: &'static str,
) -> LifecycleResult<()> {
    let index = pool.index();
    let used_bytes = state.0[index];
    let used_count = state.1[index];
    let limit_bytes = budget.pool_limit_bytes(pool);
    let limit_count = budget.pool_limit_count(pool);
    let projected_bytes =
        used_bytes
            .checked_add(requested_bytes)
            .ok_or(LifecycleError::StorageBudgetExceeded {
                pool,
                requested_bytes,
                used_bytes,
                limit_bytes,
                requested_count,
                used_count,
                limit_count,
                reason: "budget byte accounting overflow",
            })?;
    let projected_count =
        used_count
            .checked_add(requested_count)
            .ok_or(LifecycleError::StorageBudgetExceeded {
                pool,
                requested_bytes,
                used_bytes,
                limit_bytes,
                requested_count,
                used_count,
                limit_count,
                reason: "budget count accounting overflow",
            })?;
    if projected_bytes > limit_bytes
        || limit_count.is_some_and(|limit_count| projected_count > limit_count)
    {
        return Err(LifecycleError::StorageBudgetExceeded {
            pool,
            requested_bytes,
            used_bytes,
            limit_bytes,
            requested_count,
            used_count,
            limit_count,
            reason,
        });
    }
    Ok(())
}

/// RocksDB-aligned upper bound on the per-memtable rotation (flush) size, independent of the
/// memory budget: the write buffer stays fixed rather than growing with RAM, so the freed
/// budget can go to the block cache. A budget-scaled memtable makes `L0` files huge and lets
/// one compaction monopolize the maintenance lane. The `ActiveMutable` pool still bounds total
/// active plus frozen memory; this caps only a single rotation.
pub(crate) const MAX_ACTIVE_ROTATION_BYTES: usize = 64 * 1024 * 1024;

pub(crate) fn active_rotation_bytes_from_budget(budget: StorageRuntimeBudget) -> usize {
    let pool = usize::try_from(budget.pool_limit_bytes(StorageBudgetPool::ActiveMutable))
        .unwrap_or(usize::MAX);
    pool.min(MAX_ACTIVE_ROTATION_BYTES)
}

/// Floor for the frozen-coupled cache rotation threshold. Budgets derived by
/// [`StorageRuntimeBudget::from_total_bytes_for_cache`] always sit far above
/// it (the 1MB minimum budget yields an ~80KiB half-frozen bound); only
/// hand-crafted degenerate shapes (tiny frozen pools in tests) hit the floor,
/// and they keep the legacy active-pool-only behavior.
const CACHE_MIN_ROTATION_BYTES: usize = 64 * 1024;

/// Cache-mode rotation threshold (#2541): additionally bounded by HALF the
/// frozen pool, so a rotation's sealed table — including the per-commit
/// overshoot past the threshold — always fits the pool, and the inline drain
/// then returns it to empty. This keeps cache mode functional at any budget
/// size instead of refusing commits at the first rotation when the frozen
/// pool cannot hold a 64MB table.
pub(crate) fn active_rotation_bytes_from_budget_for_cache(budget: StorageRuntimeBudget) -> usize {
    let frozen = usize::try_from(budget.pool_limit_bytes(StorageBudgetPool::FrozenMutable))
        .unwrap_or(usize::MAX);
    active_rotation_bytes_from_budget(budget).min((frozen / 2).max(CACHE_MIN_ROTATION_BYTES))
}

const fn empty_budget_counters() -> StorageBudgetCounters {
    ([0; POOL_COUNT], [0; POOL_COUNT])
}

fn pressure_severity(usage: StorageBudgetUsage) -> StorageBudgetPressureSeverity {
    if usage.used_bytes == 0 && usage.used_count == 0 {
        return StorageBudgetPressureSeverity::Normal;
    }
    if usage.used_bytes > usage.limit_bytes
        || usage
            .limit_count
            .is_some_and(|limit_count| usage.used_count > limit_count)
    {
        return match usage.pool {
            StorageBudgetPool::ActiveMutable => {
                StorageBudgetPressureSeverity::RejectMutatingAdmission
            }
            StorageBudgetPool::MaintenanceQueue
            | StorageBudgetPool::GeneratedArtifact
            | StorageBudgetPool::ManifestCatalog => {
                StorageBudgetPressureSeverity::RejectOptionalWork
            }
            StorageBudgetPool::BlockCache => StorageBudgetPressureSeverity::Evicting,
            StorageBudgetPool::TableReader | StorageBudgetPool::FrozenMutable => {
                StorageBudgetPressureSeverity::DeferOptionalMaintenance
            }
        };
    }
    if usage.limit_bytes == 0 {
        return StorageBudgetPressureSeverity::Normal;
    }
    let high_water = usage.limit_bytes.saturating_mul(4) / 5;
    if usage.used_bytes >= high_water {
        match usage.pool {
            StorageBudgetPool::BlockCache => StorageBudgetPressureSeverity::Evicting,
            StorageBudgetPool::ActiveMutable => {
                StorageBudgetPressureSeverity::RejectMutatingAdmission
            }
            StorageBudgetPool::MaintenanceQueue
            | StorageBudgetPool::GeneratedArtifact
            | StorageBudgetPool::ManifestCatalog
            | StorageBudgetPool::TableReader
            | StorageBudgetPool::FrozenMutable => {
                StorageBudgetPressureSeverity::DeferOptionalMaintenance
            }
        }
    } else {
        StorageBudgetPressureSeverity::Normal
    }
}

/// Database-wide memory pressure: maps the live total against the total budget to a severity,
/// mirroring the per-pool tiers in [`pressure_severity`]. Over budget blocks mutating admission;
/// at or above the high-water mark defers optional work so maintenance can reclaim before the cap
/// is reached.
fn global_total_pressure_severity(used: u64, limit: u64) -> StorageBudgetPressureSeverity {
    if limit == 0 || used == 0 {
        return StorageBudgetPressureSeverity::Normal;
    }
    if used > limit {
        return StorageBudgetPressureSeverity::RejectMutatingAdmission;
    }
    let high_water = limit.saturating_mul(4) / 5;
    if used >= high_water {
        StorageBudgetPressureSeverity::DeferOptionalMaintenance
    } else {
        StorageBudgetPressureSeverity::Normal
    }
}

/// Approximate resident bytes a single branch contributes to the database memory total: its active
/// and frozen memtables plus its durable owned-table readers.
pub(crate) fn branch_resident_bytes(branch: &BranchLocalState) -> u64 {
    branch
        .active_byte_count()
        .saturating_add(branch.frozen_byte_count())
        .saturating_add(branch.owned_table_byte_count())
}

/// One live branch's table set, as [`DistinctTableBytes`] keys it: a branch's tables change only
/// with its epoch, and a re-created branch has a new generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct BranchTableSetStamp {
    branch_id: BranchId,
    generation: CommitBranchGeneration,
    table_set_epoch: u64,
}

impl BranchTableSetStamp {
    pub(crate) const fn new(
        branch_id: BranchId,
        generation: CommitBranchGeneration,
        branch: &BranchLocalState,
    ) -> Self {
        Self {
            branch_id,
            generation,
            table_set_epoch: branch.table_set_epoch(),
        }
    }
}

/// #3912: the resident bytes of every distinct table the live branches hold, owned or inherited
/// through a fork's layers, each counted once however many branches share it. A table only a fork
/// child keeps alive (its source compacted it away, or was deleted) still counts, and a fork that
/// shares its source's tables costs nothing. The fold is O(tables), so its result is kept until a
/// branch's table set changes, and a commit's refresh stays O(branches) (in release builds; a
/// debug build checks the kept result against a fresh fold on every refresh).
///
/// The stamps rest on cache mode's catalog: a branch id and generation name one state for its
/// whole life (a re-created or forked branch takes a higher generation, and a deleted branch
/// leaves the live list), and the epoch only rises within that state. Durable recovery and fork
/// undo do not keep that premise, so this is not for the durable total.
#[derive(Debug, Default)]
pub(crate) struct DistinctTableBytes {
    stamps: Vec<BranchTableSetStamp>,
    bytes: u64,
    #[cfg(test)]
    folds: u64,
}

impl DistinctTableBytes {
    /// The distinct table bytes `branches` hold, refolded only if their stamps changed since the
    /// last call.
    pub(crate) fn refresh(&mut self, branches: &[(BranchTableSetStamp, &BranchLocalState)]) -> u64 {
        let unchanged = self
            .stamps
            .iter()
            .eq(branches.iter().map(|(stamp, _)| stamp));
        if unchanged {
            // Debug oracle: a table-set change that left a branch's epoch alone would leave the
            // kept total stale. Every refresh in a debug build checks it against a fresh fold.
            debug_assert_eq!(
                self.bytes,
                distinct_table_resident_bytes(branches.iter().map(|(_, branch)| *branch)),
                "the kept distinct table total diverged from a fresh fold"
            );
        } else {
            self.stamps = branches.iter().map(|(stamp, _)| *stamp).collect();
            self.bytes = distinct_table_resident_bytes(branches.iter().map(|(_, branch)| *branch));
            #[cfg(test)]
            {
                self.folds += 1;
            }
        }
        self.bytes
    }

    /// How many times [`Self::refresh`] refolded the tables.
    #[cfg(test)]
    pub(crate) const fn folds(&self) -> u64 {
        self.folds
    }
}

/// The resident bytes of every distinct table `branches` hold, owned or inherited, each counted
/// once: a fork child's inherited tables share their allocation with the source's.
pub(crate) fn distinct_table_resident_bytes<'a>(
    branches: impl IntoIterator<Item = &'a BranchLocalState>,
) -> u64 {
    let mut counted = HashSet::new();
    branches
        .into_iter()
        .flat_map(|branch| {
            branch.owned_levels().iter().flatten().chain(
                branch
                    .inherited_layers()
                    .iter()
                    .flat_map(|layer| layer.owned_levels().iter().flatten()),
            )
        })
        .filter(|table| counted.insert(table.reader().resident_allocation()))
        .fold(0u64, |total, table| {
            total.saturating_add(table.approximate_size_bytes())
        })
}

const fn require_nonzero(field: &'static str, value: u64) -> LifecycleResult<()> {
    if value == 0 {
        return Err(LifecycleError::InvalidConfig {
            field,
            reason: "must be nonzero",
        });
    }
    Ok(())
}

#[cfg(test)]
mod distinct_table_bytes_tests {
    use super::*;

    /// A case name, the branches a refresh sees, and the folds expected after it.
    type RefreshCase<'a> = (
        &'static str,
        Vec<(BranchTableSetStamp, &'a BranchLocalState)>,
        u64,
    );

    fn stamp(byte: u8, generation: u64, epoch: u64) -> BranchTableSetStamp {
        BranchTableSetStamp {
            branch_id: BranchId::from_bytes([byte; BranchId::BYTE_LEN]),
            generation: CommitBranchGeneration::new(generation).expect("generation"),
            table_set_epoch: epoch,
        }
    }

    #[test]
    fn distinct_table_bytes_refolds_only_when_a_stamp_changes() {
        let first = BranchLocalState::empty(BranchId::from_bytes([0x41; BranchId::BYTE_LEN]));
        let second = BranchLocalState::empty(BranchId::from_bytes([0x42; BranchId::BYTE_LEN]));
        let mut kept = DistinctTableBytes::default();
        let cases: [RefreshCase<'_>; 8] = [
            (
                "the first refresh folds",
                vec![(stamp(0x41, 1, 0), &first)],
                1,
            ),
            ("the same stamps keep", vec![(stamp(0x41, 1, 0), &first)], 1),
            ("a new epoch refolds", vec![(stamp(0x41, 1, 1), &first)], 2),
            (
                "a new generation refolds",
                vec![(stamp(0x41, 2, 1), &first)],
                3,
            ),
            (
                "another branch at the same generation and epoch refolds",
                vec![(stamp(0x42, 2, 1), &second)],
                4,
            ),
            (
                "an added branch refolds",
                vec![(stamp(0x41, 2, 1), &first), (stamp(0x42, 2, 1), &second)],
                5,
            ),
            (
                "the same branches keep",
                vec![(stamp(0x41, 2, 1), &first), (stamp(0x42, 2, 1), &second)],
                5,
            ),
            (
                "a removed branch refolds",
                vec![(stamp(0x42, 2, 1), &second)],
                6,
            ),
        ];
        for (case, branches, folds) in cases {
            assert_eq!(kept.refresh(&branches), 0, "{case}: no tables");
            assert_eq!(kept.folds(), folds, "{case}");
        }
    }
}

#[cfg(test)]
mod flush_rotation_tests {
    use super::*;
    use crate::row::{PhysicalKey, StorageSpaceId};
    use strata_core::{BranchId, CommitVersion, Timestamp};

    fn branch_id() -> BranchId {
        BranchId::from_bytes([0x11; BranchId::BYTE_LEN])
    }

    fn branch_with_rows(row_count: u64, rotate_into_frozen: bool) -> BranchLocalState {
        let mut branch = BranchLocalState::empty(branch_id());
        for index in 0..row_count {
            let key = PhysicalKey::new(
                branch_id(),
                "default",
                StorageSpaceId::engine(0x20).expect("engine space"),
                format!("rotation-decision-{index:04}").into_bytes(),
            )
            .expect("physical key");
            branch
                .append_committed_row(StorageRow::put(
                    key,
                    CommitVersion::new(index + 1),
                    Timestamp::from_micros(index + 1),
                    Timestamp::EPOCH,
                    vec![0x5E; 64],
                ))
                .expect("append row");
        }
        if rotate_into_frozen {
            branch.rotate_active();
        }
        branch
    }

    fn ledger_with_frozen_pool(frozen_mutable_bytes: u64) -> StorageBudgetLedger {
        StorageBudgetLedger::new(
            StorageRuntimeBudget::from_parts(StorageRuntimeBudgetParts {
                total_bytes: 4 * 1024 * 1024,
                block_cache_bytes: 0,
                table_reader_bytes: 512 * 1024,
                active_mutable_bytes: 256 * 1024,
                frozen_mutable_bytes,
                maintenance_queue_bytes: 64 * 1024,
                generated_artifact_bytes: 1024 * 1024,
                manifest_catalog_bytes: 256 * 1024,
                max_open_readers: 32,
                max_frozen_tables: 8,
                max_pending_maintenance_tasks: 64,
            })
            .expect("test budget is valid"),
        )
        .expect("test ledger")
    }

    #[test]
    fn affordable_rotation_decides_rotate() {
        let branch = branch_with_rows(4, false);
        let ledger = ledger_with_frozen_pool(1024 * 1024);
        assert!(matches!(
            decide_flush_rotation(&ledger, &branch),
            FlushRotationDecision::Rotate
        ));
    }

    #[test]
    fn refused_rotation_with_a_frozen_backlog_flushes_without_rotating() {
        // Frozen already holds a sealed table and the pool cannot take the
        // active bytes too: the flush must proceed on the backlog.
        let mut branch = branch_with_rows(8, true);
        for index in 100..104u64 {
            let key = PhysicalKey::new(
                branch_id(),
                "default",
                StorageSpaceId::engine(0x20).expect("engine space"),
                format!("rotation-decision-{index:04}").into_bytes(),
            )
            .expect("physical key");
            branch
                .append_committed_row(StorageRow::put(
                    key,
                    CommitVersion::new(index),
                    Timestamp::from_micros(index),
                    Timestamp::EPOCH,
                    vec![0x5E; 64],
                ))
                .expect("append row");
        }
        assert!(
            branch.frozen_table_count() > 0,
            "staging must freeze a table"
        );
        let ledger = ledger_with_frozen_pool(1);
        assert!(matches!(
            decide_flush_rotation(&ledger, &branch),
            FlushRotationDecision::FlushBacklogWithoutRotation
        ));
    }

    #[test]
    fn refused_rotation_with_nothing_frozen_defers_with_the_typed_refusal() {
        // Nothing frozen to convert into budget: the only sound outcome is a
        // typed deferral carrying the budget refusal.
        let branch = branch_with_rows(4, false);
        assert_eq!(branch.frozen_table_count(), 0);
        let ledger = ledger_with_frozen_pool(1);
        match decide_flush_rotation(&ledger, &branch) {
            FlushRotationDecision::Defer(error) => {
                assert!(
                    matches!(error, LifecycleError::StorageBudgetExceeded { .. }),
                    "deferral must carry the budget refusal: {error:?}"
                );
            }
            other => panic!("expected a deferral, got {other:?}"),
        }
    }
}
