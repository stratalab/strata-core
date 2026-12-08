//! Byte-oriented KV service.

use std::collections::BTreeSet;

use strata_core::{CommitVersion, Timestamp};

use crate::branch::catalog::BranchCatalogRecord;
use crate::branch::BranchName;
use crate::commit::CommitOutcome;
use crate::control::ControlPlane;
use crate::diagnostics::{EngineError, EngineResult};
use crate::persistence::{
    decode_kv_key, encode_kv_key, encode_kv_key_bytes, encode_kv_space_prefix, exclusive_after_key,
    next_prefix, BranchWriter, CommitPlan, PersistenceReadRow, ReadSelector, RowAddress, RowClass,
    RowMutation, RowReads, StoragePersistence,
};

use super::{
    KvBatchDeleteOutcome, KvBatchPutOutcome, KvDeleteOutcome, KvHistory, KvHistoryRow, KvKey,
    KvListPage, KvSample, KvScanRow, KvValue, KvVersionedValue, KvWriteOutcome, ProductSpace,
};

const KV_SCAN_RAW_PAGE_MIN: usize = 64;
const KV_SCAN_RAW_PAGE_MAX: usize = 4096;

/// Service for byte-oriented KV operations.
///
/// # Reading the past
///
/// The `*_at` reads take a commit timestamp: a position on the logical commit
/// clock, such as the `timestamp()` of the commit a write acknowledged. It is
/// not a wall-clock time; see [`Timestamp`]. To read as of a wall-clock
/// instant, resolve it first with
/// [`Database::resolve_wall_clock`](crate::Database::resolve_wall_clock).
/// The `*_at_version` reads take a commit version instead.
pub struct KvService<'a> {
    persistence: &'a StoragePersistence,
    /// Where this service's reads are answered: live, or one read view
    /// while a read operation runs (#3782).
    reads: RowReads<'a>,
    control: &'a ControlPlane,
    branch: BranchName,
    space: ProductSpace,
}

impl<'a> KvService<'a> {
    pub(crate) const fn new(
        persistence: &'a StoragePersistence,
        control: &'a ControlPlane,
        branch: BranchName,
        space: ProductSpace,
    ) -> Self {
        Self {
            persistence,
            reads: RowReads::Live(persistence),
            control,
            branch,
            space,
        }
    }

    /// Runs the read operation `read` against one read view of this
    /// service's branch, so every read it makes answers from one snapshot
    /// and a commit that lands while it runs is visible to all of it or to
    /// none of it (#3782). A read running in a view never opens another.
    fn in_one_view<T>(
        &mut self,
        read: impl FnOnce(&mut KvService<'_>) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        debug_assert!(
            matches!(self.reads, RowReads::Live(_)),
            "a read operation opens one view; a read running in a view does not open another"
        );
        let record = self.branch_record()?;
        let view = self.persistence.read_view(record.storage_branch_id())?;
        read(&mut KvService {
            persistence: self.persistence,
            reads: RowReads::View(&view),
            control: self.control,
            branch: self.branch.clone(),
            space: self.space.clone(),
        })
    }

    /// Writes a KV value.
    ///
    /// The returned outcome carries the create-vs-update fact computed by the
    /// engine, so callers never need a separate existence probe (rule 7).
    pub fn put(&mut self, key: KvKey, value: KvValue) -> Result<KvWriteOutcome, EngineError> {
        let outcome = self.put_batch([(key, value)])?;
        let created = outcome.created().first().copied().unwrap_or(false);
        Ok(KvWriteOutcome::new(outcome.commit(), created))
    }

    /// Writes multiple KV values in one commit.
    ///
    /// The engine determines whether each key was a create or an update by
    /// reading its latest visible state before the batch commits; duplicate keys
    /// are rejected, so the per-input flags stay positional with the input.
    pub fn put_batch<I>(&mut self, entries: I) -> Result<KvBatchPutOutcome, EngineError>
    where
        I: IntoIterator<Item = (KvKey, KvValue)>,
    {
        // The caller's iterator is drained before the writer is taken: it is
        // the caller's code, and may itself write this branch (#3782).
        let entries = entries.into_iter().collect::<Vec<_>>();
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let mut seen = BTreeSet::new();
        let mut mutations = Vec::with_capacity(entries.len());
        let mut created = Vec::with_capacity(entries.len());
        for (key, value) in entries {
            let encoded_key = self.encode_batch_key(key, &mut seen)?;
            let address = RowAddress::new(record.storage_branch_id(), RowClass::Kv, encoded_key);
            let existed = self
                .reads
                .read_row(address.clone(), ReadSelector::Latest)?
                .is_some_and(|row| !row.is_tombstone());
            created.push(!existed);
            mutations.push(RowMutation::put(address, value.into_bytes()));
        }
        let commit = self.commit_batch(&writer, &record, mutations)?;
        Ok(KvBatchPutOutcome::new(commit, created))
    }

    /// Reads the latest visible KV value.
    pub fn get(&mut self, key: &KvKey) -> Result<Option<KvValue>, EngineError> {
        Ok(self.get_versioned(key)?.map(KvVersionedValue::into_value))
    }

    /// Reads the latest visible KV value with commit metadata.
    pub fn get_versioned(&mut self, key: &KvKey) -> Result<Option<KvVersionedValue>, EngineError> {
        let branch_id = self.read_branch_id()?;
        let address = self.row_address_for_branch(branch_id, key);
        let Some(row) = self.reads.read_row(address, ReadSelector::Latest)? else {
            return Ok(None);
        };
        versioned_value_from_row(&row)
    }

    /// Reads a KV value at a commit version.
    pub fn get_at_version(
        &mut self,
        key: &KvKey,
        version: CommitVersion,
    ) -> Result<Option<KvValue>, EngineError> {
        let record = self.branch_record()?;
        let address = self.row_address(&record, key);
        let Some(row) = self
            .reads
            .read_row(address, ReadSelector::AtVersion(version))?
        else {
            return Ok(None);
        };
        value_from_row(&row)
    }

    /// Reads a KV value at a commit timestamp.
    pub fn get_at(
        &mut self,
        key: &KvKey,
        timestamp: Timestamp,
    ) -> Result<Option<KvValue>, EngineError> {
        Ok(self
            .get_versioned_at(key, timestamp)?
            .map(KvVersionedValue::into_value))
    }

    /// Reads a KV value at a commit timestamp with commit metadata.
    pub fn get_versioned_at(
        &mut self,
        key: &KvKey,
        timestamp: Timestamp,
    ) -> Result<Option<KvVersionedValue>, EngineError> {
        let record = self.branch_record()?;
        let address = self.row_address(&record, key);
        let Some(row) = self
            .reads
            .read_row(address, ReadSelector::AtTimestamp(timestamp))?
        else {
            return Ok(None);
        };
        versioned_value_from_row(&row)
    }

    /// #3112 S4: joins each history row to its commit's wall-clock instant.
    ///
    /// One batched lookup for the whole history rather than one per row: the
    /// question is inherently plural, and the index answers it under a single
    /// lock. Rows keep their order, and a row whose instant is unknown keeps
    /// `None` — history stays exact even when its dates are not available.
    fn attach_committed_at(
        &mut self,
        record: &BranchCatalogRecord,
        rows: Vec<KvHistoryRow>,
    ) -> Result<Vec<KvHistoryRow>, EngineError> {
        let versions: Vec<_> = rows.iter().map(KvHistoryRow::version).collect();
        let instants = self
            .persistence
            .committed_at_for_versions(record.storage_branch_id(), &versions)?;
        Ok(rows
            .into_iter()
            .zip(instants)
            .map(|(row, instant)| row.with_committed_at(instant))
            .collect())
    }

    /// Reads full version history for a KV key.
    pub fn get_versions(&mut self, key: &KvKey) -> Result<Option<KvHistory>, EngineError> {
        let record = self.branch_record()?;
        let address = self.row_address(&record, key);
        let rows = self
            .persistence
            .read_history(&address, true)?
            .into_iter()
            .map(|row| history_row_from_row(&row))
            .collect::<EngineResult<Vec<_>>>()?;
        // #3112 S4: instants are commit-scoped, so they cannot ride on the
        // rows — join them by commit version after the read.
        let rows = self.attach_committed_at(&record, rows)?;
        Ok((!rows.is_empty()).then(|| KvHistory::new(rows)))
    }

    /// Reads multiple latest visible KV values with commit metadata.
    ///
    /// One snapshot for the whole batch: every key is read from the same
    /// version, so a commit that lands while the batch runs is visible to
    /// every key or to none.
    pub fn batch_get(
        &mut self,
        keys: &[KvKey],
    ) -> Result<Vec<Option<KvVersionedValue>>, EngineError> {
        self.batch_get_with_selector(keys, ReadSelector::Latest)
    }

    /// Reads multiple KV values with commit metadata as they were at a commit
    /// version (#3581).
    ///
    /// One pinned version for the whole batch: every key is answered from the
    /// state at `version`, so entries hydrated for a version-pinned graph
    /// result come from that version and never a mix of it and the latest
    /// state. Answers keep request order, a repeated key is answered again,
    /// and an absent key is `None`. Each answer's metadata is its row's own
    /// commit, as [`Self::get_versioned_at`] reports it.
    pub fn batch_get_at_version(
        &mut self,
        keys: &[KvKey],
        version: CommitVersion,
    ) -> Result<Vec<Option<KvVersionedValue>>, EngineError> {
        self.batch_get_with_selector(keys, ReadSelector::AtVersion(version))
    }

    /// Reads multiple KV values with commit metadata as they were at a
    /// commit timestamp (#3581) — [`Self::batch_get_at_version`] by
    /// timestamp. A timestamp outside the branch's retained history fails the
    /// whole batch with the same diagnostic a single read raises, never
    /// falling back to the latest state.
    pub fn batch_get_at(
        &mut self,
        keys: &[KvKey],
        timestamp: Timestamp,
    ) -> Result<Vec<Option<KvVersionedValue>>, EngineError> {
        self.batch_get_with_selector(keys, ReadSelector::AtTimestamp(timestamp))
    }

    /// The one batch read: one branch record, one selector, and one storage
    /// snapshot for every key, answered in request order.
    fn batch_get_with_selector(
        &mut self,
        keys: &[KvKey],
        selector: ReadSelector,
    ) -> Result<Vec<Option<KvVersionedValue>>, EngineError> {
        let record = self.branch_record()?;
        let addresses = keys
            .iter()
            .map(|key| self.row_address(&record, key))
            .collect();
        // Each answer is decoded as it is pulled, so the batch holds one raw
        // row at a time however many keys it names.
        let rows = self
            .persistence
            .read_rows(record.storage_branch_id(), addresses, selector)?;
        let mut results = Vec::with_capacity(keys.len());
        for row in rows {
            results.push(match row? {
                Some(row) => versioned_value_from_row(&row)?,
                None => None,
            });
        }
        Ok(results)
    }

    /// Returns true when the key has a latest visible value.
    pub fn exists(&mut self, key: &KvKey) -> Result<bool, EngineError> {
        Ok(self.get(key)?.is_some())
    }

    /// Checks multiple keys for latest visible values.
    pub fn batch_exists(&mut self, keys: &[KvKey]) -> Result<Vec<bool>, EngineError> {
        let record = self.branch_record()?;
        let addresses = keys
            .iter()
            .map(|key| self.row_address(&record, key))
            .collect();
        // One snapshot for every key, as `batch_get` reads them (#3757): a
        // commit that lands while the batch runs is seen by every key or none.
        self.persistence
            .read_rows(record.storage_branch_id(), addresses, ReadSelector::Latest)?
            .map(|row| Ok(row?.is_some_and(|row| !row.is_tombstone())))
            .collect()
    }

    /// Lists latest visible keys with an optional user-key prefix.
    pub fn list(&mut self, prefix: Option<&KvKey>) -> Result<Vec<KvKey>, EngineError> {
        let record = self.branch_record()?;
        let scan_prefix = self.scan_prefix(prefix);
        self.reads
            .scan_prefix(
                record.storage_branch_id(),
                RowClass::Kv,
                scan_prefix,
                ReadSelector::Latest,
                None,
            )?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .map(|row| decode_kv_key(&self.space, row.key()))
            .collect()
    }

    /// Lists latest visible keys with cursor pagination.
    pub fn list_page(
        &mut self,
        prefix: Option<&KvKey>,
        cursor: Option<&KvKey>,
        limit: usize,
    ) -> Result<KvListPage, EngineError> {
        if limit == 0 {
            return Ok(KvListPage::new(Vec::new(), false, None));
        }
        let mut keys = self.scan_keys_after_cursor(
            prefix,
            cursor,
            limit.saturating_add(1),
            ReadSelector::Latest,
        )?;
        let has_more = keys.len() > limit;
        if has_more {
            keys.truncate(limit);
        }
        let cursor = has_more.then(|| keys.last().expect("non-empty page").clone());
        Ok(KvListPage::new(keys, has_more, cursor))
    }

    /// Lists a page of keys visible at a commit timestamp. Pagination
    /// (cursor + limit) is applied in the engine — mirrors `list_page`, so
    /// the caller never materializes the whole keyset for a time-travel list.
    pub fn list_at_page(
        &mut self,
        prefix: Option<&KvKey>,
        cursor: Option<&KvKey>,
        limit: usize,
        timestamp: Timestamp,
    ) -> Result<KvListPage, EngineError> {
        if limit == 0 {
            return Ok(KvListPage::new(Vec::new(), false, None));
        }
        let mut keys = self.scan_keys_after_cursor(
            prefix,
            cursor,
            limit.saturating_add(1),
            ReadSelector::AtTimestamp(timestamp),
        )?;
        let has_more = keys.len() > limit;
        if has_more {
            keys.truncate(limit);
        }
        let cursor = has_more.then(|| keys.last().expect("non-empty page").clone());
        Ok(KvListPage::new(keys, has_more, cursor))
    }

    /// Lists keys visible at a commit timestamp.
    pub fn list_at(
        &mut self,
        prefix: Option<&KvKey>,
        timestamp: Timestamp,
    ) -> Result<Vec<KvKey>, EngineError> {
        let record = self.branch_record()?;
        self.reads
            .scan_prefix(
                record.storage_branch_id(),
                RowClass::Kv,
                self.scan_prefix(prefix),
                ReadSelector::AtTimestamp(timestamp),
                None,
            )?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .map(|row| decode_kv_key(&self.space, row.key()))
            .collect()
    }

    /// Scans latest visible rows from an inclusive start key.
    pub fn scan(
        &mut self,
        start: Option<&KvKey>,
        limit: Option<usize>,
    ) -> Result<Vec<KvScanRow>, EngineError> {
        self.scan_range(start, None, limit)
    }

    /// Scans latest visible rows in an inclusive-lower, exclusive-upper range.
    pub fn scan_range(
        &mut self,
        start: Option<&KvKey>,
        end: Option<&KvKey>,
        limit: Option<usize>,
    ) -> Result<Vec<KvScanRow>, EngineError> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let record = self.branch_record()?;
        let start = start.map_or_else(
            || encode_kv_space_prefix(&self.space),
            |key| encode_kv_key(&self.space, key),
        );
        let end = end.map_or_else(
            || next_prefix(&encode_kv_space_prefix(&self.space)),
            |key| encode_kv_key(&self.space, key),
        );
        if start >= end {
            return Ok(Vec::new());
        }
        match limit {
            Some(limit) => self.scan_range_limited(&record, start, &end, limit),
            None => self
                .reads
                .scan_range(
                    record.storage_branch_id(),
                    RowClass::Kv,
                    Some(start),
                    Some(end),
                    ReadSelector::Latest,
                    None,
                )?
                .into_iter()
                .filter(|row| !row.is_tombstone())
                .map(|row| scan_row_from_row(&self.space, &row))
                .collect(),
        }
    }

    /// Counts latest visible keys with an optional user-key prefix.
    pub fn count(&mut self, prefix: Option<&KvKey>) -> Result<u64, EngineError> {
        self.count_with_selector(prefix, ReadSelector::Latest)
    }

    /// Counts keys visible at a commit timestamp with an optional user-key prefix.
    pub fn count_at(
        &mut self,
        prefix: Option<&KvKey>,
        timestamp: Timestamp,
    ) -> Result<u64, EngineError> {
        self.count_with_selector(prefix, ReadSelector::AtTimestamp(timestamp))
    }

    fn count_with_selector(
        &mut self,
        prefix: Option<&KvKey>,
        selector: ReadSelector,
    ) -> Result<u64, EngineError> {
        let record = self.branch_record()?;
        let count = self
            .reads
            .scan_prefix(
                record.storage_branch_id(),
                RowClass::Kv,
                self.scan_prefix(prefix),
                selector,
                None,
            )?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .count();
        Ok(u64::try_from(count).unwrap_or(u64::MAX))
    }

    /// Samples latest visible rows from one prefix scan.
    pub fn sample(
        &mut self,
        prefix: Option<&KvKey>,
        count: usize,
    ) -> Result<KvSample, EngineError> {
        let record = self.branch_record()?;
        let rows = self
            .reads
            .scan_prefix(
                record.storage_branch_id(),
                RowClass::Kv,
                self.scan_prefix(prefix),
                ReadSelector::Latest,
                None,
            )?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .map(|row| scan_row_from_row(&self.space, &row))
            .collect::<EngineResult<Vec<_>>>()?;
        let total_count = u64::try_from(rows.len()).unwrap_or(u64::MAX);
        if count == 0 || rows.is_empty() {
            return Ok(KvSample::new(total_count, Vec::new()));
        }
        if count >= rows.len() {
            return Ok(KvSample::new(total_count, rows));
        }
        let row_count = rows.len();
        let sampled = (0..count)
            .map(|index| rows[(index * row_count) / count].clone())
            .collect();
        Ok(KvSample::new(total_count, sampled))
    }

    /// Deletes a KV value if present.
    pub fn delete(&mut self, key: KvKey) -> Result<KvDeleteOutcome, EngineError> {
        let outcome = self.delete_batch([key])?;
        let deleted = outcome.deleted().first().copied().unwrap_or(false);
        Ok(KvDeleteOutcome::new(deleted, outcome.commit()))
    }

    /// Deletes multiple KV values in one commit.
    pub fn delete_batch<I>(&mut self, keys: I) -> Result<KvBatchDeleteOutcome, EngineError>
    where
        I: IntoIterator<Item = KvKey>,
    {
        // The caller's iterator is drained before the writer is taken: it is
        // the caller's code, and may itself write this branch (#3782).
        let keys = keys.into_iter().collect::<Vec<_>>();
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let mut seen = BTreeSet::new();
        let mut mutations = Vec::with_capacity(keys.len());
        let mut deleted = Vec::with_capacity(keys.len());
        for key in keys {
            let encoded_key = self.encode_batch_key(key, &mut seen)?;
            let address = RowAddress::new(record.storage_branch_id(), RowClass::Kv, encoded_key);
            let exists = self
                .reads
                .read_row(address.clone(), ReadSelector::Latest)?
                .is_some_and(|row| !row.is_tombstone());
            if exists {
                mutations.push(RowMutation::delete(address));
            }
            deleted.push(exists);
        }
        if deleted.is_empty() {
            return Err(EngineError::invalid_input(
                "invalid_argument.engine.kv_batch",
                "KV batch must contain at least one mutation",
            ));
        }
        if mutations.is_empty() {
            return Ok(KvBatchDeleteOutcome::new(deleted, None));
        }
        let commit = self.commit_batch(&writer, &record, mutations)?;
        Ok(KvBatchDeleteOutcome::new(deleted, Some(commit)))
    }

    /// B4: the read paths need only the storage branch id — a `Copy` — so
    /// they skip the per-read record clone (a `BranchName` String heap
    /// alloc). The catalog lookup itself stays: it is the staleness check
    /// (no control-plane epoch exists). Write paths keep [`branch_record`]
    /// (commits need the generation and full record).
    fn read_branch_id(&self) -> Result<strata_core::BranchId, EngineError> {
        self.control.require_healthy()?;
        self.control
            .lookup_branch(&self.branch)
            .map(BranchCatalogRecord::storage_branch_id)
            .ok_or_else(|| {
                EngineError::not_found(
                    "not_found.engine.branch",
                    format!("branch `{}` does not exist", self.branch),
                )
            })
    }

    fn row_address_for_branch(&self, branch_id: strata_core::BranchId, key: &KvKey) -> RowAddress {
        RowAddress::new(branch_id, RowClass::Kv, encode_kv_key(&self.space, key))
    }

    fn branch_record(&self) -> Result<BranchCatalogRecord, EngineError> {
        self.control.require_healthy()?;
        self.control
            .lookup_branch(&self.branch)
            .cloned()
            .ok_or_else(|| {
                EngineError::not_found(
                    "not_found.engine.branch",
                    format!("branch `{}` does not exist", self.branch),
                )
            })
    }

    fn row_address(&self, record: &BranchCatalogRecord, key: &KvKey) -> RowAddress {
        RowAddress::new(
            record.storage_branch_id(),
            RowClass::Kv,
            encode_kv_key(&self.space, key),
        )
    }

    fn scan_prefix(&self, prefix: Option<&KvKey>) -> Vec<u8> {
        prefix.map_or_else(
            || encode_kv_space_prefix(&self.space),
            |key| encode_kv_key(&self.space, key),
        )
    }

    fn scan_keys_after_cursor(
        &mut self,
        prefix: Option<&KvKey>,
        cursor: Option<&KvKey>,
        limit: usize,
        selector: ReadSelector,
    ) -> Result<Vec<KvKey>, EngineError> {
        self.in_one_view(|reader| {
            reader.scan_keys_after_cursor_in_view(prefix, cursor, limit, selector)
        })
    }

    fn scan_keys_after_cursor_in_view(
        &mut self,
        prefix: Option<&KvKey>,
        cursor: Option<&KvKey>,
        limit: usize,
        selector: ReadSelector,
    ) -> Result<Vec<KvKey>, EngineError> {
        let record = self.branch_record()?;
        let prefix_start = self.scan_prefix(prefix);
        let prefix_end = next_prefix(&prefix_start);
        let mut start = cursor.map_or_else(
            || prefix_start.clone(),
            |key| encode_kv_key(&self.space, key),
        );
        if start < prefix_start {
            start = prefix_start;
        }
        if start >= prefix_end {
            return Ok(Vec::new());
        }
        let mut keys = Vec::with_capacity(limit);
        while keys.len() < limit && start < prefix_end {
            let raw_limit = limit.saturating_sub(keys.len()).saturating_add(1);
            let rows = self.reads.scan_range(
                record.storage_branch_id(),
                RowClass::Kv,
                Some(start.clone()),
                Some(prefix_end.clone()),
                selector,
                Some(raw_limit),
            )?;
            if rows.is_empty() {
                break;
            }
            for row in &rows {
                if row.is_tombstone() {
                    continue;
                }
                let key = decode_kv_key(&self.space, row.key())?;
                if cursor.is_some_and(|cursor| key.as_bytes() <= cursor.as_bytes()) {
                    continue;
                }
                if let Some(prefix) = prefix {
                    if !key.as_bytes().starts_with(prefix.as_bytes()) {
                        continue;
                    }
                }
                keys.push(key);
                if keys.len() >= limit {
                    break;
                }
            }
            let last_raw_key = rows.last().expect("non-empty raw page").key();
            start = exclusive_after_key(last_raw_key);
        }
        Ok(keys)
    }

    fn scan_range_limited(
        &mut self,
        record: &BranchCatalogRecord,
        start: Vec<u8>,
        end: &[u8],
        limit: usize,
    ) -> Result<Vec<KvScanRow>, EngineError> {
        self.in_one_view(|reader| reader.scan_range_limited_in_view(record, start, end, limit))
    }

    fn scan_range_limited_in_view(
        &mut self,
        record: &BranchCatalogRecord,
        mut start: Vec<u8>,
        end: &[u8],
        limit: usize,
    ) -> Result<Vec<KvScanRow>, EngineError> {
        let mut visible = Vec::with_capacity(limit.min(KV_SCAN_RAW_PAGE_MIN));
        while visible.len() < limit && start.as_slice() < end {
            let remaining = limit.saturating_sub(visible.len());
            let raw_limit = remaining.clamp(KV_SCAN_RAW_PAGE_MIN, KV_SCAN_RAW_PAGE_MAX);
            let rows = self.reads.scan_range(
                record.storage_branch_id(),
                RowClass::Kv,
                Some(start.clone()),
                Some(end.to_owned()),
                ReadSelector::Latest,
                Some(raw_limit),
            )?;
            if rows.is_empty() {
                break;
            }
            for row in &rows {
                if row.is_tombstone() {
                    continue;
                }
                visible.push(scan_row_from_row(&self.space, row)?);
                if visible.len() >= limit {
                    break;
                }
            }
            let last_raw_key = rows.last().expect("non-empty raw page").key();
            start = exclusive_after_key(last_raw_key);
        }
        Ok(visible)
    }

    fn encode_batch_key(
        &self,
        key: KvKey,
        seen: &mut BTreeSet<Vec<u8>>,
    ) -> Result<Vec<u8>, EngineError> {
        let key_bytes = key.into_bytes();
        let encoded_key = encode_kv_key_bytes(&self.space, &key_bytes);
        if !seen.insert(encoded_key.clone()) {
            return Err(EngineError::invalid_input(
                "invalid_argument.engine.kv_batch_duplicate_key",
                "KV batch contains duplicate keys",
            ));
        }
        Ok(encoded_key)
    }

    fn commit_batch(
        &mut self,
        writer: &BranchWriter,
        record: &BranchCatalogRecord,
        mutations: Vec<RowMutation>,
    ) -> Result<CommitOutcome, EngineError> {
        let mut mutations = mutations;
        if mutations.is_empty() {
            return Err(EngineError::invalid_input(
                "invalid_argument.engine.kv_batch",
                "KV batch must contain at least one mutation",
            ));
        }
        let user_put_count = mutations
            .iter()
            .filter(|mutation| mutation.is_put())
            .count();
        let user_delete_count = mutations
            .iter()
            .filter(|mutation| mutation.is_delete())
            .count();
        let mut space_mutations = ControlPlane::space_registration_mutations(
            self.persistence,
            writer,
            record,
            &self.space,
        )?;
        if !space_mutations.is_empty() {
            space_mutations.extend(mutations);
            mutations = space_mutations;
        }
        let plan = CommitPlan::new(
            record.storage_branch_id(),
            mutations,
            Some(record.generation()),
        );
        Ok(self
            .persistence
            .commit(writer, &plan)?
            .with_counts(user_put_count, user_delete_count))
    }
}

fn versioned_value_from_row(
    row: &PersistenceReadRow,
) -> Result<Option<KvVersionedValue>, EngineError> {
    if row.is_tombstone() {
        return Ok(None);
    }
    let value = row_value(row)?;
    Ok(Some(KvVersionedValue::new(
        value,
        row.commit_version(),
        row.commit_timestamp(),
    )))
}

fn value_from_row(row: &PersistenceReadRow) -> Result<Option<KvValue>, EngineError> {
    if row.is_tombstone() {
        return Ok(None);
    }
    row_value(row).map(Some)
}

fn history_row_from_row(row: &PersistenceReadRow) -> Result<KvHistoryRow, EngineError> {
    let value = if row.is_tombstone() {
        None
    } else {
        Some(row_value(row)?)
    };
    Ok(KvHistoryRow::new(
        value,
        row.is_tombstone(),
        row.commit_version(),
        row.commit_timestamp(),
    ))
}

fn scan_row_from_row(
    space: &ProductSpace,
    row: &PersistenceReadRow,
) -> Result<KvScanRow, EngineError> {
    let key = decode_kv_key(space, row.key())?;
    let value = row_value(row)?;
    Ok(KvScanRow::new(
        key,
        value,
        row.commit_version(),
        row.commit_timestamp(),
    ))
}

fn row_value(row: &PersistenceReadRow) -> Result<KvValue, EngineError> {
    row.value().map(KvValue::new).ok_or_else(|| {
        EngineError::corruption(
            "data_loss.engine.kv_value",
            "stored KV row is missing a value",
        )
    })
}
