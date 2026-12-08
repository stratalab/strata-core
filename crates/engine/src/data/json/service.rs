//! JSON document service.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use strata_core::{CommitVersion, Timestamp};

use crate::branch::catalog::BranchCatalogRecord;
use crate::branch::BranchName;
use crate::commit::CommitOutcome;
use crate::control::ControlPlane;
use crate::data::kv::ProductSpace;
use crate::diagnostics::{EngineError, EngineResult};
use crate::persistence::{
    decode_json_document_id, decode_json_index_name, encode_json_index_entry_key,
    encode_json_index_entry_prefix, encode_json_index_meta_key, encode_json_index_meta_prefix,
    encode_json_key, encode_json_space_prefix, BranchWriter, CommitPlan, PersistenceReadRow,
    ReadSelector, RowAddress, RowClass, RowMutation, RowReads, StoragePersistence,
};

use super::{
    decode_index_definition, decode_stored_document, delete_at_path, encode_index_definition,
    encode_stored_document, extract_index_value, get_at_path, index_entry_value_bytes, set_at_path,
    JsonBatchDeleteOutcome, JsonBatchSetItemOutcome, JsonBatchSetOutcome, JsonDeleteOutcome,
    JsonDocument, JsonDocumentId, JsonGetEntry, JsonHistory, JsonHistoryRow, JsonIndexDefinition,
    JsonIndexName, JsonIndexType, JsonListPage, JsonSample, JsonSampleRow, JsonSetEntry, JsonValue,
    JsonVersionedValue, JsonWriteOutcome,
};

const JSON_LIST_RAW_PAGE_MIN: usize = 64;
const JSON_LIST_RAW_PAGE_MAX: usize = 1024;

/// Service for JSON document operations.
///
/// # Reading the past
///
/// The `*_at` reads take a commit timestamp: a position on the logical commit
/// clock, such as the `timestamp()` of the commit a write acknowledged. It is
/// not a wall-clock time; see [`Timestamp`]. To read as of a wall-clock
/// instant, resolve it first with
/// [`Database::resolve_wall_clock`](crate::Database::resolve_wall_clock).
/// The `*_at_version` reads take a commit version instead.
pub struct JsonService<'a> {
    persistence: &'a StoragePersistence,
    /// Where this service's reads are answered: live, or one read view
    /// while a read operation runs (#3782).
    reads: RowReads<'a>,
    control: &'a ControlPlane,
    branch: BranchName,
    space: ProductSpace,
}

struct BatchDeleteState {
    original_value: Option<JsonValue>,
    current: Option<JsonDocument>,
    changed: bool,
}

impl BatchDeleteState {
    fn existing(document: JsonDocument) -> Self {
        Self {
            original_value: Some(document.value().clone()),
            current: Some(document),
            changed: false,
        }
    }

    const fn missing() -> Self {
        Self {
            original_value: None,
            current: None,
            changed: false,
        }
    }

    fn delete(&mut self, path: &super::JsonPath) -> Result<bool, EngineError> {
        if self.current.is_none() {
            return Ok(false);
        }
        if path.is_root() {
            self.current = None;
            self.changed = true;
            return Ok(true);
        }
        let document = self.current.as_mut().expect("current document exists");
        if !delete_at_path(document.value_mut(), path)? {
            return Ok(false);
        }
        document.touch();
        self.changed = true;
        Ok(true)
    }
}

impl<'a> JsonService<'a> {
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
        read: impl FnOnce(&mut JsonService<'_>) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        debug_assert!(
            matches!(self.reads, RowReads::Live(_)),
            "a read operation opens one view; a read running in a view does not open another"
        );
        let record = self.branch_record()?;
        let view = self.persistence.read_view(record.storage_branch_id())?;
        read(&mut JsonService {
            persistence: self.persistence,
            reads: RowReads::View(&view),
            control: self.control,
            branch: self.branch.clone(),
            space: self.space.clone(),
        })
    }

    /// Creates a new document at the root path.
    pub fn create(
        &mut self,
        id: JsonDocumentId,
        value: JsonValue,
    ) -> Result<JsonWriteOutcome, EngineError> {
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let address = self.row_address(&record, &id);
        if self
            .reads
            .read_row(address.clone(), ReadSelector::Latest)?
            .is_some_and(|row| !row.is_tombstone())
        {
            return Err(EngineError::conflict(
                "already_exists.engine.json_document",
                "JSON document already exists",
            ));
        }
        let document = JsonDocument::new(id, value);
        let indexes = self.load_indexes(&record)?;
        let mut mutations = Vec::new();
        mutations.push(RowMutation::put(
            address,
            encode_stored_document(&document)?,
        ));
        mutations.extend(self.index_mutations_for_change(
            &record,
            document.id(),
            None,
            Some(document.value()),
            &indexes,
        ));
        let commit = self.commit_batch(&writer, &record, mutations)?;
        // `create` refuses to overwrite an existing document, so a successful
        // commit here always installed a brand-new document.
        Ok(JsonWriteOutcome::new(
            commit,
            document.document_version(),
            true,
        ))
    }

    /// Sets a root value or path, creating the document when missing.
    pub fn set_or_create(
        &mut self,
        id: JsonDocumentId,
        path: &super::JsonPath,
        value: JsonValue,
    ) -> Result<JsonWriteOutcome, EngineError> {
        self.set_inner(id, path, value, true)
    }

    /// Sets a root value or path on an existing document.
    pub fn set(
        &mut self,
        id: JsonDocumentId,
        path: &super::JsonPath,
        value: JsonValue,
    ) -> Result<JsonWriteOutcome, EngineError> {
        self.set_inner(id, path, value, false)
    }

    /// Reads the latest visible value at a path.
    pub fn get(
        &mut self,
        id: &JsonDocumentId,
        path: &super::JsonPath,
    ) -> Result<Option<JsonValue>, EngineError> {
        Ok(self
            .get_versioned(id, path)?
            .map(|value| value.value().clone()))
    }

    /// Reads the latest visible value at a path with metadata.
    pub fn get_versioned(
        &mut self,
        id: &JsonDocumentId,
        path: &super::JsonPath,
    ) -> Result<Option<JsonVersionedValue>, EngineError> {
        let record = self.branch_record()?;
        let address = self.row_address(&record, id);
        let Some(row) = self.reads.read_row(address, ReadSelector::Latest)? else {
            return Ok(None);
        };
        Self::versioned_value_from_row(id, path, &row)
    }

    /// Reads a value at a commit version.
    pub fn get_at_version(
        &mut self,
        id: &JsonDocumentId,
        path: &super::JsonPath,
        version: CommitVersion,
    ) -> Result<Option<JsonValue>, EngineError> {
        let record = self.branch_record()?;
        let address = self.row_address(&record, id);
        let Some(row) = self
            .reads
            .read_row(address, ReadSelector::AtVersion(version))?
        else {
            return Ok(None);
        };
        Self::value_from_row(id, path, &row)
    }

    /// Reads a value at a commit timestamp.
    pub fn get_at(
        &mut self,
        id: &JsonDocumentId,
        path: &super::JsonPath,
        timestamp: Timestamp,
    ) -> Result<Option<JsonValue>, EngineError> {
        Ok(self
            .get_versioned_at(id, path, timestamp)?
            .map(|value| value.value().clone()))
    }

    /// Reads a value at a commit timestamp with commit metadata.
    ///
    /// The metadata is the row's own, not the requested timestamp: a read as
    /// of a timestamp answers with the commit that was visible then, and says
    /// which one that was — the same contract as
    /// [`KvService::get_versioned_at`](crate::KvService::get_versioned_at).
    pub fn get_versioned_at(
        &mut self,
        id: &JsonDocumentId,
        path: &super::JsonPath,
        timestamp: Timestamp,
    ) -> Result<Option<JsonVersionedValue>, EngineError> {
        let record = self.branch_record()?;
        let address = self.row_address(&record, id);
        let Some(row) = self
            .reads
            .read_row(address, ReadSelector::AtTimestamp(timestamp))?
        else {
            return Ok(None);
        };
        Self::versioned_value_from_row(id, path, &row)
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
        rows: Vec<JsonHistoryRow>,
    ) -> Result<Vec<JsonHistoryRow>, EngineError> {
        let versions: Vec<_> = rows.iter().map(JsonHistoryRow::version).collect();
        let instants = self
            .persistence
            .committed_at_for_versions(record.storage_branch_id(), &versions)?;
        Ok(rows
            .into_iter()
            .zip(instants)
            .map(|(row, instant)| row.with_committed_at(instant))
            .collect())
    }

    /// Reads full document history newest-first.
    pub fn get_versions(
        &mut self,
        id: &JsonDocumentId,
    ) -> Result<Option<JsonHistory>, EngineError> {
        let record = self.branch_record()?;
        let address = self.row_address(&record, id);
        let rows = self
            .persistence
            .read_history(&address, true)?
            .into_iter()
            .map(|row| Self::history_row_from_row(id, &row))
            .collect::<EngineResult<Vec<_>>>()?;
        // #3112 S4: instants are commit-scoped, so they cannot ride on the
        // rows — join them by commit version after the read.
        let rows = self.attach_committed_at(&record, rows)?;
        Ok((!rows.is_empty()).then(|| JsonHistory::new(rows)))
    }

    /// Reads multiple latest visible values with metadata.
    ///
    /// One snapshot for the whole batch: every entry is read from the same
    /// version, so a commit that lands while the batch runs is visible to
    /// every entry or to none.
    pub fn batch_get(
        &mut self,
        entries: &[JsonGetEntry],
    ) -> Result<Vec<Option<JsonVersionedValue>>, EngineError> {
        self.batch_get_with_selector(entries, ReadSelector::Latest)
    }

    /// Reads multiple values with metadata as they were at a commit version
    /// (#3485).
    ///
    /// One pinned version for the whole batch: every entry is answered from
    /// the state at `version`, so documents hydrated for a version-pinned
    /// graph result come from that version and never a mix of it and the
    /// latest state. Answers keep request order, a repeated entry is
    /// answered again, and an absent document is `None`. Each answer's
    /// metadata is its row's own commit, as
    /// [`Self::get_versioned_at`] reports it.
    pub fn batch_get_at_version(
        &mut self,
        entries: &[JsonGetEntry],
        version: CommitVersion,
    ) -> Result<Vec<Option<JsonVersionedValue>>, EngineError> {
        self.batch_get_with_selector(entries, ReadSelector::AtVersion(version))
    }

    /// Reads multiple values with metadata as they were at a commit timestamp
    /// (#3485) — [`Self::batch_get_at_version`] by timestamp. A timestamp
    /// outside the branch's retained history fails the whole batch with the
    /// same diagnostic a single read raises, never falling back to the
    /// latest state.
    pub fn batch_get_at(
        &mut self,
        entries: &[JsonGetEntry],
        timestamp: Timestamp,
    ) -> Result<Vec<Option<JsonVersionedValue>>, EngineError> {
        self.batch_get_with_selector(entries, ReadSelector::AtTimestamp(timestamp))
    }

    /// The one batch read: one branch record, one selector, and one storage
    /// snapshot for every entry, answered in request order.
    fn batch_get_with_selector(
        &mut self,
        entries: &[JsonGetEntry],
        selector: ReadSelector,
    ) -> Result<Vec<Option<JsonVersionedValue>>, EngineError> {
        let record = self.branch_record()?;
        let addresses = entries
            .iter()
            .map(|entry| self.row_address(&record, entry.id()))
            .collect();
        // Each answer is decoded as it is pulled, so the batch holds one raw
        // row at a time however many entries it names.
        let rows = self
            .persistence
            .read_rows(record.storage_branch_id(), addresses, selector)?;
        let mut results = Vec::with_capacity(entries.len());
        for (entry, row) in entries.iter().zip(rows) {
            results.push(match row? {
                Some(row) => Self::versioned_value_from_row(entry.id(), entry.path(), &row)?,
                None => None,
            });
        }
        Ok(results)
    }

    /// Returns true when the document exists.
    pub fn exists(&mut self, id: &JsonDocumentId) -> Result<bool, EngineError> {
        let record = self.branch_record()?;
        let address = self.row_address(&record, id);
        Ok(self
            .reads
            .read_row(address, ReadSelector::Latest)?
            .is_some_and(|row| !row.is_tombstone()))
    }

    /// Checks multiple documents for latest visible values.
    pub fn batch_exists(&mut self, ids: &[JsonDocumentId]) -> Result<Vec<bool>, EngineError> {
        let record = self.branch_record()?;
        let addresses = ids.iter().map(|id| self.row_address(&record, id)).collect();
        // One snapshot for every document, as `batch_get` reads them (#3757):
        // a commit that lands while the batch runs is seen by every id or none.
        self.persistence
            .read_rows(record.storage_branch_id(), addresses, ReadSelector::Latest)?
            .map(|row| Ok(row?.is_some_and(|row| !row.is_tombstone())))
            .collect()
    }

    /// Deletes a root document or one path.
    pub fn delete(
        &mut self,
        id: JsonDocumentId,
        path: &super::JsonPath,
    ) -> Result<JsonDeleteOutcome, EngineError> {
        if path.is_root() {
            return self.delete_document(id);
        }
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let address = self.row_address(&record, &id);
        let Some(row) = self.reads.read_row(address.clone(), ReadSelector::Latest)? else {
            return Ok(JsonDeleteOutcome::new(false, None));
        };
        if row.is_tombstone() {
            return Ok(JsonDeleteOutcome::new(false, None));
        }
        let mut document = Self::document_from_row(&id, &row)?;
        let old_value = document.value().clone();
        let deleted = delete_at_path(document.value_mut(), path)?;
        if !deleted {
            return Ok(JsonDeleteOutcome::new(false, None));
        }
        document.touch();
        let indexes = self.load_indexes(&record)?;
        let mut mutations = vec![RowMutation::put(
            address,
            encode_stored_document(&document)?,
        )];
        mutations.extend(self.index_mutations_for_change(
            &record,
            &id,
            Some(&old_value),
            Some(document.value()),
            &indexes,
        ));
        let commit = self.commit_batch(&writer, &record, mutations)?;
        Ok(JsonDeleteOutcome::new(true, Some(commit)))
    }

    /// Deletes a whole document.
    pub fn delete_document(
        &mut self,
        id: JsonDocumentId,
    ) -> Result<JsonDeleteOutcome, EngineError> {
        let outcome = self.batch_delete([id])?;
        let deleted = outcome.deleted().first().copied().unwrap_or(false);
        Ok(JsonDeleteOutcome::new(deleted, outcome.commit()))
    }

    /// Sets multiple JSON entries in one commit.
    pub fn batch_set_or_create<I>(&mut self, entries: I) -> Result<JsonBatchSetOutcome, EngineError>
    where
        I: IntoIterator<Item = JsonSetEntry>,
    {
        // The caller's iterator is drained before the writer is taken: it is
        // the caller's code, and may itself write this branch (#3782).
        let entries = entries.into_iter().collect::<Vec<_>>();
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let indexes = self.load_indexes(&record)?;
        let mut documents: BTreeMap<JsonDocumentId, (JsonDocument, Option<JsonValue>)> =
            BTreeMap::new();
        let mut results = Vec::with_capacity(entries.len());
        if entries.is_empty() {
            return Ok(JsonBatchSetOutcome::new(Vec::new(), None));
        }

        for entry in &entries {
            if let Some((document, _old_value)) = documents.get_mut(entry.id()) {
                // A document id already touched earlier in this batch is an
                // update from its second occurrence on, regardless of whether it
                // existed before the batch — the engine owns this classification.
                set_at_path(
                    document.value_mut(),
                    entry.path(),
                    entry.value().clone(),
                    true,
                )?;
                document.touch();
                results.push(JsonBatchSetItemOutcome::new(
                    document.document_version(),
                    false,
                ));
                continue;
            }
            let (document, old_value) = self.apply_set(
                &record,
                entry.id().clone(),
                entry.path(),
                entry.value().clone(),
                true,
            )?;
            // First occurrence in this batch: created only when no prior visible
            // document existed (`apply_set` returns `None` for the old value).
            let created = old_value.is_none();
            results.push(JsonBatchSetItemOutcome::new(
                document.document_version(),
                created,
            ));
            documents.insert(entry.id().clone(), (document, old_value));
        }

        let mut mutations = Vec::with_capacity(documents.len());
        for (id, (document, old_value)) in documents {
            mutations.push(RowMutation::put(
                self.row_address(&record, &id),
                encode_stored_document(&document)?,
            ));
            mutations.extend(self.index_mutations_for_change(
                &record,
                &id,
                old_value.as_ref(),
                Some(document.value()),
                &indexes,
            ));
        }

        let commit = self.commit_batch(&writer, &record, mutations)?;
        Ok(JsonBatchSetOutcome::new(results, Some(commit)))
    }

    /// Deletes multiple whole documents in one commit.
    pub fn batch_delete<I>(&mut self, ids: I) -> Result<JsonBatchDeleteOutcome, EngineError>
    where
        I: IntoIterator<Item = JsonDocumentId>,
    {
        // The caller's iterator is drained before the writer is taken: it is
        // the caller's code, and may itself write this branch (#3782).
        let ids = ids.into_iter().collect::<Vec<_>>();
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let indexes = self.load_indexes(&record)?;
        let mut seen = BTreeSet::new();
        let mut mutations = Vec::with_capacity(ids.len());
        let mut deleted = Vec::with_capacity(ids.len());
        for id in ids {
            if !seen.insert(id.clone()) {
                return Err(EngineError::invalid_input(
                    "invalid_argument.engine.json_batch_duplicate_document",
                    "JSON batch contains duplicate document ids",
                ));
            }
            let address = self.row_address(&record, &id);
            let maybe_row = self.reads.read_row(address.clone(), ReadSelector::Latest)?;
            let exists = maybe_row.as_ref().is_some_and(|row| !row.is_tombstone());
            if let Some(row) = maybe_row.filter(|row| !row.is_tombstone()) {
                let document = Self::document_from_row(&id, &row)?;
                mutations.push(RowMutation::delete(address));
                mutations.extend(self.index_mutations_for_change(
                    &record,
                    &id,
                    Some(document.value()),
                    None,
                    &indexes,
                ));
            }
            deleted.push(exists);
        }
        if deleted.is_empty() {
            return Ok(JsonBatchDeleteOutcome::new(Vec::new(), None));
        }
        if mutations.is_empty() {
            return Ok(JsonBatchDeleteOutcome::new(deleted, None));
        }
        let commit = self.commit_batch(&writer, &record, mutations)?;
        Ok(JsonBatchDeleteOutcome::new(deleted, Some(commit)))
    }

    /// Deletes multiple JSON documents or paths in one commit.
    pub fn batch_delete_entries<I>(
        &mut self,
        entries: I,
    ) -> Result<JsonBatchDeleteOutcome, EngineError>
    where
        I: IntoIterator<Item = JsonGetEntry>,
    {
        let entries = entries.into_iter().collect::<Vec<_>>();
        if entries.is_empty() {
            return Ok(JsonBatchDeleteOutcome::new(Vec::new(), None));
        }

        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let indexes = self.load_indexes(&record)?;
        let mut states: BTreeMap<JsonDocumentId, BatchDeleteState> = BTreeMap::new();
        let mut deleted = Vec::with_capacity(entries.len());

        for entry in &entries {
            if !states.contains_key(entry.id()) {
                let address = self.row_address(&record, entry.id());
                let state = match self.reads.read_row(address, ReadSelector::Latest)? {
                    Some(row) if !row.is_tombstone() => {
                        let document = Self::document_from_row(entry.id(), &row)?;
                        BatchDeleteState::existing(document)
                    }
                    _ => BatchDeleteState::missing(),
                };
                states.insert(entry.id().clone(), state);
            }

            let state = states
                .get_mut(entry.id())
                .expect("state inserted before deletion");
            let item_deleted = state.delete(entry.path())?;
            deleted.push(item_deleted);
        }

        let mut mutations = Vec::with_capacity(states.len());
        for (id, state) in states {
            if !state.changed {
                continue;
            }
            let address = self.row_address(&record, &id);
            match &state.current {
                Some(document) => {
                    mutations.push(RowMutation::put(address, encode_stored_document(document)?));
                }
                None => mutations.push(RowMutation::delete(address)),
            }
            mutations.extend(self.index_mutations_for_change(
                &record,
                &id,
                state.original_value.as_ref(),
                state.current.as_ref().map(JsonDocument::value),
                &indexes,
            ));
        }

        if mutations.is_empty() {
            return Ok(JsonBatchDeleteOutcome::new(deleted, None));
        }
        let commit = self.commit_batch(&writer, &record, mutations)?;
        Ok(JsonBatchDeleteOutcome::new(deleted, Some(commit)))
    }

    /// Lists latest visible document ids by prefix.
    pub fn list(
        &mut self,
        prefix: Option<&JsonDocumentId>,
        cursor: Option<&JsonDocumentId>,
        limit: usize,
    ) -> Result<JsonListPage, EngineError> {
        self.list_with_selector(prefix, cursor, limit, ReadSelector::Latest)
    }

    /// Lists document ids visible at a commit timestamp.
    pub fn list_at(
        &mut self,
        prefix: Option<&JsonDocumentId>,
        cursor: Option<&JsonDocumentId>,
        limit: usize,
        timestamp: Timestamp,
    ) -> Result<JsonListPage, EngineError> {
        self.list_with_selector(prefix, cursor, limit, ReadSelector::AtTimestamp(timestamp))
    }

    /// Counts latest visible documents by prefix.
    pub fn count(&mut self, prefix: Option<&JsonDocumentId>) -> Result<u64, EngineError> {
        self.count_with_selector(prefix, ReadSelector::Latest)
    }

    /// Counts documents visible at a commit timestamp by prefix.
    pub fn count_at(
        &mut self,
        prefix: Option<&JsonDocumentId>,
        timestamp: Timestamp,
    ) -> Result<u64, EngineError> {
        self.count_with_selector(prefix, ReadSelector::AtTimestamp(timestamp))
    }

    fn count_with_selector(
        &mut self,
        prefix: Option<&JsonDocumentId>,
        selector: ReadSelector,
    ) -> Result<u64, EngineError> {
        let record = self.branch_record()?;
        let count = self
            .reads
            .scan_prefix(
                record.storage_branch_id(),
                RowClass::Json,
                self.scan_prefix(prefix),
                selector,
                None,
            )?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .count();
        Ok(u64::try_from(count).unwrap_or(u64::MAX))
    }

    /// Samples latest visible documents by prefix.
    pub fn sample(
        &mut self,
        prefix: Option<&JsonDocumentId>,
        count: usize,
    ) -> Result<JsonSample, EngineError> {
        let record = self.branch_record()?;
        let rows = self
            .reads
            .scan_prefix(
                record.storage_branch_id(),
                RowClass::Json,
                self.scan_prefix(prefix),
                ReadSelector::Latest,
                None,
            )?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .map(|row| self.sample_row_from_row(&row))
            .collect::<EngineResult<Vec<_>>>()?;
        let total_count = u64::try_from(rows.len()).unwrap_or(u64::MAX);
        if count == 0 || rows.is_empty() {
            return Ok(JsonSample::new(total_count, Vec::new()));
        }
        if count >= rows.len() {
            return Ok(JsonSample::new(total_count, rows));
        }
        let row_count = rows.len();
        let sampled = (0..count)
            .map(|index| rows[(index * row_count) / count].clone())
            .collect();
        Ok(JsonSample::new(total_count, sampled))
    }

    /// Scans latest visible documents from an inclusive start id.
    ///
    /// Mirrors the KV scan: the range is bounded to the space prefix, tombstones
    /// are skipped, and a `Some(limit)` request refills across tombstones so a
    /// caller that reads `limit + 1` rows can page honestly.
    pub fn scan(
        &mut self,
        start: Option<&JsonDocumentId>,
        limit: Option<usize>,
    ) -> Result<Vec<JsonSampleRow>, EngineError> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let record = self.branch_record()?;
        let prefix = encode_json_space_prefix(&self.space);
        let start = start.map_or_else(|| prefix.clone(), |id| encode_json_key(&self.space, id));
        let end = next_prefix(&prefix);
        if start >= end {
            return Ok(Vec::new());
        }
        match limit {
            Some(limit) => self.scan_range_limited(&record, start, &end, limit),
            None => self
                .reads
                .scan_range(
                    record.storage_branch_id(),
                    RowClass::Json,
                    Some(start),
                    Some(end),
                    ReadSelector::Latest,
                    None,
                )?
                .into_iter()
                .filter(|row| !row.is_tombstone())
                .map(|row| self.sample_row_from_row(&row))
                .collect(),
        }
    }

    /// Creates a JSON secondary index and backfills current documents.
    pub fn create_index(
        &mut self,
        name: JsonIndexName,
        field_path: super::JsonPath,
        index_type: JsonIndexType,
    ) -> Result<JsonIndexDefinition, EngineError> {
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let meta_address = self.index_meta_address(&record, &name);
        if self
            .reads
            .read_row(meta_address.clone(), ReadSelector::Latest)?
            .is_some_and(|row| !row.is_tombstone())
        {
            return Err(EngineError::conflict(
                "already_exists.engine.json_index",
                "JSON index already exists",
            ));
        }
        let definition = JsonIndexDefinition::new(
            name.clone(),
            self.space.clone(),
            field_path,
            index_type,
            0,
            0,
        );
        let mut mutations = vec![RowMutation::put(
            meta_address,
            encode_index_definition(&definition)?,
        )];
        for row in self.document_rows(&record, ReadSelector::Latest)? {
            if row.is_tombstone() {
                continue;
            }
            let id = decode_json_document_id(&self.space, row.key())?;
            let document = Self::document_from_row(&id, &row)?;
            if let Some(index_value) = extract_index_value(document.value(), &definition) {
                mutations.push(RowMutation::put(
                    self.index_entry_address(&record, &name, &index_value, &id),
                    index_entry_value_bytes(),
                ));
            }
        }
        let commit = self.commit_batch(&writer, &record, mutations)?;
        Ok(JsonIndexDefinition::new(
            name,
            self.space.clone(),
            definition.field_path().clone(),
            index_type,
            commit.version().as_u64(),
            commit.timestamp().as_micros(),
        ))
    }

    /// Drops a JSON secondary index and its entries.
    pub fn drop_index(&mut self, name: &JsonIndexName) -> Result<bool, EngineError> {
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let meta_address = self.index_meta_address(&record, name);
        let exists = self
            .reads
            .read_row(meta_address.clone(), ReadSelector::Latest)?
            .is_some_and(|row| !row.is_tombstone());
        if !exists {
            return Ok(false);
        }
        let mut mutations = vec![RowMutation::delete(meta_address)];
        for row in self
            .reads
            .scan_prefix(
                record.storage_branch_id(),
                RowClass::JsonIndex,
                encode_json_index_entry_prefix(&self.space, name),
                ReadSelector::Latest,
                None,
            )?
            .into_iter()
            .filter(|row| !row.is_tombstone())
        {
            mutations.push(RowMutation::delete(RowAddress::new(
                record.storage_branch_id(),
                RowClass::JsonIndex,
                row.key().to_vec(),
            )));
        }
        self.commit_batch(&writer, &record, mutations)?;
        Ok(true)
    }

    /// Lists JSON secondary index definitions.
    pub fn list_indexes(&mut self) -> Result<Vec<JsonIndexDefinition>, EngineError> {
        let record = self.branch_record()?;
        self.load_indexes(&record)
    }

    fn set_inner(
        &mut self,
        id: JsonDocumentId,
        path: &super::JsonPath,
        value: JsonValue,
        create_if_missing: bool,
    ) -> Result<JsonWriteOutcome, EngineError> {
        let record = self.branch_record()?;
        // #3782: one writer per branch, held from the first read to the last commit.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let indexes = self.load_indexes(&record)?;
        let (document, old_value) = self.apply_set(&record, id, path, value, create_if_missing)?;
        // `apply_set` returns `None` for the prior value only when it created the
        // document fresh; a present prior value means this write updated it.
        let created = old_value.is_none();
        let mut mutations = vec![RowMutation::put(
            self.row_address(&record, document.id()),
            encode_stored_document(&document)?,
        )];
        mutations.extend(self.index_mutations_for_change(
            &record,
            document.id(),
            old_value.as_ref(),
            Some(document.value()),
            &indexes,
        ));
        let commit = self.commit_batch(&writer, &record, mutations)?;
        Ok(JsonWriteOutcome::new(
            commit,
            document.document_version(),
            created,
        ))
    }

    fn apply_set(
        &mut self,
        record: &BranchCatalogRecord,
        id: JsonDocumentId,
        path: &super::JsonPath,
        value: JsonValue,
        create_if_missing: bool,
    ) -> Result<(JsonDocument, Option<JsonValue>), EngineError> {
        let address = self.row_address(record, &id);
        match self.reads.read_row(address, ReadSelector::Latest)? {
            Some(row) if !row.is_tombstone() => {
                let mut document = Self::document_from_row(&id, &row)?;
                let old_value = document.value().clone();
                set_at_path(document.value_mut(), path, value, true)?;
                document.touch();
                Ok((document, Some(old_value)))
            }
            _ if create_if_missing => {
                let mut document = JsonDocument::new(id, JsonValue::object());
                set_at_path(document.value_mut(), path, value, true)?;
                Ok((document, None))
            }
            _ => Err(EngineError::not_found(
                "not_found.engine.json_document",
                "JSON document does not exist",
            )),
        }
    }

    fn list_with_selector(
        &mut self,
        prefix: Option<&JsonDocumentId>,
        cursor: Option<&JsonDocumentId>,
        limit: usize,
        selector: ReadSelector,
    ) -> Result<JsonListPage, EngineError> {
        if limit == 0 {
            return Ok(JsonListPage::new(Vec::new(), false, None));
        }
        let mut ids =
            self.scan_ids_after_cursor(prefix, cursor, limit.saturating_add(1), selector)?;
        let has_more = ids.len() > limit;
        if has_more {
            ids.truncate(limit);
        }
        let cursor = has_more.then(|| ids.last().expect("non-empty page").clone());
        Ok(JsonListPage::new(ids, has_more, cursor))
    }

    fn scan_ids_after_cursor(
        &mut self,
        prefix: Option<&JsonDocumentId>,
        cursor: Option<&JsonDocumentId>,
        limit: usize,
        selector: ReadSelector,
    ) -> Result<Vec<JsonDocumentId>, EngineError> {
        self.in_one_view(|reader| {
            reader.scan_ids_after_cursor_in_view(prefix, cursor, limit, selector)
        })
    }

    fn scan_ids_after_cursor_in_view(
        &mut self,
        prefix: Option<&JsonDocumentId>,
        cursor: Option<&JsonDocumentId>,
        limit: usize,
        selector: ReadSelector,
    ) -> Result<Vec<JsonDocumentId>, EngineError> {
        let record = self.branch_record()?;
        let prefix_start = self.scan_prefix(prefix);
        let prefix_end = next_prefix(&prefix_start);
        let mut start = cursor.map_or_else(
            || prefix_start.clone(),
            |cursor| encode_json_key(&self.space, cursor),
        );
        if start < prefix_start {
            start = prefix_start;
        }
        if start >= prefix_end {
            return Ok(Vec::new());
        }
        let mut ids = Vec::with_capacity(limit);
        while ids.len() < limit && start < prefix_end {
            let remaining = limit.saturating_sub(ids.len());
            let raw_limit = remaining
                .saturating_add(1)
                .clamp(JSON_LIST_RAW_PAGE_MIN, JSON_LIST_RAW_PAGE_MAX);
            let rows = self.reads.scan_range(
                record.storage_branch_id(),
                RowClass::Json,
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
                let id = decode_json_document_id(&self.space, row.key())?;
                if cursor.is_some_and(|cursor| id.as_str() <= cursor.as_str()) {
                    continue;
                }
                if let Some(prefix) = prefix {
                    if !id.as_str().starts_with(prefix.as_str()) {
                        continue;
                    }
                }
                ids.push(id);
                if ids.len() >= limit {
                    break;
                }
            }
            let last_raw_key = rows.last().expect("non-empty raw page").key();
            start = exclusive_after_key(last_raw_key);
        }
        Ok(ids)
    }

    fn scan_range_limited(
        &mut self,
        record: &BranchCatalogRecord,
        start: Vec<u8>,
        end: &[u8],
        limit: usize,
    ) -> Result<Vec<JsonSampleRow>, EngineError> {
        self.in_one_view(|reader| reader.scan_range_limited_in_view(record, start, end, limit))
    }

    fn scan_range_limited_in_view(
        &mut self,
        record: &BranchCatalogRecord,
        mut start: Vec<u8>,
        end: &[u8],
        limit: usize,
    ) -> Result<Vec<JsonSampleRow>, EngineError> {
        let mut visible = Vec::with_capacity(limit.min(JSON_LIST_RAW_PAGE_MIN));
        while visible.len() < limit && start.as_slice() < end {
            let remaining = limit.saturating_sub(visible.len());
            let raw_limit = remaining.clamp(JSON_LIST_RAW_PAGE_MIN, JSON_LIST_RAW_PAGE_MAX);
            let rows = self.reads.scan_range(
                record.storage_branch_id(),
                RowClass::Json,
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
                visible.push(self.sample_row_from_row(row)?);
                if visible.len() >= limit {
                    break;
                }
            }
            let last_raw_key = rows.last().expect("non-empty raw page").key();
            start = exclusive_after_key(last_raw_key);
        }
        Ok(visible)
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

    fn row_address(&self, record: &BranchCatalogRecord, id: &JsonDocumentId) -> RowAddress {
        RowAddress::new(
            record.storage_branch_id(),
            RowClass::Json,
            encode_json_key(&self.space, id),
        )
    }

    fn index_meta_address(&self, record: &BranchCatalogRecord, name: &JsonIndexName) -> RowAddress {
        RowAddress::new(
            record.storage_branch_id(),
            RowClass::JsonIndex,
            encode_json_index_meta_key(&self.space, name),
        )
    }

    fn index_entry_address(
        &self,
        record: &BranchCatalogRecord,
        name: &JsonIndexName,
        encoded_value: &[u8],
        id: &JsonDocumentId,
    ) -> RowAddress {
        RowAddress::new(
            record.storage_branch_id(),
            RowClass::JsonIndex,
            encode_json_index_entry_key(&self.space, name, encoded_value, id),
        )
    }

    fn scan_prefix(&self, prefix: Option<&JsonDocumentId>) -> Vec<u8> {
        prefix.map_or_else(
            || encode_json_space_prefix(&self.space),
            |id| encode_json_key(&self.space, id),
        )
    }

    fn document_rows(
        &mut self,
        record: &BranchCatalogRecord,
        selector: ReadSelector,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.reads.scan_prefix(
            record.storage_branch_id(),
            RowClass::Json,
            encode_json_space_prefix(&self.space),
            selector,
            None,
        )
    }

    fn load_indexes(
        &mut self,
        record: &BranchCatalogRecord,
    ) -> Result<Vec<JsonIndexDefinition>, EngineError> {
        self.reads
            .scan_prefix(
                record.storage_branch_id(),
                RowClass::JsonIndex,
                encode_json_index_meta_prefix(&self.space),
                ReadSelector::Latest,
                None,
            )?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .map(|row| {
                let _name = decode_json_index_name(&self.space, row.key())?;
                let value = row.value().ok_or_else(|| {
                    EngineError::corruption(
                        "data_loss.engine.json_index",
                        "stored JSON index metadata row is missing a value",
                    )
                })?;
                let definition = decode_index_definition(value)?;
                Ok(JsonIndexDefinition::new(
                    definition.name().clone(),
                    definition.space().clone(),
                    definition.field_path().clone(),
                    definition.index_type(),
                    row.commit_version().as_u64(),
                    row.commit_timestamp().as_micros(),
                ))
            })
            .collect()
    }

    fn index_mutations_for_change(
        &self,
        record: &BranchCatalogRecord,
        id: &JsonDocumentId,
        old: Option<&JsonValue>,
        new: Option<&JsonValue>,
        indexes: &[JsonIndexDefinition],
    ) -> Vec<RowMutation> {
        let mut mutations = Vec::new();
        for index in indexes {
            let old_value = old.and_then(|value| extract_index_value(value, index));
            let new_value = new.and_then(|value| extract_index_value(value, index));
            if old_value == new_value {
                continue;
            }
            if let Some(value) = old_value {
                mutations.push(RowMutation::delete(self.index_entry_address(
                    record,
                    index.name(),
                    &value,
                    id,
                )));
            }
            if let Some(value) = new_value {
                mutations.push(RowMutation::put(
                    self.index_entry_address(record, index.name(), &value, id),
                    index_entry_value_bytes(),
                ));
            }
        }
        mutations
    }

    fn document_from_row(
        id: &JsonDocumentId,
        row: &PersistenceReadRow,
    ) -> Result<JsonDocument, EngineError> {
        let value = row.value().ok_or_else(|| {
            EngineError::corruption(
                "data_loss.engine.json_document",
                "stored JSON document row is missing a value",
            )
        })?;
        decode_stored_document(id, value)
    }

    fn value_from_row(
        id: &JsonDocumentId,
        path: &super::JsonPath,
        row: &PersistenceReadRow,
    ) -> Result<Option<JsonValue>, EngineError> {
        if row.is_tombstone() {
            return Ok(None);
        }
        let document = Self::document_from_row(id, row)?;
        Ok(get_at_path(document.value(), path))
    }

    fn versioned_value_from_row(
        id: &JsonDocumentId,
        path: &super::JsonPath,
        row: &PersistenceReadRow,
    ) -> Result<Option<JsonVersionedValue>, EngineError> {
        if row.is_tombstone() {
            return Ok(None);
        }
        let document = Self::document_from_row(id, row)?;
        Ok(get_at_path(document.value(), path).map(|value| {
            JsonVersionedValue::new(
                value,
                row.commit_version(),
                row.commit_timestamp(),
                document.document_version(),
            )
        }))
    }

    fn history_row_from_row(
        id: &JsonDocumentId,
        row: &PersistenceReadRow,
    ) -> Result<JsonHistoryRow, EngineError> {
        if row.is_tombstone() {
            return Ok(JsonHistoryRow::new(
                None,
                true,
                row.commit_version(),
                row.commit_timestamp(),
                None,
            ));
        }
        let document = Self::document_from_row(id, row)?;
        Ok(JsonHistoryRow::new(
            Some(document.value().clone()),
            false,
            row.commit_version(),
            row.commit_timestamp(),
            Some(document.document_version()),
        ))
    }

    fn sample_row_from_row(&self, row: &PersistenceReadRow) -> Result<JsonSampleRow, EngineError> {
        let id = decode_json_document_id(&self.space, row.key())?;
        let document = Self::document_from_row(&id, row)?;
        Ok(JsonSampleRow::new(
            id,
            document.value().clone(),
            row.commit_version(),
            row.commit_timestamp(),
            document.document_version(),
        ))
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
                "invalid_argument.engine.json_batch",
                "JSON batch must contain at least one mutation",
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

fn next_prefix(prefix: &[u8]) -> Vec<u8> {
    let mut upper = prefix.to_vec();
    for index in (0..upper.len()).rev() {
        if upper[index] != u8::MAX {
            upper[index] += 1;
            upper.truncate(index + 1);
            return upper;
        }
    }
    vec![u8::MAX]
}

fn exclusive_after_key(key: &[u8]) -> Vec<u8> {
    let mut next = key.to_vec();
    next.push(0);
    next
}
