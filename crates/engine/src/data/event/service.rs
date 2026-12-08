//! Event service.

use crate::time_compat::{SystemTime, UNIX_EPOCH};
use std::collections::BTreeSet;

use strata_core::Timestamp;

use crate::branch::catalog::BranchCatalogRecord;
use crate::branch::BranchName;
use crate::commit::CommitOutcome;
use crate::control::ControlPlane;
use crate::data::kv::ProductSpace;
use crate::diagnostics::EngineError;
use crate::persistence::{
    decode_event_key_sequence, encode_event_key, encode_event_meta_key, encode_event_space_prefix,
    encode_event_type_index_key, encode_event_type_index_space_prefix, BranchWriter, CommitPlan,
    OrderedTextScan, PersistenceReadRow, ReadSelector, RowAddress, RowClass, RowMutation, RowReads,
    StoragePersistence,
};

use super::{
    compute_event_hash, decode_event_metadata, decode_event_record, encode_event_metadata,
    encode_event_record, EventAppendOutcome, EventBatchAppendEntry, EventBatchAppendItemOutcome,
    EventBatchAppendOutcome, EventChainVerification, EventLength, EventLogMetadata,
    EventRangeDirection, EventRangePage, EventRecordEnvelope, EventSequence, EventType,
    EventTypeList, EventVersionedRecord,
};

const EVENT_RANGE_RAW_PAGE_MAX: usize = 4096;
const TYPE_INDEX_VALUE: &[u8] = b"\x01";

/// Service for event log operations.
///
/// # Reading the past
///
/// The `*_at` reads, and the `as_of` argument of [`list`](Self::list) and
/// [`list_page`](Self::list_page), take a commit timestamp: a position on the
/// logical commit clock, such as the `timestamp()` of the commit a write
/// acknowledged. It is not a wall-clock time; see [`Timestamp`]. To read as
/// of a wall-clock instant, resolve it first with
/// [`Database::resolve_wall_clock`](crate::Database::resolve_wall_clock).
///
/// [`range_by_time`](Self::range_by_time) is the exception: it filters on each
/// event's own append time, which is on the wall clock.
pub struct EventService<'a> {
    persistence: &'a StoragePersistence,
    /// Where this service's reads are answered: live, or one read view
    /// while a read operation runs (#3782).
    reads: RowReads<'a>,
    control: &'a ControlPlane,
    branch: BranchName,
    space: ProductSpace,
}

impl<'a> EventService<'a> {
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
        read: impl FnOnce(&mut EventService<'_>) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        debug_assert!(
            matches!(self.reads, RowReads::Live(_)),
            "a read operation opens one view; a read running in a view does not open another"
        );
        let record = self.branch_record()?;
        let view = self.persistence.read_view(record.storage_branch_id())?;
        read(&mut EventService {
            persistence: self.persistence,
            reads: RowReads::View(&view),
            control: self.control,
            branch: self.branch.clone(),
            space: self.space.clone(),
        })
    }

    /// Appends one event to the log.
    pub fn append(
        &mut self,
        event_type: EventType,
        payload: super::EventPayload,
    ) -> Result<EventAppendOutcome, EngineError> {
        let outcome =
            self.batch_append([EventBatchAppendEntry::new(event_type.clone(), payload)])?;
        let item = outcome.items().first().expect("one append item");
        if let Some(status) = item.error_status() {
            // Propagate the entry's precise validation status (e.g.
            // invalid_argument.engine.event_type / .event_payload) unchanged
            // instead of collapsing it into a generic event_append code, so
            // append() and batch_append() classify identical input identically.
            return Err(EngineError::from_status(status.clone()));
        }
        Ok(EventAppendOutcome::new(
            item.sequence().expect("sequence assigned"),
            event_type,
            outcome.commit().expect("commit exists"),
        ))
    }

    /// Appends multiple events in one commit.
    pub fn batch_append<I>(&mut self, entries: I) -> Result<EventBatchAppendOutcome, EngineError>
    where
        I: IntoIterator<Item = EventBatchAppendEntry>,
    {
        let entries = entries.into_iter().collect::<Vec<_>>();
        let record = self.branch_record()?;
        if entries.is_empty() {
            return Ok(EventBatchAppendOutcome::new(Vec::new(), None));
        }
        let mut items = Vec::with_capacity(entries.len());
        let mut valid_entries = Vec::new();
        for entry in &entries {
            match entry.validate() {
                Ok((event_type, payload)) => {
                    valid_entries.push((items.len(), event_type, payload));
                    items.push(None);
                }
                Err(error) => {
                    items.push(Some(EventBatchAppendItemOutcome::failure(&error)));
                }
            }
        }
        if valid_entries.is_empty() {
            return Ok(EventBatchAppendOutcome::new(
                finalize_batch_items(items),
                None,
            ));
        }
        let mut appended = valid_entries
            .into_iter()
            .map(|(position, event_type, payload)| {
                (position, EventRecordEnvelope::unplaced(event_type, payload))
            })
            .collect::<Vec<_>>();
        // #3782: one writer per branch, held from the metadata read to the
        // commit, so no other append places its events from the same metadata.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let mut metadata = self.read_metadata(&record, ReadSelector::Latest)?;
        let mut mutations = Vec::with_capacity(appended.len().saturating_mul(2).saturating_add(1));
        for (_, event) in &mut appended {
            let sequence = metadata.next_sequence();
            let timestamp = next_event_timestamp(&metadata);
            let previous_hash = metadata.head_hash();
            let hash = compute_event_hash(
                sequence,
                event.event_type(),
                event.payload(),
                timestamp.as_micros(),
                &previous_hash,
            )?;
            event.place(EventSequence::new(sequence), timestamp, previous_hash, hash);
            metadata.push(event);
            mutations.push(RowMutation::put(
                self.event_address(&record, event.sequence()),
                encode_event_record(event)?,
            ));
            mutations.push(RowMutation::put(
                self.type_index_address(&record, event.event_type(), event.sequence()),
                TYPE_INDEX_VALUE.to_vec(),
            ));
        }
        mutations.push(RowMutation::put(
            self.metadata_address(&record),
            encode_event_metadata(&metadata),
        ));
        let commit = self.commit_batch(&writer, &record, mutations)?;
        for (position, event) in appended {
            items[position] = Some(EventBatchAppendItemOutcome::success(
                event.sequence(),
                event.event_type().clone(),
                commit,
            ));
        }
        Ok(EventBatchAppendOutcome::new(
            finalize_batch_items(items),
            Some(commit),
        ))
    }

    /// Replays events with explicit record timestamps (artifact import).
    ///
    /// Mirrors [`Self::batch_append`] but stamps each record with the
    /// caller-supplied timestamp instead of the wall clock, so hash chains
    /// re-derive to the source values. Timestamps must be non-decreasing
    /// and strictly after the log's last timestamp, matching the
    /// normalization invariant ordinary appends maintain.
    pub(crate) fn replay_append(
        &mut self,
        entries: Vec<(EventType, super::EventPayload, Timestamp)>,
    ) -> Result<(), EngineError> {
        let record = self.branch_record()?;
        if entries.is_empty() {
            return Ok(());
        }
        // #3782: the replay writes the branch like any other write.
        let writer = self.persistence.begin_write(record.storage_branch_id());
        let mut metadata = self.read_metadata(&record, ReadSelector::Latest)?;
        let mut mutations = Vec::with_capacity(entries.len().saturating_mul(2).saturating_add(1));
        for (event_type, payload, timestamp) in entries {
            let floor = metadata
                .last_timestamp_micros()
                .map_or(0, |last| last.saturating_add(1));
            if timestamp.as_micros() < floor {
                return Err(EngineError::corruption(
                    "corruption.engine.artifact_payload",
                    "replayed event timestamp regresses below the log's monotonic floor",
                ));
            }
            let sequence = metadata.next_sequence();
            let previous_hash = metadata.head_hash();
            let hash = compute_event_hash(
                sequence,
                &event_type,
                &payload,
                timestamp.as_micros(),
                &previous_hash,
            )?;
            let event = EventRecordEnvelope::new(
                EventSequence::new(sequence),
                event_type,
                payload,
                timestamp,
                previous_hash,
                hash,
            );
            metadata.push(&event);
            mutations.push(RowMutation::put(
                self.event_address(&record, event.sequence()),
                encode_event_record(&event)?,
            ));
            mutations.push(RowMutation::put(
                self.type_index_address(&record, event.event_type(), event.sequence()),
                TYPE_INDEX_VALUE.to_vec(),
            ));
        }
        mutations.push(RowMutation::put(
            self.metadata_address(&record),
            encode_event_metadata(&metadata),
        ));
        self.commit_batch(&writer, &record, mutations)?;
        Ok(())
    }

    /// Reads one latest event by sequence.
    pub fn get(
        &mut self,
        sequence: EventSequence,
    ) -> Result<Option<EventVersionedRecord>, EngineError> {
        self.get_with_selector(sequence, ReadSelector::Latest)
    }

    /// Reads one event visible at a commit timestamp.
    ///
    /// Like every other capability's `as_of` read, this selects by the branch
    /// commit timeline (MVCC visibility), not by the event's own occurrence
    /// timestamp — occurrence-time queries are [`Self::range_by_time`]'s job
    /// (temporal-context contract, Binding Decisions 1/2/6).
    pub fn get_at(
        &mut self,
        sequence: EventSequence,
        timestamp: Timestamp,
    ) -> Result<Option<EventVersionedRecord>, EngineError> {
        self.get_with_selector(sequence, ReadSelector::AtTimestamp(timestamp))
    }

    /// Returns true if an event sequence exists.
    pub fn exists(&mut self, sequence: EventSequence) -> Result<bool, EngineError> {
        Ok(self.get(sequence)?.is_some())
    }

    /// Returns latest log length.
    pub fn len(&mut self) -> Result<EventLength, EngineError> {
        let record = self.branch_record()?;
        Ok(EventLength::new(self.latest_event_count(&record)?))
    }

    /// Returns log length visible at a commit timestamp.
    pub fn len_at(&mut self, timestamp: Timestamp) -> Result<EventLength, EngineError> {
        let record = self.branch_record()?;
        let rows = self
            .event_rows(&record, ReadSelector::AtTimestamp(timestamp), None)?
            .len();
        Ok(EventLength::new(u64::try_from(rows).unwrap_or(u64::MAX)))
    }

    /// Reads latest events filtered by type.
    pub fn get_by_type(
        &mut self,
        event_type: &EventType,
        after_sequence: Option<EventSequence>,
        limit: Option<usize>,
    ) -> Result<Vec<EventVersionedRecord>, EngineError> {
        self.get_by_type_with_selector(event_type, after_sequence, limit, ReadSelector::Latest)
    }

    /// Reads events filtered by type, visible at a commit timestamp.
    pub fn get_by_type_at(
        &mut self,
        event_type: &EventType,
        timestamp: Timestamp,
        after_sequence: Option<EventSequence>,
        limit: Option<usize>,
    ) -> Result<Vec<EventVersionedRecord>, EngineError> {
        self.get_by_type_with_selector(
            event_type,
            after_sequence,
            limit,
            ReadSelector::AtTimestamp(timestamp),
        )
    }

    /// Reads a sequence range.
    ///
    /// Forward ranges read `[start_seq, end_seq)`. Reverse ranges read the
    /// same `[start_seq, end_seq)` window in descending order, so
    /// `reverse(window) == reversed(forward(window))`: a reverse read anchored
    /// at the log start returns the tail (the newest events) and the `limit`
    /// takes from the newest end.
    ///
    /// This read is latest-only: it has no `as_of` (commit-timeline) twin, and
    /// neither does [`range_by_time`](Self::range_by_time). To read the log as
    /// of an earlier commit, page through [`list_page`](Self::list_page) with
    /// `as_of` and its sequence cursor; [`get_at`](Self::get_at) and
    /// [`len_at`](Self::len_at) read single events and counts. There is no
    /// newest-first read of the log as of a commit.
    ///
    /// Do not bound a latest `range` by [`len_at`](Self::len_at): a forced
    /// space delete restarts the sequence counter, so after one the same
    /// sequence numbers name events of the new log.
    pub fn range(
        &mut self,
        start_seq: EventSequence,
        end_seq: Option<EventSequence>,
        limit: Option<usize>,
        direction: EventRangeDirection,
        event_type: Option<&EventType>,
    ) -> Result<EventRangePage, EngineError> {
        if limit == Some(0) {
            return Ok(EventRangePage::new(Vec::new(), false, None));
        }
        // The log's length and the events below it come from one snapshot
        // (#3782): a forced space delete restarts the sequence counter, so a
        // length from one log must never bound pages read from another.
        self.in_one_view(|reader| {
            reader.range_in_view(start_seq, end_seq, limit, direction, event_type)
        })
    }

    fn range_in_view(
        &mut self,
        start_seq: EventSequence,
        end_seq: Option<EventSequence>,
        limit: Option<usize>,
        direction: EventRangeDirection,
        event_type: Option<&EventType>,
    ) -> Result<EventRangePage, EngineError> {
        let record = self.branch_record()?;
        let latest_len = self.latest_event_count(&record)?;
        let events = match direction {
            EventRangeDirection::Forward => {
                let upper = end_seq
                    .map_or(latest_len, EventSequence::as_u64)
                    .min(latest_len);
                if start_seq.as_u64() >= upper {
                    return Ok(EventRangePage::new(Vec::new(), false, None));
                }
                self.scan_sequence_window(
                    &record,
                    start_seq.as_u64(),
                    upper,
                    ReadSelector::Latest,
                    event_type,
                )?
            }
            EventRangeDirection::Reverse => {
                // Same `[start_seq, end_seq)` window as forward, yielded
                // descending: reverse(window) == reversed(forward(window)).
                let upper = end_seq
                    .map_or(latest_len, EventSequence::as_u64)
                    .min(latest_len);
                if start_seq.as_u64() >= upper {
                    return Ok(EventRangePage::new(Vec::new(), false, None));
                }
                let mut events = self.scan_sequence_window(
                    &record,
                    start_seq.as_u64(),
                    upper,
                    ReadSelector::Latest,
                    event_type,
                )?;
                events.reverse();
                events
            }
        };
        Ok(page_from_events(events, limit))
    }

    /// Reads a range of events by their occurrence timestamps.
    ///
    /// This is the event-domain time API: it filters on each event's own
    /// append timestamp ([`EventVersionedRecord::timestamp`]), so `start_ts`
    /// and `end_ts` are wall-clock microseconds since the Unix epoch. It is
    /// intentionally distinct from the `*_at` family, which takes a commit
    /// timestamp and selects by the branch commit timeline like every other
    /// capability's `as_of` reads.
    pub fn range_by_time(
        &mut self,
        start_ts: Timestamp,
        end_ts: Option<Timestamp>,
        limit: Option<usize>,
        direction: EventRangeDirection,
        event_type: Option<&EventType>,
    ) -> Result<EventRangePage, EngineError> {
        if limit == Some(0) {
            return Ok(EventRangePage::new(Vec::new(), false, None));
        }
        let record = self.branch_record()?;
        let mut events = self.event_rows(&record, ReadSelector::Latest, None)?;
        events.retain(|event| {
            event.timestamp() >= start_ts
                // Half-open `[start_ts, end_ts)`, matching the sequence axis's
                // exclusive end (#2695).
                && end_ts.is_none_or(|end| event.timestamp() < end)
                && event_type.is_none_or(|expected| event.event_type() == expected)
        });
        events.sort_by_key(|event| (event.timestamp(), event.sequence()));
        if direction == EventRangeDirection::Reverse {
            events.reverse();
        }
        Ok(page_from_events(events, limit))
    }

    /// Lists latest event types.
    pub fn list_types(&mut self) -> Result<EventTypeList, EngineError> {
        // One seek per distinct type, all from one snapshot (#3783).
        // The method path clippy suggests is not general enough: its service
        // lifetime is the impl's, and `in_one_view` hands over a shorter one.
        #[allow(clippy::redundant_closure_for_method_calls)]
        self.in_one_view(|reader| reader.list_types_in_view())
    }

    fn list_types_in_view(&mut self) -> Result<EventTypeList, EngineError> {
        let record = self.branch_record()?;
        let event_types = self.indexed_types(&record, ReadSelector::Latest)?;
        Ok(EventTypeList::new(event_types))
    }

    /// Lists event types visible at a commit timestamp.
    pub fn list_types_at(&mut self, timestamp: Timestamp) -> Result<EventTypeList, EngineError> {
        let record = self.branch_record()?;
        let events = self.event_rows(&record, ReadSelector::AtTimestamp(timestamp), None)?;
        let event_types = events
            .into_iter()
            .map(|event| event.event_type().clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Ok(EventTypeList::new(event_types))
    }

    /// Lists events visible at an optional commit timestamp.
    pub fn list(
        &mut self,
        event_type: Option<&EventType>,
        limit: Option<usize>,
        as_of: Option<Timestamp>,
    ) -> Result<Vec<EventVersionedRecord>, EngineError> {
        Ok(self
            .list_page(event_type, None, limit, as_of)?
            .events()
            .to_vec())
    }

    /// Lists events with sequence-cursor pagination.
    pub fn list_page(
        &mut self,
        event_type: Option<&EventType>,
        after_sequence: Option<EventSequence>,
        limit: Option<usize>,
        as_of: Option<Timestamp>,
    ) -> Result<EventRangePage, EngineError> {
        if limit == Some(0) {
            return Ok(EventRangePage::new(Vec::new(), false, None));
        }
        let record = self.branch_record()?;
        let selector = as_of.map_or(ReadSelector::Latest, ReadSelector::AtTimestamp);
        let mut events = self.event_rows(&record, selector, None)?;
        events.retain(|event| {
            event_type.is_none_or(|expected| event.event_type() == expected)
                && after_sequence.is_none_or(|after| event.sequence() > after)
        });
        Ok(page_from_events(events, limit))
    }

    /// Verifies visible event density and hash linkage.
    pub fn verify_chain(&mut self) -> Result<EventChainVerification, EngineError> {
        // The metadata and the events it counts come from one snapshot, so an
        // append that commits mid-check is in both or in neither (#3783).
        // The method path clippy suggests is not general enough: its service
        // lifetime is the impl's, and `in_one_view` hands over a shorter one.
        #[allow(clippy::redundant_closure_for_method_calls)]
        self.in_one_view(|reader| reader.verify_chain_in_view())
    }

    fn verify_chain_in_view(&mut self) -> Result<EventChainVerification, EngineError> {
        let record = self.branch_record()?;
        let metadata = self.read_metadata(&record, ReadSelector::Latest)?;
        let rows = self
            .event_raw_rows(&record, ReadSelector::Latest, None)?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .collect::<Vec<_>>();
        Ok(verify_chain_rows(&self.space, &metadata, &rows))
    }

    fn get_with_selector(
        &mut self,
        sequence: EventSequence,
        selector: ReadSelector,
    ) -> Result<Option<EventVersionedRecord>, EngineError> {
        let record = self.branch_record()?;
        let address = self.event_address(&record, sequence);
        let Some(row) = self.reads.read_row(address, selector)? else {
            return Ok(None);
        };
        // A tombstoned event row (e.g. from a forced space delete) is an absence,
        // not corruption. event_from_row requires a value and would otherwise
        // raise a spurious data_loss error; mirror KV/JSON/vector single reads,
        // which filter tombstones before decoding.
        if row.is_tombstone() {
            return Ok(None);
        }
        event_from_row(&self.space, &row).map(Some)
    }

    fn get_by_type_with_selector(
        &mut self,
        event_type: &EventType,
        after_sequence: Option<EventSequence>,
        limit: Option<usize>,
        selector: ReadSelector,
    ) -> Result<Vec<EventVersionedRecord>, EngineError> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let record = self.branch_record()?;
        let mut events = self.event_rows(&record, selector, None)?;
        events.retain(|event| {
            event.event_type() == event_type
                && after_sequence.is_none_or(|after| event.sequence() > after)
        });
        if let Some(limit) = limit {
            events.truncate(limit);
        }
        Ok(events)
    }

    fn event_rows(
        &mut self,
        record: &BranchCatalogRecord,
        selector: ReadSelector,
        limit: Option<usize>,
    ) -> Result<Vec<EventVersionedRecord>, EngineError> {
        self.event_raw_rows(record, selector, limit)?
            .into_iter()
            .filter(|row| !row.is_tombstone())
            .map(|row| event_from_row(&self.space, &row))
            .collect()
    }

    fn event_raw_rows(
        &mut self,
        record: &BranchCatalogRecord,
        selector: ReadSelector,
        limit: Option<usize>,
    ) -> Result<Vec<PersistenceReadRow>, EngineError> {
        self.reads.scan_prefix(
            record.storage_branch_id(),
            RowClass::Event,
            encode_event_space_prefix(&self.space),
            selector,
            limit,
        )
    }

    fn scan_sequence_window(
        &mut self,
        record: &BranchCatalogRecord,
        start: u64,
        end: u64,
        selector: ReadSelector,
        event_type: Option<&EventType>,
    ) -> Result<Vec<EventVersionedRecord>, EngineError> {
        let mut current = encode_event_key(&self.space, EventSequence::new(start));
        let upper = encode_event_key(&self.space, EventSequence::new(end));
        let mut events = Vec::new();
        while current < upper {
            let rows = self.reads.scan_range(
                record.storage_branch_id(),
                RowClass::Event,
                Some(current.clone()),
                Some(upper.clone()),
                selector,
                Some(EVENT_RANGE_RAW_PAGE_MAX),
            )?;
            if rows.is_empty() {
                break;
            }
            for row in &rows {
                if row.is_tombstone() {
                    continue;
                }
                let event = event_from_row(&self.space, row)?;
                if event_type.is_none_or(|expected| event.event_type() == expected) {
                    events.push(event);
                }
            }
            let last_key = rows.last().expect("non-empty raw page").key();
            current = exclusive_after_key(last_key);
        }
        Ok(events)
    }

    fn latest_event_count(&mut self, record: &BranchCatalogRecord) -> Result<u64, EngineError> {
        Ok(self
            .read_metadata(record, ReadSelector::Latest)?
            .next_sequence())
    }

    fn read_metadata(
        &mut self,
        record: &BranchCatalogRecord,
        selector: ReadSelector,
    ) -> Result<EventLogMetadata, EngineError> {
        let address = self.metadata_address(record);
        Self::metadata_from_row(self.reads.read_row(address, selector)?.as_ref())
    }

    /// The metadata a stored row holds: the empty log's when there is no
    /// live row.
    fn metadata_from_row(
        row: Option<&PersistenceReadRow>,
    ) -> Result<EventLogMetadata, EngineError> {
        let Some(row) = row.filter(|row| !row.is_tombstone()) else {
            return Ok(EventLogMetadata::default());
        };
        let value = row.value().ok_or_else(|| {
            EngineError::corruption(
                "data_loss.engine.event_metadata",
                "stored event metadata row is missing a value",
            )
        })?;
        decode_event_metadata(value)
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

    fn event_address(&self, record: &BranchCatalogRecord, sequence: EventSequence) -> RowAddress {
        RowAddress::new(
            record.storage_branch_id(),
            RowClass::Event,
            encode_event_key(&self.space, sequence),
        )
    }

    /// #3595: the log's event types, in name order, read from the type
    /// index every event writes — one seek per distinct type, however many
    /// events each has. (The head row no longer carries them, so appends do
    /// not rewrite a per-type map.)
    fn indexed_types(
        &self,
        record: &BranchCatalogRecord,
        selector: ReadSelector,
    ) -> Result<Vec<EventType>, EngineError> {
        const PAGE: usize = 256;
        let scan = OrderedTextScan::new(
            self.reads,
            record.storage_branch_id(),
            RowClass::EventIndex,
            encode_event_type_index_space_prefix(&self.space),
            selector,
            "data_loss.engine.event_index_key",
        );
        let mut types = Vec::new();
        let mut after: Option<Vec<u8>> = None;
        loop {
            let page = scan.distinct_values(after.as_deref(), after.is_some(), PAGE)?;
            let full = page.len() == PAGE;
            for (value, _row) in page {
                types.push(event_type_from_index_component(&value)?);
                after = Some(value);
            }
            if !full {
                return Ok(types);
            }
        }
    }

    fn metadata_address(&self, record: &BranchCatalogRecord) -> RowAddress {
        RowAddress::new(
            record.storage_branch_id(),
            RowClass::EventMetadata,
            encode_event_meta_key(&self.space),
        )
    }

    fn type_index_address(
        &self,
        record: &BranchCatalogRecord,
        event_type: &EventType,
        sequence: EventSequence,
    ) -> RowAddress {
        RowAddress::new(
            record.storage_branch_id(),
            RowClass::EventIndex,
            encode_event_type_index_key(&self.space, event_type, sequence),
        )
    }

    /// Commits `mutations` to the branch `writer` holds (#3782).
    fn commit_batch(
        &mut self,
        writer: &BranchWriter,
        record: &BranchCatalogRecord,
        mutations: Vec<RowMutation>,
    ) -> Result<CommitOutcome, EngineError> {
        let mut mutations = mutations;
        if mutations.is_empty() {
            return Err(EngineError::invalid_input(
                "invalid_argument.engine.event_batch",
                "event batch must contain at least one mutation",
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

fn event_from_row(
    space: &ProductSpace,
    row: &PersistenceReadRow,
) -> Result<EventVersionedRecord, EngineError> {
    let sequence = decode_event_key_sequence(space, row.key())?;
    let value = row.value().ok_or_else(|| {
        EngineError::corruption(
            "data_loss.engine.event_record",
            "stored event row is missing a value",
        )
    })?;
    let envelope = decode_event_record(sequence, value)?;
    Ok(super::outcome::event_record_from_envelope(
        &envelope,
        row.commit_version(),
        row.commit_timestamp(),
    ))
}

fn verify_chain_rows(
    space: &ProductSpace,
    metadata: &EventLogMetadata,
    rows: &[PersistenceReadRow],
) -> EventChainVerification {
    let mut previous_hash = [0; 32];
    for (expected, row) in rows.iter().enumerate() {
        let expected = u64::try_from(expected).unwrap_or(u64::MAX);
        let expected_sequence = EventSequence::new(expected);
        let sequence = match decode_event_key_sequence(space, row.key()) {
            Ok(sequence) => sequence,
            Err(error) => {
                return EventChainVerification::invalid(
                    metadata.next_sequence(),
                    expected_sequence,
                    error.to_string(),
                );
            }
        };
        if sequence != expected_sequence {
            return EventChainVerification::invalid(
                metadata.next_sequence(),
                expected_sequence,
                "event sequence is not dense",
            );
        }
        let Some(value) = row.value() else {
            return EventChainVerification::invalid(
                metadata.next_sequence(),
                sequence,
                "stored event row is missing a value",
            );
        };
        let event = match decode_event_record(sequence, value) {
            Ok(event) => event,
            Err(error) => {
                return EventChainVerification::invalid(
                    metadata.next_sequence(),
                    sequence,
                    error.to_string(),
                );
            }
        };
        if event.previous_hash() != previous_hash {
            return EventChainVerification::invalid(
                metadata.next_sequence(),
                event.sequence(),
                "event previous hash does not match prior event",
            );
        }
        previous_hash = event.hash();
    }
    let row_count = u64::try_from(rows.len()).unwrap_or(u64::MAX);
    if row_count != metadata.next_sequence() {
        return EventChainVerification::invalid(
            metadata.next_sequence(),
            EventSequence::new(row_count.min(metadata.next_sequence())),
            "event log length does not match metadata",
        );
    }
    if previous_hash != metadata.head_hash() {
        return EventChainVerification::invalid(
            metadata.next_sequence(),
            EventSequence::new(metadata.next_sequence().saturating_sub(1)),
            "event metadata head hash does not match visible chain",
        );
    }
    EventChainVerification::valid(metadata.next_sequence())
}

fn page_from_events(mut events: Vec<EventVersionedRecord>, limit: Option<usize>) -> EventRangePage {
    let Some(limit) = limit else {
        return EventRangePage::new(events, false, None);
    };
    let has_more = events.len() > limit;
    if has_more {
        events.truncate(limit);
    }
    let cursor = has_more.then(|| events.last().expect("non-empty event page").sequence());
    EventRangePage::new(events, has_more, cursor)
}

fn finalize_batch_items(
    items: Vec<Option<EventBatchAppendItemOutcome>>,
) -> Vec<EventBatchAppendItemOutcome> {
    items
        .into_iter()
        .map(|item| item.expect("batch item outcome recorded"))
        .collect()
}

fn exclusive_after_key(key: &[u8]) -> Vec<u8> {
    let mut next = key.to_vec();
    next.push(0);
    next
}

/// The event type a type-index key's text component names.
fn event_type_from_index_component(value: &[u8]) -> Result<EventType, EngineError> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|name| EventType::new(name).ok())
        .ok_or_else(|| {
            EngineError::corruption(
                "data_loss.engine.event_index_key",
                "stored event type index key carries an invalid event type",
            )
        })
}

fn next_event_timestamp(metadata: &EventLogMetadata) -> Timestamp {
    normalized_event_timestamp(metadata, unix_timestamp())
}

fn normalized_event_timestamp(metadata: &EventLogMetadata, observed: Timestamp) -> Timestamp {
    let timestamp_micros = observed.as_micros().max(
        metadata
            .last_timestamp_micros()
            .map_or(0, |last| last.saturating_add(1)),
    );
    Timestamp::from_micros(timestamp_micros)
}

fn unix_timestamp() -> Timestamp {
    Timestamp::from_duration_since_epoch(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

// Test-only accessors sit here, after all product code, because the
// error-code ratchet (`error_code_assertion_guard.rs`) reads everything after
// a file's first `#[cfg(test)]` as test content.
#[cfg(test)]
impl EventService<'_> {
    /// The storage branch this log lives on, whose writer its appends hold.
    pub(crate) fn storage_branch_id_for_test(&self) -> strata_core::BranchId {
        self.branch_record()
            .expect("the branch exists")
            .storage_branch_id()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        normalized_event_timestamp, verify_chain_rows, EventLogMetadata, EventRecordEnvelope,
    };
    use crate::data::event::{compute_event_hash, EventPayload, EventSequence, EventType};
    use crate::persistence::{encode_event_key, PersistenceReadRow};
    use strata_core::Timestamp;

    #[test]
    fn normalized_event_timestamp_never_moves_backward() {
        let mut metadata = EventLogMetadata::default();
        assert_eq!(
            normalized_event_timestamp(&metadata, Timestamp::from_micros(5)).as_micros(),
            5
        );

        let event_type = EventType::new("clock.rollback").expect("valid type");
        let payload = EventPayload::new(json!({})).expect("valid payload");
        let timestamp = Timestamp::from_micros(10);
        let hash = compute_event_hash(0, &event_type, &payload, timestamp.as_micros(), &[0; 32])
            .expect("hash");
        metadata.push(&EventRecordEnvelope::new(
            EventSequence::new(0),
            event_type,
            payload,
            timestamp,
            [0; 32],
            hash,
        ));

        assert_eq!(
            normalized_event_timestamp(&metadata, Timestamp::from_micros(1)).as_micros(),
            11
        );
    }

    #[test]
    fn chain_verification_reports_corrupt_rows_as_invalid() {
        let space = crate::data::kv::ProductSpace::new("default").expect("valid space");
        let event_type = EventType::new("corrupt.row").expect("valid type");
        let payload = EventPayload::new(json!({})).expect("valid payload");
        let timestamp = Timestamp::from_micros(10);
        let correct_hash =
            compute_event_hash(0, &event_type, &payload, timestamp.as_micros(), &[0; 32])
                .expect("hash");
        let correct = EventRecordEnvelope::new(
            EventSequence::new(0),
            event_type.clone(),
            payload.clone(),
            timestamp,
            [0; 32],
            correct_hash,
        );
        let mut metadata = EventLogMetadata::default();
        metadata.push(&correct);

        let corrupt = EventRecordEnvelope::new(
            EventSequence::new(0),
            event_type,
            payload,
            timestamp,
            [0; 32],
            [1; 32],
        );
        let row = PersistenceReadRow::for_test(
            encode_event_key(&space, EventSequence::new(0)),
            Some(super::encode_event_record(&corrupt).expect("encoded corrupt row")),
            false,
        );
        let verification = verify_chain_rows(&space, &metadata, &[row]);
        assert!(!verification.is_valid());
        assert_eq!(verification.first_invalid(), Some(EventSequence::new(0)));
        assert!(verification
            .error_message()
            .expect("error message")
            .contains("stored event hash does not match"));
    }

    #[test]
    fn chain_verification_reports_sparse_rows_as_invalid() {
        let space = crate::data::kv::ProductSpace::new("default").expect("valid space");
        let event_type = EventType::new("sparse.row").expect("valid type");
        let payload = EventPayload::new(json!({})).expect("valid payload");
        let timestamp = Timestamp::from_micros(10);
        let hash = compute_event_hash(0, &event_type, &payload, timestamp.as_micros(), &[0; 32])
            .expect("hash");
        let event = EventRecordEnvelope::new(
            EventSequence::new(0),
            event_type,
            payload,
            timestamp,
            [0; 32],
            hash,
        );
        let mut metadata = EventLogMetadata::default();
        metadata.push(&event);

        let row = PersistenceReadRow::for_test(
            encode_event_key(&space, EventSequence::new(1)),
            Some(super::encode_event_record(&event).expect("encoded event")),
            false,
        );
        let verification = verify_chain_rows(&space, &metadata, &[row]);
        assert!(!verification.is_valid());
        assert_eq!(verification.first_invalid(), Some(EventSequence::new(0)));
        assert_eq!(
            verification.error_message(),
            Some("event sequence is not dense")
        );
    }

    #[test]
    fn chain_verification_reports_previous_hash_mismatch_as_invalid() {
        let space = crate::data::kv::ProductSpace::new("default").expect("valid space");
        let first = event_envelope(0, "chain.first", json!({"n": 1}), 10, [0; 32]);
        let second = event_envelope(1, "chain.second", json!({"n": 2}), 11, [7; 32]);
        let mut metadata = EventLogMetadata::default();
        metadata.push(&first);
        metadata.push(&second);
        let rows = [event_row(&space, &first), event_row(&space, &second)];

        let verification = verify_chain_rows(&space, &metadata, &rows);
        assert!(!verification.is_valid());
        assert_eq!(verification.first_invalid(), Some(EventSequence::new(1)));
        assert_eq!(
            verification.error_message(),
            Some("event previous hash does not match prior event")
        );
    }

    #[test]
    fn chain_verification_reports_metadata_head_mismatch_as_invalid() {
        let space = crate::data::kv::ProductSpace::new("default").expect("valid space");
        let row_event = event_envelope(0, "chain.first", json!({"n": 1}), 10, [0; 32]);
        let metadata_event = event_envelope(0, "chain.first", json!({"n": 2}), 10, [0; 32]);
        let mut metadata = EventLogMetadata::default();
        metadata.push(&metadata_event);
        let row = event_row(&space, &row_event);

        let verification = verify_chain_rows(&space, &metadata, &[row]);
        assert!(!verification.is_valid());
        assert_eq!(verification.first_invalid(), Some(EventSequence::new(0)));
        assert_eq!(
            verification.error_message(),
            Some("event metadata head hash does not match visible chain")
        );
    }

    fn event_envelope(
        sequence: u64,
        event_type: &str,
        payload: serde_json::Value,
        timestamp: u64,
        previous_hash: [u8; 32],
    ) -> EventRecordEnvelope {
        let event_type = EventType::new(event_type).expect("valid type");
        let payload = EventPayload::new(payload).expect("valid payload");
        let hash = compute_event_hash(sequence, &event_type, &payload, timestamp, &previous_hash)
            .expect("hash");
        EventRecordEnvelope::new(
            EventSequence::new(sequence),
            event_type,
            payload,
            Timestamp::from_micros(timestamp),
            previous_hash,
            hash,
        )
    }

    fn event_row(
        space: &crate::data::kv::ProductSpace,
        event: &EventRecordEnvelope,
    ) -> PersistenceReadRow {
        PersistenceReadRow::for_test(
            encode_event_key(space, event.sequence()),
            Some(super::encode_event_record(event).expect("encoded event")),
            false,
        )
    }

    /// #3595: `list_types` reads the type index, so a log whose head is still
    /// version 1 (a 1.2.x log) lists the same types, and the first append
    /// after it writes a version-2 head over the same chain.
    #[test]
    fn a_version_one_head_lists_its_types_and_is_replaced_on_append() {
        use crate::api::{CacheOpenOptions, Database, DatabaseOpenOutcome};
        use crate::branch::BranchName;
        use crate::data::kv::ProductSpace;
        use crate::persistence::{ReadSelector, RowMutation};

        let db = Database::open_cache(CacheOpenOptions::new())
            .map(DatabaseOpenOutcome::into_database)
            .expect("cache database");
        let mut events = db
            .event(
                BranchName::new("default").expect("branch"),
                ProductSpace::new("default").expect("space"),
            )
            .expect("event service");
        let b = EventType::new("b").expect("type");
        let a = EventType::new("a").expect("type");
        for event_type in [b.clone(), a.clone(), b.clone()] {
            events
                .append(event_type, EventPayload::new(json!({})).expect("payload"))
                .expect("append");
        }
        let record = events.branch_record().expect("record");
        let head = events
            .read_metadata(&record, ReadSelector::Latest)
            .expect("head");
        let last = head.last_timestamp_micros().expect("timestamp");
        let v1 = json!({
            "next_sequence": head.next_sequence(),
            "head_hash": head.head_hash().to_vec(),
            "hash_version": 1,
            "summaries": {
                "a": {"count": 1, "first_sequence": 1, "last_sequence": 1,
                      "first_timestamp": 0, "last_timestamp": last},
                "b": {"count": 2, "first_sequence": 0, "last_sequence": 2,
                      "first_timestamp": 0, "last_timestamp": last}
            }
        });
        let mut v1_bytes = vec![1];
        v1_bytes.extend(serde_json::to_vec(&v1).expect("v1"));
        let writer = events.persistence.begin_write(record.storage_branch_id());
        events
            .commit_batch(
                &writer,
                &record,
                vec![RowMutation::put(events.metadata_address(&record), v1_bytes)],
            )
            .expect("v1 head");
        drop(writer);
        assert_eq!(
            events.list_types().expect("types").event_types(),
            [a.clone(), b.clone()],
            "distinct types in name order, from the index"
        );
        let c = EventType::new("c").expect("type");
        events
            .append(c.clone(), EventPayload::new(json!({})).expect("payload"))
            .expect("append after the v1 head");
        let head = events
            .read_metadata(&record, ReadSelector::Latest)
            .expect("head");
        assert_eq!(head.next_sequence(), 4);
        assert!(head.last_timestamp_micros() > Some(last));
        assert_eq!(events.list_types().expect("types").event_types(), [a, b, c]);
        assert!(events.verify_chain().expect("verify").is_valid());
    }

    /// `list_types` pages through the type index: more distinct types than
    /// one page still come back complete and in name order.
    #[test]
    fn list_types_spans_more_than_one_page_of_types() {
        use crate::api::{CacheOpenOptions, Database, DatabaseOpenOutcome};
        use crate::branch::BranchName;
        use crate::data::event::EventBatchAppendEntry;
        use crate::data::kv::ProductSpace;

        let db = Database::open_cache(CacheOpenOptions::new())
            .map(DatabaseOpenOutcome::into_database)
            .expect("cache database");
        let mut events = db
            .event(
                BranchName::new("default").expect("branch"),
                ProductSpace::new("default").expect("space"),
            )
            .expect("event service");
        let names: Vec<String> = (0..300).map(|i| format!("type-{i:03}")).collect();
        events
            .batch_append(names.iter().rev().map(|name| {
                EventBatchAppendEntry::new(
                    EventType::new(name.clone()).expect("type"),
                    EventPayload::new(json!({})).expect("payload"),
                )
            }))
            .expect("append");
        let listed: Vec<String> = events
            .list_types()
            .expect("types")
            .event_types()
            .iter()
            .map(|event_type| event_type.as_str().to_owned())
            .collect();
        assert_eq!(listed, names);
    }
}
