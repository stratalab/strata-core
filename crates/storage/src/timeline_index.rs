//! W3.1a: the per-branch retained commit timeline index.
//!
//! An append-only index over the same facts the commit-timeline ROWS
//! materialize (`commit/timeline.rs`): one `(commit_version,
//! commit_timestamp)` entry per commit. The rows keep being written — this
//! index is a cache with an exactness contract, and every lookup that cannot
//! PROVE equivalence with a timeline-space scan returns `None` so the caller
//! falls back to the scan (which then seeds the index). W3.1c retires the
//! rows once the index owns recovery.
//!
//! Exactness argument: timeline rows are never pruned by retention (unique
//! keys, no tombstones, no expiry), so a branch's timeline content is fully
//! determined by its commit set. `complete` entries in version order bounded
//! by a view's max commit version therefore reproduce a scan of that view
//! exactly; binary search by timestamp additionally requires
//! `timestamps_monotonic` (commit timestamps are normally non-decreasing in
//! version order, but external timestamp bases may violate — such branches
//! permanently fall back).

use parking_lot::RwLock;
use std::sync::Arc;
use strata_core::{CommitVersion, Timestamp};

use crate::format::{TimelineSegmentRef, TIMELINE_CHUNK_ENTRIES};

/// One retained commit: the same fact a `ts-v1`/`ver-v1` timeline row pair
/// encodes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RetainedTimelineEntry {
    commit_version: CommitVersion,
    commit_timestamp: Timestamp,
    /// The commit's wall-clock instant (#3112 S2b). `None` means unknown — a
    /// first-class, documented state (storage-format spec §10 req 12), not a
    /// defect: legacy pre-elision timeline rows and pre-`committed_at`
    /// checkpoint sections never carried it. It is NOT part of the index's
    /// ordering or dedup key — `commit_version` orders, and
    /// `commit_version`/`commit_timestamp` decide entry sameness — so knowing
    /// or not knowing it never changes which commits the index reports.
    committed_at: Option<Timestamp>,
}

impl RetainedTimelineEntry {
    pub(crate) const fn new(commit_version: CommitVersion, commit_timestamp: Timestamp) -> Self {
        Self {
            commit_version,
            commit_timestamp,
            committed_at: None,
        }
    }

    /// Attaches the commit's wall-clock instant. Kept as a builder so `new`'s
    /// call sites stay put (#3112 S2b).
    #[must_use]
    pub(crate) const fn with_committed_at(mut self, committed_at: Option<Timestamp>) -> Self {
        self.committed_at = committed_at;
        self
    }

    pub(crate) const fn committed_at(self) -> Option<Timestamp> {
        self.committed_at
    }

    pub(crate) const fn commit_version(self) -> CommitVersion {
        self.commit_version
    }

    pub(crate) const fn commit_timestamp(self) -> Timestamp {
        self.commit_timestamp
    }
}

/// A proven-exact lookup answer. Mirrors the commit-timeline view's miss
/// vocabulary so the API layer maps arms one-to-one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetainedTimelineLookup {
    Matched(RetainedTimelineEntry),
    BeforeRetainedHistory,
    /// Matched the latest retained entry, but the query timestamp lies beyond
    /// it (the scan path reports this distinctly).
    AfterLatestRetained(RetainedTimelineEntry),
    Empty,
}

/// The outcome of resolving a wall-clock instant to a commit boundary (#3112
/// S3a). Every non-`Matched` arm is a distinct refusal: the caller maps each to
/// its own `reason`, because "before the database existed" and "before the
/// database had a clock" are different facts about the store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WallClockResolution {
    /// The instant resolves to this commit boundary. Its `commit_timestamp` is
    /// the logical `as_of` the read then runs at.
    Matched(RetainedTimelineEntry),
    /// Past the latest dated commit. Raises rather than clamping to current
    /// state, per the locked temporal contract (design doc D3).
    AfterLatestDated,
    /// Before the first dated commit, on a branch that HAS earlier history —
    /// it simply predates `committed_at`. Distinct from
    /// `BeforeDatedHistory` because that earlier history is retained and
    /// readable; only its wall-clock position is unknown.
    BeforeDatedWithUndatedPrefix,
    /// Before the first dated commit, with no earlier history at all.
    BeforeDatedHistory,
    /// No commit on the branch carries an instant. Every wall-clock question is
    /// unanswerable here.
    NoDatedHistory,
    /// The branch has no commits at all: nothing is undated, and an instant is
    /// neither before nor after a history that does not exist yet (#3588).
    NoCommits,
    /// An undated commit after the first dated one is at or before the point
    /// where the search stopped. Its instant is unknown and clocks can step
    /// back, so no boundary at or past it can be proven to precede the instant.
    /// Recovery restores such commits from their rows, which carry no instant
    /// (#3798, D2-A). Instants whose boundary comes before the first of them
    /// still resolve.
    AmongUndatedCommits,
}

/// The index's answer for a version→timestamp lookup. `Unproven` means the
/// index cannot prove equivalence with a scan — the caller falls back.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetainedVersionLookup {
    Unproven,
    Absent,
    Found(Timestamp),
}

/// D2-A (`recovery-contract.md`, #3798): the source that proved an index
/// complete. A recovered index may claim completeness only from sources that
/// cover the branch's surviving rows, so recovery reads the provenance to learn
/// what is still left to fill from those rows (`rows_fill_floor`).
///
/// #3766: it also says whether the index holds the history a fork child
/// inherited (`provenance_proves_history`). Every source but `UnverifiedFork`
/// does.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TimelineProvenance {
    /// Created in process: every commit since flowed through `observe`.
    Birth,
    /// Restored from a checkpoint's timeline group. It covers the branch's
    /// commits at or below the checkpoint watermark `through`, and no others.
    /// Recovery relabels a fork child's group once it checks it against the
    /// parent chain, so only a parentless branch keeps this label.
    CheckpointGroup { through: CommitVersion },
    /// Seeded from the parent's index, at or below the fork version, where
    /// the parent's index proves its own history.
    ParentChain,
    /// Rebuilt from the branch's rows: its own, and those its inherited layers
    /// serve up to each layer's fork version (#3790). They hold its whole
    /// history.
    OwnRows,
    /// Seeded from a scan of the legacy timeline-row space, which W3.1c
    /// stopped writing, so it proves no history since. Recovery uses it only
    /// for a fork child its parent could not seed, and fills it from the
    /// child's own rows.
    LegacyRows,
    /// #3766: a fork child's index that nothing shows to hold the history the
    /// child inherited. It was seeded from a parent chain that does not prove
    /// its own history, or restored from a checkpoint group of a child with no
    /// inherited layers that recovery could not check against the parent
    /// chain. Its entries still serve reads.
    UnverifiedFork,
}

/// #3766: whether an index labelled `provenance` holds every commit of its
/// branch's history, so a miss before its first entry is before the branch's
/// first commit. A complete index does unless nothing verified the history its
/// fork child inherited. An unproven index (`None`) leaves lookups to a scan of
/// the branch's rows, own and inherited, which hold its whole history (#3790).
pub(crate) const fn provenance_proves_history(provenance: Option<TimelineProvenance>) -> bool {
    !matches!(provenance, Some(TimelineProvenance::UnverifiedFork))
}

/// #3766: the label for a fork child's index checked against its parent
/// chain, given the parent index's provenance (`None` when the index is
/// unproven or no chain covers the child). The child proves its inherited
/// history only if the parent's index proves the parent's own. A fork at
/// version zero inherits no history, so it proves it whatever its parent.
pub(crate) fn parent_chain_provenance(
    parent: Option<TimelineProvenance>,
    fork_version: CommitVersion,
) -> TimelineProvenance {
    match parent {
        _ if fork_version == CommitVersion::ZERO => TimelineProvenance::ParentChain,
        None | Some(TimelineProvenance::UnverifiedFork) => TimelineProvenance::UnverifiedFork,
        Some(_) => TimelineProvenance::ParentChain,
    }
}

/// D2-A (#3798): the version at or below which `provenance` already proves a
/// recovered index, so recovery fills it only from rows above that version. A
/// checkpoint group covers its watermark. No other source proves anything
/// about a recovered branch's rows: a birth mark on a restored branch is the
/// catalog's, not the branch history's. A group a binary without #3798's fix
/// saved can miss commits below its watermark, and the fill does not repair
/// it (#3814, DUR-020).
pub(crate) const fn rows_fill_floor(provenance: Option<TimelineProvenance>) -> CommitVersion {
    match provenance {
        Some(TimelineProvenance::CheckpointGroup { through }) => through,
        _ => CommitVersion::ZERO,
    }
}

#[derive(Debug)]
struct RetainedTimelineState {
    /// Entries in commit-version order (observation order at apply).
    entries: Vec<RetainedTimelineEntry>,
    /// Timestamps non-decreasing in version order; cleared permanently if a
    /// commit ever violates it (timestamp binary search becomes unsound).
    timestamps_monotonic: bool,
    /// Whether `entries` cover ALL retained history for the branch. False at
    /// construction (pre-open commits are unknown); set by the first
    /// scan-backed seed. In-process observations keep it current after that.
    complete: bool,
    /// D2-A: the source of the last completion. Meaningful only while
    /// `complete`; `provenance()` hides it otherwise.
    provenance: Option<TimelineProvenance>,
    /// #3643: durable segment refs for the full chunks `[k·N, (k+1)·N)` of
    /// `entries`, in chunk order — adopted from a COMPLETED checkpoint or
    /// seeded at recovery, never from one still in flight.
    sealed: Vec<TimelineSegmentRef>,
    /// #3643: the durable segment holding the partial chunk after `sealed`.
    /// Cleared by any in-place rewrite or re-seed, so while present it holds
    /// exactly the entries its range names; re-used while the tail is that
    /// range.
    tail: Option<TimelineSegmentRef>,
    /// #3643: bumped whenever an existing entry is rewritten in place (a
    /// `committed_at` upgrade) or the entries are replaced (a seed). Appends
    /// never bump it: they cannot change a chunk already durable.
    revision: u64,
}

/// #3643: what a checkpoint must make durable for one branch's timeline — the
/// segments it can re-reference, the full chunks it must seal, and the tail.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TimelinePersistPlan {
    /// Full-chunk refs already durable, re-referenced as they are.
    pub(crate) reused: Vec<TimelineSegmentRef>,
    /// Full chunks to seal, in chunk order, each exactly one chunk.
    pub(crate) new_chunks: Vec<Vec<RetainedTimelineEntry>>,
    /// The partial last chunk: a durable ref to re-reference, or entries to
    /// write, or nothing when the timeline ends on a chunk boundary.
    pub(crate) tail: TimelineTailPlan,
    /// The index revision the plan was cut at (adoption is refused if an entry
    /// was rewritten since).
    pub(crate) revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum TimelineTailPlan {
    None,
    Reuse(TimelineSegmentRef),
    Write(Vec<RetainedTimelineEntry>),
}

/// #3643: the chunk arithmetic of a persist plan, in entry indexes. `total`
/// entries under the bound, `sealed` durable full chunks, chunk size `chunk`:
/// the full chunks re-used (`reused` of them), the new full chunks to seal
/// (entry range), and the tail (entry range, possibly empty).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TimelineChunkPlan {
    pub(crate) reused: usize,
    pub(crate) new_full: std::ops::Range<usize>,
    pub(crate) tail: std::ops::Range<usize>,
}

/// D2-A (#3798): merge row facts, or a parent chain's entries (#3766), into
/// an index's entries, both in version order. Returns the merged entries and
/// the position of the first one taken from `rows`, or `None` when a row
/// disagrees with a held entry's timestamp. A held entry wins a tie, because it
/// may carry the commit's instant.
fn merge_row_facts(
    held: &[RetainedTimelineEntry],
    rows: &[RetainedTimelineEntry],
) -> Option<(Vec<RetainedTimelineEntry>, Option<usize>)> {
    let mut merged = Vec::with_capacity(held.len().saturating_add(rows.len()));
    let mut first_inserted = None;
    let mut held = held.iter().copied().peekable();
    for row in rows {
        while let Some(entry) = held.next_if(|entry| entry.commit_version() < row.commit_version())
        {
            merged.push(entry);
        }
        match held.next_if(|entry| entry.commit_version() == row.commit_version()) {
            Some(entry) if entry.commit_timestamp() == row.commit_timestamp() => merged.push(entry),
            Some(_) => return None,
            None => {
                first_inserted.get_or_insert(merged.len());
                merged.push(*row);
            }
        }
    }
    merged.extend(held);
    Some((merged, first_inserted))
}

pub(crate) fn timeline_chunk_plan(total: usize, sealed: usize, chunk: usize) -> TimelineChunkPlan {
    let full = total / chunk;
    let reused = sealed.min(full);
    TimelineChunkPlan {
        reused,
        new_full: reused * chunk..full * chunk,
        tail: full * chunk..total,
    }
}

/// The shared per-branch index: observed at row apply, seeded from the first
/// fallback scan, shared into read views as an `Arc`.
#[derive(Debug)]
pub(crate) struct RetainedCommitTimeline {
    inner: RwLock<RetainedTimelineState>,
}

/// The index is a CACHE over facts derivable from branch rows — it carries no
/// state identity of its own, so any two indexes compare equal. This keeps
/// `BranchLocalState`'s derived equality (used by state-comparison tests)
/// independent of cache warmth.
impl PartialEq for RetainedCommitTimeline {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for RetainedCommitTimeline {}

impl RetainedTimelineState {
    /// #3643: entry `at` was rewritten in place — every durable ref from the
    /// chunk holding it onward is stale, and so is the tail.
    fn rewrote_entry(&mut self, at: usize) {
        self.sealed.truncate(at / TIMELINE_CHUNK_ENTRIES);
        self.tail = None;
        self.revision = self.revision.wrapping_add(1);
    }

    /// Merge `facts` into the entries (`merge_row_facts`). Returns false, and
    /// changes nothing, when a fact contradicts a held entry. Durable segment
    /// refs survive up to the first inserted entry.
    fn merge_facts(&mut self, facts: &[RetainedTimelineEntry]) -> bool {
        let Some((merged, first_inserted)) = merge_row_facts(&self.entries, facts) else {
            return false;
        };
        if let Some(at) = first_inserted {
            self.timestamps_monotonic = merged
                .windows(2)
                .all(|pair| pair[0].commit_timestamp() <= pair[1].commit_timestamp());
            self.entries = merged;
            // #3643: chunks before the first insertion hold the same entries.
            self.rewrote_entry(at);
        }
        true
    }
}

impl RetainedCommitTimeline {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(RetainedTimelineState {
                entries: Vec::new(),
                timestamps_monotonic: true,
                complete: false,
                provenance: None,
                sealed: Vec::new(),
                tail: None,
                revision: 0,
            }),
        })
    }

    /// Whether the index currently claims complete coverage (W3.1c: the
    /// recovery invariant checks this before deciding to scan-seed).
    pub(crate) fn is_complete(&self) -> bool {
        self.inner.read().complete
    }

    /// D2-A: the source that proved the index complete, or `None` while it is
    /// not.
    pub(crate) fn provenance(&self) -> Option<TimelineProvenance> {
        let state = self.inner.read();
        state.provenance.filter(|_| state.complete)
    }

    /// W3.1b oracle alias. `pub(crate)` and reached only from `cfg(test)`
    /// callers, so the `testkit` feature would only compile it unused.
    #[cfg(test)]
    pub(crate) fn is_complete_for_test(&self) -> bool {
        self.is_complete()
    }

    /// W3.1b: a branch created in-process starts with provably complete
    /// (empty) coverage — every later commit flows through the observation
    /// hook, so completeness holds by construction and checkpoints can
    /// persist the index without a scan ever having run. No-op unless the
    /// index is empty and unseeded (a recovered branch must NOT be marked).
    pub(crate) fn mark_complete_from_birth(&self) {
        let mut state = self.inner.write();
        if state.entries.is_empty() {
            state.complete = true;
            state.provenance = Some(TimelineProvenance::Birth);
        }
    }

    /// Withdraw the index's completeness claim, so reads resolve from rows.
    ///
    /// #2521/#2522: a forked branch restored from the catalog manifest must
    /// not keep `create_branch`'s complete-from-birth marking — "empty is
    /// exact" only holds for branches created from birth, and a false
    /// complete-empty index permanently erases the fork's inherited pre-fork
    /// coverage (`snapshot_entries` would return `Some([])`, defeating every
    /// downstream guard). Recovery re-completes it from the parent chain
    /// after WAL replay. #3798: recovery also withdraws the claim when it
    /// cannot read the rows that would prove it.
    pub(crate) fn mark_unproven(&self) {
        let mut state = self.inner.write();
        state.complete = false;
    }

    /// #3766: no entries and no claim, as a restored fork child's index is
    /// before its parent chain seeds it.
    #[cfg(test)]
    pub(crate) fn reset_for_test(&self) {
        let mut state = self.inner.write();
        state.entries.clear();
        state.complete = false;
        state.sealed.clear();
        state.tail = None;
        state.revision = state.revision.wrapping_add(1);
    }

    /// W3.1b: the persistable form — entries with version ≤ `bound`, in
    /// version order. `None` unless the index is complete (persisting a
    /// partial index would fabricate coverage at restore).
    pub(crate) fn snapshot_entries(
        &self,
        bound: CommitVersion,
    ) -> Option<Vec<RetainedTimelineEntry>> {
        let state = self.inner.read();
        if !state.complete {
            return None;
        }
        let end = state
            .entries
            .partition_point(|entry| entry.commit_version().as_u64() <= bound.as_u64());
        Some(state.entries[..end].to_vec())
    }

    /// Record one applied commit. Called once per timeline row that reaches
    /// the branch append funnel, and by WAL replay for a commit whose rows are
    /// already durable (#3792) — the second row of a commit's pair (same
    /// version, same timestamp) is deduplicated here. Anything inconsistent
    /// (version regression, same version with a different timestamp) marks
    /// the index incomplete: lookups then fall back to the scan forever,
    /// which stays correct by construction.
    pub(crate) fn observe(&self, commit_version: CommitVersion, commit_timestamp: Timestamp) {
        let mut state = self.inner.write();
        if let Some(last) = state.entries.last().copied() {
            if commit_version.as_u64() <= last.commit_version().as_u64() {
                // Not an append: either a legitimate re-observation (the
                // pair's second row, or WAL replay re-applying commits a
                // restored checkpoint already covers — replay idempotence) or
                // an inconsistency. An exact match of an existing entry is a
                // no-op; anything else poisons completeness.
                let found = state
                    .entries
                    .binary_search_by_key(&commit_version.as_u64(), |entry| {
                        entry.commit_version().as_u64()
                    });
                match found {
                    Ok(at) if state.entries[at].commit_timestamp() == commit_timestamp => {}
                    Ok(_) | Err(_) => state.complete = false,
                }
                return;
            }
            if commit_timestamp < last.commit_timestamp() {
                state.timestamps_monotonic = false;
            }
        }
        state
            .entries
            .push(RetainedTimelineEntry::new(commit_version, commit_timestamp));
    }

    /// Seed from a timeline-space scan: `scanned` must be ALL retained
    /// entries of some view, in version order. Merges with in-process
    /// observations (which may extend past the scanned view) and marks the
    /// index complete. A version present in both with disagreeing timestamps
    /// keeps the index incomplete (corruption guard — the scan stays the
    /// source of truth).
    /// Attaches the wall-clock instant to an already-observed commit (#3112
    /// S2b). `committed_at` is commit-scoped and deliberately absent from rows
    /// (storage-format spec §10 req 13), so the row-driven apply funnel cannot
    /// carry it; the commit runtime — which holds the stamp — upgrades the
    /// entry here after the apply succeeds, and WAL replay does the same from
    /// the record.
    ///
    /// The rule is deliberately fail-soft and order-independent, because an
    /// unknown instant is a legal state while a wrong one is not:
    ///
    /// - unknown -> known upgrades (the stamp/WAL outranks an older checkpoint
    ///   section that predates the field),
    /// - known -> the same value is a no-op (replay idempotence),
    /// - known -> a DIFFERENT value is an inconsistency and poisons
    ///   completeness, exactly as a conflicting `commit_timestamp` does,
    /// - known -> unknown never downgrades,
    /// - an unobserved version is a no-op: the commit either never applied or
    ///   was rolled back, and inventing an entry here would forge a commit.
    pub(crate) fn observe_committed_at(&self, commit_version: CommitVersion, instant: Timestamp) {
        let mut state = self.inner.write();
        let Ok(at) = state
            .entries
            .binary_search_by_key(&commit_version.as_u64(), |entry| {
                entry.commit_version().as_u64()
            })
        else {
            return;
        };
        match state.entries[at].committed_at() {
            None => {
                state.entries[at] = state.entries[at].with_committed_at(Some(instant));
                // #3643: the durable chunk holding this entry is now stale.
                state.rewrote_entry(at);
            }
            Some(existing) if existing == instant => {}
            Some(_) => state.complete = false,
        }
    }

    pub(crate) fn seed_from_scan(
        &self,
        scanned: &[RetainedTimelineEntry],
        provenance: TimelineProvenance,
    ) {
        let mut state = self.inner.write();
        let mut merged = Vec::with_capacity(scanned.len().saturating_add(state.entries.len()));
        let mut observed = state.entries.iter().copied().peekable();
        for entry in scanned {
            while let Some(next) = observed.peek().copied() {
                if next.commit_version().as_u64() < entry.commit_version().as_u64() {
                    merged.push(next);
                    observed.next();
                } else {
                    break;
                }
            }
            let mut entry = *entry;
            if let Some(next) = observed.peek().copied() {
                if next.commit_version() == entry.commit_version() {
                    if next.commit_timestamp() != entry.commit_timestamp() {
                        return; // corruption guard: stay incomplete
                    }
                    // #3112 S2b: a scan can never supply `committed_at` (legacy
                    // timeline rows never carried it), so an instant already
                    // observed from the commit stamp or a WAL record must
                    // survive the merge — otherwise seeding would silently
                    // downgrade a known instant to unknown.
                    entry = entry.with_committed_at(entry.committed_at().or(next.committed_at()));
                    observed.next();
                }
            }
            merged.push(entry);
        }
        merged.extend(observed);
        let timestamps_monotonic = merged
            .windows(2)
            .all(|pair| pair[0].commit_timestamp() <= pair[1].commit_timestamp());
        let versions_ascending = merged
            .windows(2)
            .all(|pair| pair[0].commit_version().as_u64() < pair[1].commit_version().as_u64());
        if !versions_ascending {
            return; // scan not in strict version order: stay incomplete
        }
        state.entries = merged;
        state.timestamps_monotonic = timestamps_monotonic;
        state.complete = true;
        state.provenance = Some(provenance);
        // #3643: replaced entries void every durable chunk ref; recovery
        // re-seeds them after the seed (`seed_segments`).
        state.sealed.clear();
        state.tail = None;
        state.revision = state.revision.wrapping_add(1);
    }

    /// D2-A (#3798): complete the index from the branch's own surviving rows.
    /// `rows` holds the `(version, timestamp)` fact of every own commit above
    /// the version the index already proves (`rows_fill_floor`), in version
    /// order. A version the index lacks is inserted with no wall-clock instant,
    /// because rows never carry one. A version it holds at a different
    /// timestamp contradicts the rows, which are authoritative (R1), so the
    /// index is left unproven and reads resolve from the rows. Otherwise the
    /// index is complete. An index that was unproven, or carried a restored
    /// branch's birth mark, now names the rows as its source; one proven by a
    /// checkpoint group, a parent chain or a legacy scan keeps that source.
    /// Durable segment refs survive up to the first inserted entry.
    pub(crate) fn complete_from_rows(&self, rows: &[RetainedTimelineEntry]) {
        let mut state = self.inner.write();
        if !state.merge_facts(rows) {
            state.complete = false;
            return;
        }
        if !state.complete || state.provenance == Some(TimelineProvenance::Birth) {
            state.provenance = Some(TimelineProvenance::OwnRows);
        }
        state.complete = true;
    }

    /// #3790: complete the index from every row of its branch, its own and
    /// those its inherited layers serve, which hold its whole history. As in
    /// `complete_from_rows`, a row that contradicts a held entry leaves the
    /// index unproven (R1). Otherwise it is complete, and names the rows as its
    /// source whatever proved it before.
    pub(crate) fn complete_from_all_rows(&self, rows: &[RetainedTimelineEntry]) {
        let mut state = self.inner.write();
        if !state.merge_facts(rows) {
            state.complete = false;
            return;
        }
        state.complete = true;
        state.provenance = Some(TimelineProvenance::OwnRows);
    }

    /// #3766: check a complete fork child's index against its parent chain,
    /// once recovery has finished the parent's. `entries` is the parent's
    /// index at or below the fork version, and `provenance` says whether the
    /// parent's index proves its own history (`ParentChain`) or not
    /// (`UnverifiedFork`). An entry the index lacks is taken in, and the index
    /// takes `provenance`. An entry that contradicts a held one proves
    /// nothing: the index keeps its entries and is labelled `UnverifiedFork`.
    /// With no `entries` (no parent chain covers the child) it is only
    /// relabelled. Durable segment refs survive up to the first insertion.
    pub(crate) fn adopt_parent_chain(
        &self,
        entries: &[RetainedTimelineEntry],
        provenance: TimelineProvenance,
    ) {
        let mut state = self.inner.write();
        state.provenance = Some(if state.merge_facts(entries) {
            provenance
        } else {
            TimelineProvenance::UnverifiedFork
        });
    }

    /// #3643: what a checkpoint at `bound` must make durable. `None` unless the
    /// index is complete (as `snapshot_entries`).
    pub(crate) fn persist_plan(&self, bound: CommitVersion) -> Option<TimelinePersistPlan> {
        let state = self.inner.read();
        if !state.complete {
            return None;
        }
        let total = state
            .entries
            .partition_point(|entry| entry.commit_version().as_u64() <= bound.as_u64());
        let chunks = timeline_chunk_plan(total, state.sealed.len(), TIMELINE_CHUNK_ENTRIES);
        let new_chunks = state.entries[chunks.new_full.clone()]
            .chunks(TIMELINE_CHUNK_ENTRIES)
            .map(<[RetainedTimelineEntry]>::to_vec)
            .collect();
        let tail = match state.tail {
            _ if chunks.tail.is_empty() => TimelineTailPlan::None,
            // Re-usable only if it is exactly this range — the same first and
            // last version and count at this position (entries are strictly
            // ascending, so these pin the range; an in-place rewrite already
            // cleared the tail).
            Some(tail)
                if (
                    tail.first_version,
                    tail.last_version,
                    tail.entry_count as usize,
                ) == (
                    state.entries[chunks.tail.start].commit_version(),
                    state.entries[chunks.tail.end - 1].commit_version(),
                    chunks.tail.len(),
                ) =>
            {
                TimelineTailPlan::Reuse(tail)
            }
            _ => TimelineTailPlan::Write(state.entries[chunks.tail].to_vec()),
        };
        Some(TimelinePersistPlan {
            reused: state.sealed[..chunks.reused].to_vec(),
            new_chunks,
            tail,
            revision: state.revision,
        })
    }

    /// #3643: adopt the refs a COMPLETED checkpoint made durable for a plan cut
    /// at `revision`: `full` covers the branch's first `full.len()` chunks and
    /// `tail` the partial chunk after them. Refused when an entry was
    /// rewritten since the plan (the refs would describe stale content) or the
    /// index lost completeness.
    pub(crate) fn adopt_segments(
        &self,
        revision: u64,
        full: &[TimelineSegmentRef],
        tail: Option<TimelineSegmentRef>,
    ) {
        let mut state = self.inner.write();
        if !state.complete || state.revision != revision || full.len() < state.sealed.len() {
            return;
        }
        state.sealed = full.to_vec();
        state.tail = tail;
    }

    /// #3643: seed the durable refs of a restored timeline (after the entries
    /// were seeded). A ref is kept only where the installed entries still hold
    /// exactly its versions at its chunk position — recovery may fence out a
    /// predecessor generation's prefix, and a ref that no longer lines up
    /// would re-reference content the index does not have.
    pub(crate) fn seed_segments(&self, refs: &[TimelineSegmentRef]) {
        let mut state = self.inner.write();
        if !state.complete {
            return;
        }
        let lines_up =
            |state: &RetainedTimelineState, index: usize, segment: &TimelineSegmentRef| {
                let start = index * TIMELINE_CHUNK_ENTRIES;
                let end = start + segment.entry_count as usize;
                end <= state.entries.len()
                    && state.entries[start].commit_version() == segment.first_version
                    && state.entries[end - 1].commit_version() == segment.last_version
            };
        let mut sealed = Vec::new();
        for (index, segment) in refs.iter().enumerate() {
            if segment.entry_count as usize != TIMELINE_CHUNK_ENTRIES
                || !lines_up(&state, index, segment)
            {
                break;
            }
            sealed.push(*segment);
        }
        // The tail must be the final reference and line up. (A full-size last
        // reference that lines up was already sealed by the loop above.)
        let tail = refs
            .get(sealed.len())
            .filter(|segment| {
                sealed.len() + 1 == refs.len() && lines_up(&state, sealed.len(), segment)
            })
            .copied();
        state.sealed = sealed;
        state.tail = tail;
    }

    /// W3.1c: the version-bounded entries when the index is complete — the
    /// cold timeline surfaces materialize a full view from these. A bound
    /// above the tip serves the clamped provable prefix (#2853): those
    /// entries ARE the retained timeline; the shed suffix is not retained.
    pub(crate) fn materialized_entries(
        &self,
        version_bound: Option<CommitVersion>,
    ) -> Option<Vec<RetainedTimelineEntry>> {
        let state = self.inner.read();
        if !state.complete {
            return None;
        }
        Some(bounded_prefix(&state.entries, version_bound).to_vec())
    }

    /// The largest-timestamp entry at or before `query_timestamp`, among
    /// entries with version ≤ `version_bound` (`None` = no bound: serve the
    /// index tip, valid for live-memtable views where the scan itself races
    /// forward). Returns `None` when exactness cannot be proven — caller
    /// falls back to the scan.
    pub(crate) fn lookup_at_or_before(
        &self,
        query_timestamp: Timestamp,
        version_bound: Option<CommitVersion>,
    ) -> Option<RetainedTimelineLookup> {
        let state = self.inner.read();
        if !state.complete || !state.timestamps_monotonic {
            return None;
        }
        let prefix = bounded_prefix(&state.entries, version_bound);
        let Some(first) = prefix.first() else {
            return Some(RetainedTimelineLookup::Empty);
        };
        if query_timestamp < first.commit_timestamp() {
            return Some(RetainedTimelineLookup::BeforeRetainedHistory);
        }
        let upper = prefix.partition_point(|entry| entry.commit_timestamp() <= query_timestamp);
        let matched = prefix[upper.saturating_sub(1)];
        let latest = *prefix.last().expect("non-empty prefix has a latest entry");
        Some(if query_timestamp > latest.commit_timestamp() {
            RetainedTimelineLookup::AfterLatestRetained(matched)
        } else {
            RetainedTimelineLookup::Matched(matched)
        })
    }

    /// #3112 S3a: resolve a wall-clock instant to a commit boundary, among
    /// entries with version ≤ `version_bound`.
    ///
    /// `None` means the index cannot prove exactness — and unlike every other
    /// lookup here, the caller has NO fallback: `committed_at` is commit-scoped
    /// and absent from timeline rows (storage-format spec §10 req 13), so a
    /// scan cannot supply it even where the scan itself succeeds (legacy
    /// pre-elision rows, testkit views). The caller must refuse, never fall
    /// through to logical semantics.
    ///
    /// Note this does NOT require `timestamps_monotonic`: that flag guards
    /// binary search over the LOGICAL clock, which is a different axis. The
    /// wall-clock search builds its own monotonic key (see
    /// `resolve_wall_clock`).
    pub(crate) fn resolve_wall_clock(
        &self,
        target: Timestamp,
        version_bound: Option<CommitVersion>,
    ) -> Option<WallClockResolution> {
        let state = self.inner.read();
        if !state.complete {
            return None;
        }
        Some(resolve_wall_clock(
            bounded_prefix(&state.entries, version_bound),
            target,
        ))
    }

    /// #3112 S4: the wall-clock instants for a batch of commit versions, in
    /// the order asked.
    ///
    /// Batched because the caller's question is always plural — a key's
    /// history is a list of commits — and one lock acquisition beats one per
    /// row.
    ///
    /// Two levels of absence, deliberately not collapsed: the outer `None`
    /// means the index cannot prove coverage, so no instant can be trusted at
    /// all. A per-version `None` means that commit genuinely has no recorded
    /// instant — either it predates `committed_at` or it is outside retained
    /// history. Both render as "unknown" to a client, but only the outer case
    /// says the whole answer is unreliable.
    pub(crate) fn committed_at_for_versions(
        &self,
        versions: &[CommitVersion],
        version_bound: Option<CommitVersion>,
    ) -> Option<Vec<Option<Timestamp>>> {
        let state = self.inner.read();
        if !state.complete {
            return None;
        }
        let prefix = bounded_prefix(&state.entries, version_bound);
        Some(
            versions
                .iter()
                .map(|version| {
                    prefix
                        .binary_search_by_key(&version.as_u64(), |entry| {
                            entry.commit_version().as_u64()
                        })
                        .ok()
                        .and_then(|at| prefix[at].committed_at())
                })
                .collect(),
        )
    }

    /// The timestamp recorded for `version` among entries with version ≤
    /// `version_bound`. Outer `None` = fall back to the scan; inner `None` =
    /// proven absent from retained history.
    pub(crate) fn timestamp_for_version(
        &self,
        version: CommitVersion,
        version_bound: Option<CommitVersion>,
    ) -> RetainedVersionLookup {
        let state = self.inner.read();
        if !state.complete {
            return RetainedVersionLookup::Unproven;
        }
        // #2853: a version above the index tip may be a legally-shed mapping
        // (its rows exist; only the timeline fact is gone) — that is
        // unavailability, never proven absence.
        let tip = state
            .entries
            .last()
            .map_or(0, |entry| entry.commit_version().as_u64());
        if version.as_u64() > tip {
            return RetainedVersionLookup::Unproven;
        }
        let prefix = bounded_prefix(&state.entries, version_bound);
        match prefix
            .binary_search_by_key(&version.as_u64(), |entry| entry.commit_version().as_u64())
        {
            Ok(at) => RetainedVersionLookup::Found(prefix[at].commit_timestamp()),
            Err(_) => RetainedVersionLookup::Absent,
        }
    }
}

/// #3112 S3a: the wall-clock resolution rule, pure over a version-ordered
/// entry slice.
///
/// ```text
/// resolve(T) = the greatest version V such that runmax(V) <= T
/// where runmax(V) = max(committed_at[i]) over dated i <= V
/// ```
///
/// **Why the running max.** Raw `committed_at` is non-monotonic by construction
/// (NTP steps, cross-machine skew) while any at-or-before search needs a
/// monotonic key. The running max is not a smoothing convenience — it is the
/// only prefix-sound reading. Time travel selects a PREFIX of history, so a
/// commit whose instant regressed below its predecessor's cannot be selected
/// without also selecting that predecessor. Concretely, for instants
/// `[100, 105, 102, 110]`, `resolve(103)` is V1 — NOT the V3 that carries 102 —
/// because reaching V3 would drag in V2 at 105, which is after the target.
///
/// **Undated commits** (`committed_at == None`) are part of history and are
/// never themselves boundaries: version order decides what a prefix contains.
/// Their instants are unknown, so they cannot be compared to a target. Before
/// the first dated commit (history older than the field) that is why a target
/// below the dated range refuses instead of guessing. After it (commits
/// recovered from their rows, #3798), an undated commit's instant bounds the
/// running max of every boundary at or past it, and nothing bounds that
/// instant: the clock may have stepped back. So once the search reaches one,
/// the target refuses, whatever dated commits follow. Only boundaries before
/// the first such commit resolve.
fn resolve_wall_clock(entries: &[RetainedTimelineEntry], target: Timestamp) -> WallClockResolution {
    // No commits means no history to be undated (#3588).
    if entries.is_empty() {
        return WallClockResolution::NoCommits;
    }
    let Some(dated_start) = entries
        .iter()
        .position(|entry| entry.committed_at().is_some())
    else {
        return WallClockResolution::NoDatedHistory;
    };
    let dated = &entries[dated_start..];

    // Walk once, carrying the running max over dated entries; `matched`
    // trails the last one whose runmax still fits under the target.
    // Non-decreasing by construction, so the first overshoot ends the search.
    // `undated_reached` records an undated commit met before the search
    // stopped: its unknown instant may lie past the target.
    let mut running_max: Option<Timestamp> = None;
    let mut matched: Option<RetainedTimelineEntry> = None;
    let mut undated_reached = false;
    for entry in dated {
        let Some(instant) = entry.committed_at() else {
            undated_reached = true;
            continue;
        };
        let next_max = running_max.map_or(instant, |current| current.max(instant));
        if next_max > target {
            break;
        }
        running_max = Some(next_max);
        matched = Some(*entry);
    }
    if undated_reached {
        return WallClockResolution::AmongUndatedCommits;
    }

    // Past the tip raises rather than clamping to current state (D3). The
    // global max is the runmax of the last entry, which is what "the latest
    // dated commit" means once instants can regress.
    let latest_dated = dated
        .iter()
        .filter_map(|entry| entry.committed_at())
        .max()
        .expect("a non-empty dated suffix has a maximum instant");
    if target > latest_dated {
        return WallClockResolution::AfterLatestDated;
    }

    match matched {
        Some(entry) => WallClockResolution::Matched(entry),
        // Nothing fit: the target sits below the first dated instant.
        None if dated_start > 0 => WallClockResolution::BeforeDatedWithUndatedPrefix,
        None => WallClockResolution::BeforeDatedHistory,
    }
}

/// The version-bounded prefix of the version-ordered entries, CLAMPED to the
/// index tip. A view bound above the tip means the view holds content whose
/// (version→timestamp) facts were legally shed (flush-published rows outlive
/// WAL'd timeline facts after a lossy crash — DUR-011): retained history then
/// SHRINKS to the provable prefix, it does not vanish (#2853). Lookups past
/// the tip stay unavailable through each surface's own arm.
fn bounded_prefix(
    entries: &[RetainedTimelineEntry],
    version_bound: Option<CommitVersion>,
) -> &[RetainedTimelineEntry] {
    match version_bound {
        None => entries,
        Some(bound) => {
            let end =
                entries.partition_point(|entry| entry.commit_version().as_u64() <= bound.as_u64());
            &entries[..end]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const N: usize = TIMELINE_CHUNK_ENTRIES;

    /// #3643: an index observed through `count` commits (versions 1..=count),
    /// complete from birth.
    fn index_with(count: usize) -> Arc<RetainedCommitTimeline> {
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        for version in 1..=count as u64 {
            index.observe(
                CommitVersion::new(version),
                Timestamp::from_micros(version * 10),
            );
        }
        index
    }

    fn segment(sealing: u64, first: usize, count: usize) -> TimelineSegmentRef {
        TimelineSegmentRef {
            sealing_snapshot_id: sealing,
            ordinal: 0,
            entry_count: u32::try_from(count).expect("fits"),
            first_version: CommitVersion::new(first as u64),
            last_version: CommitVersion::new((first + count - 1) as u64),
            crc32: 0,
        }
    }

    /// D2-A (#3798): only a checkpoint group proves a recovered index below
    /// some version; every other source leaves the whole branch to its rows.
    #[test]
    fn rows_fill_floor_truth_table() {
        for (provenance, floor) in [
            (None, 0),
            (Some(TimelineProvenance::Birth), 0),
            (Some(TimelineProvenance::ParentChain), 0),
            (Some(TimelineProvenance::OwnRows), 0),
            (
                Some(TimelineProvenance::CheckpointGroup {
                    through: CommitVersion::new(7),
                }),
                7,
            ),
        ] {
            assert_eq!(
                rows_fill_floor(provenance),
                CommitVersion::new(floor),
                "{provenance:?}"
            );
        }
    }

    /// D2-A (#3798): row facts merge into held entries in version order; the
    /// first inserted position is reported; a held entry wins a tie and keeps
    /// its instant; a disagreeing timestamp refuses the merge.
    #[test]
    fn merge_row_facts_truth_table() {
        let versions = |entries: &[RetainedTimelineEntry]| {
            entries
                .iter()
                .map(|entry| entry.commit_version().as_u64())
                .collect::<Vec<_>>()
        };
        for (held, rows, merged, first) in [
            (vec![], vec![], vec![], None),
            (vec![entry(1, 10), entry(2, 20)], vec![], vec![1, 2], None),
            (
                vec![],
                vec![entry(1, 10), entry(2, 20)],
                vec![1, 2],
                Some(0),
            ),
            (
                vec![entry(1, 10), entry(3, 30)],
                vec![entry(2, 20)],
                vec![1, 2, 3],
                Some(1),
            ),
            (
                vec![entry(1, 10), entry(2, 20)],
                vec![entry(3, 30), entry(4, 40)],
                vec![1, 2, 3, 4],
                Some(2),
            ),
            (
                vec![entry(2, 20)],
                vec![entry(1, 10), entry(3, 30)],
                vec![1, 2, 3],
                Some(0),
            ),
            (
                vec![entry(1, 10), entry(2, 20)],
                vec![entry(2, 20)],
                vec![1, 2],
                None,
            ),
        ] {
            let (actual, actual_first) =
                merge_row_facts(&held, &rows).expect("consistent facts merge");
            assert_eq!(versions(&actual), merged, "{held:?} + {rows:?}");
            assert_eq!(actual_first, first, "{held:?} + {rows:?}");
        }

        let (kept, _) = merge_row_facts(&[dated(1, 10, 100)], &[entry(1, 10)]).expect("tie");
        assert_eq!(kept, vec![dated(1, 10, 100)], "the held instant survives");
        assert_eq!(merge_row_facts(&[entry(1, 10)], &[entry(1, 11)]), None);
    }

    /// D2-A (#3798): an unproven index completes from its rows, merged with
    /// what replay observed, and names the rows as its source.
    #[test]
    fn complete_from_rows_completes_an_unproven_index() {
        let index = RetainedCommitTimeline::new();
        index.observe(CommitVersion::new(3), Timestamp::from_micros(30));
        index.complete_from_rows(&[entry(1, 10), entry(2, 30)]);

        assert_eq!(index.provenance(), Some(TimelineProvenance::OwnRows));
        assert_eq!(
            index.materialized_entries(None),
            Some(vec![entry(1, 10), entry(2, 30), entry(3, 30)])
        );
        // Equal neighbouring timestamps still search by timestamp.
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(30), None),
            Some(RetainedTimelineLookup::Matched(entry(3, 30)))
        );
    }

    /// D2-A (#3798): a group-seeded index keeps its provenance. Its durable
    /// segment refs all survive a fill that inserts nothing; a fill that
    /// inserts an entry keeps only the chunks before it.
    #[test]
    fn complete_from_rows_keeps_a_proven_index_source_and_its_earlier_segments() {
        // Two full chunks, versions 1..=2N+1 without N+5 (in the second).
        let gap = (N + 5) as u64;
        let through = CommitVersion::new((2 * N + 1) as u64);
        let group = (1..=(2 * N + 1) as u64)
            .filter(|version| *version != gap)
            .map(|version| entry(version, version * 10))
            .collect::<Vec<_>>();
        let refs = [
            segment(1, 1, N),
            TimelineSegmentRef {
                last_version: through,
                ..segment(2, N + 1, N)
            },
        ];
        let seeded = || {
            let index = RetainedCommitTimeline::new();
            index.seed_from_scan(&group, TimelineProvenance::CheckpointGroup { through });
            index.seed_segments(&refs);
            index
        };

        let unchanged = seeded();
        unchanged
            .complete_from_rows(&[entry(1, 10), entry(through.as_u64(), through.as_u64() * 10)]);
        let plan = unchanged.persist_plan(through).expect("plan");
        assert_eq!(
            plan.reused,
            refs.to_vec(),
            "nothing inserted, nothing stale"
        );
        assert_eq!(plan.tail, TimelineTailPlan::None);

        let filled = seeded();
        filled.complete_from_rows(&[entry(gap, gap * 10)]);
        assert_eq!(
            filled.provenance(),
            Some(TimelineProvenance::CheckpointGroup { through })
        );
        assert_eq!(
            filled
                .materialized_entries(None)
                .expect("complete")
                .iter()
                .map(|entry| entry.commit_version().as_u64())
                .collect::<Vec<_>>(),
            (1..=through.as_u64()).collect::<Vec<_>>()
        );
        let plan = filled.persist_plan(through).expect("plan");
        assert_eq!(
            plan.reused,
            refs[..1].to_vec(),
            "only the chunk before the gap"
        );
        assert_eq!(
            plan.new_chunks.len(),
            1,
            "the chunk holding the gap is resealed"
        );
        assert!(matches!(plan.tail, TimelineTailPlan::Write(ref tail) if tail.len() == 1));
    }

    /// D2-A (#3798): a row that contradicts a held entry leaves the index
    /// unproven, so reads resolve from the rows.
    #[test]
    fn complete_from_rows_leaves_a_contradicted_index_unproven() {
        let index = index_with(2);
        index.complete_from_rows(&[entry(2, 999)]);
        assert!(!index.is_complete());
        assert_eq!(index.provenance(), None);
    }

    /// D2-A: the provenance names the last completing source, and is hidden
    /// while the index is unproven.
    #[test]
    fn provenance_names_the_completing_source_and_hides_while_unproven() {
        let index = RetainedCommitTimeline::new();
        assert_eq!(index.provenance(), None);
        index.mark_complete_from_birth();
        assert_eq!(index.provenance(), Some(TimelineProvenance::Birth));
        index.seed_from_scan(&[entry(1, 10)], TimelineProvenance::ParentChain);
        assert_eq!(index.provenance(), Some(TimelineProvenance::ParentChain));
        index.observe(CommitVersion::new(1), Timestamp::from_micros(11));
        assert_eq!(index.provenance(), None, "a conflicting observation");
    }

    /// D2-A (#3798): after a fill from rows, an index that was unproven or
    /// carried a birth mark names the rows; one proven by another source keeps
    /// it. A stale label on a poisoned index does not survive.
    #[test]
    fn complete_from_rows_names_its_source_truth_table() {
        let through = CommitVersion::new(9);
        let birth = || {
            let index = RetainedCommitTimeline::new();
            index.mark_complete_from_birth();
            index
        };
        let seeded = |provenance| {
            let index = RetainedCommitTimeline::new();
            index.seed_from_scan(&[entry(1, 10)], provenance);
            index
        };
        let poisoned = || {
            let index = seeded(TimelineProvenance::ParentChain);
            index.observe(CommitVersion::new(1), Timestamp::from_micros(11));
            index
        };
        for (index, expected) in [
            (RetainedCommitTimeline::new(), TimelineProvenance::OwnRows),
            (birth(), TimelineProvenance::OwnRows),
            (poisoned(), TimelineProvenance::OwnRows),
            (
                seeded(TimelineProvenance::ParentChain),
                TimelineProvenance::ParentChain,
            ),
            (
                seeded(TimelineProvenance::LegacyRows),
                TimelineProvenance::LegacyRows,
            ),
            (
                seeded(TimelineProvenance::CheckpointGroup { through }),
                TimelineProvenance::CheckpointGroup { through },
            ),
            (
                seeded(TimelineProvenance::UnverifiedFork),
                TimelineProvenance::UnverifiedFork,
            ),
        ] {
            index.complete_from_rows(&[entry(2, 20)]);
            assert_eq!(index.provenance(), Some(expected));
        }
    }

    /// #3766: a complete index proves its branch's history unless nothing
    /// verified the history its fork child inherited. An unproven index leaves
    /// lookups to the branch's rows, own and inherited, which prove it (#3790).
    #[test]
    fn provenance_proves_history_truth_table() {
        let through = CommitVersion::new(9);
        for (provenance, proves) in [
            (None, true),
            (Some(TimelineProvenance::Birth), true),
            (Some(TimelineProvenance::CheckpointGroup { through }), true),
            (Some(TimelineProvenance::ParentChain), true),
            (Some(TimelineProvenance::OwnRows), true),
            (Some(TimelineProvenance::LegacyRows), true),
            (Some(TimelineProvenance::UnverifiedFork), false),
        ] {
            assert_eq!(
                provenance_proves_history(provenance),
                proves,
                "{provenance:?}"
            );
        }
    }

    /// #3766: a parent chain proves a child's inherited history only from a
    /// parent index that proves its own, except at fork version zero, where
    /// there is none to prove.
    #[test]
    fn parent_chain_provenance_truth_table() {
        use TimelineProvenance::{
            Birth, CheckpointGroup, LegacyRows, OwnRows, ParentChain, UnverifiedFork,
        };
        let through = CommitVersion::new(9);
        for (parent, expected) in [
            (None, UnverifiedFork),
            (Some(Birth), ParentChain),
            (Some(CheckpointGroup { through }), ParentChain),
            (Some(ParentChain), ParentChain),
            (Some(OwnRows), ParentChain),
            (Some(LegacyRows), ParentChain),
            (Some(UnverifiedFork), UnverifiedFork),
        ] {
            assert_eq!(
                parent_chain_provenance(parent, CommitVersion::new(1)),
                expected,
                "{parent:?}"
            );
            assert_eq!(
                parent_chain_provenance(parent, CommitVersion::ZERO),
                ParentChain,
                "{parent:?} at fork version zero"
            );
        }
    }

    /// #3790: rows that hold a branch's whole history complete its index and
    /// name the rows as its source, whatever proved it before; a row that
    /// contradicts a held entry leaves it unproven.
    #[test]
    fn complete_from_all_rows_names_the_rows_or_leaves_a_contradiction_unproven() {
        let through = CommitVersion::new(9);
        for provenance in [
            None,
            Some(TimelineProvenance::UnverifiedFork),
            Some(TimelineProvenance::ParentChain),
            Some(TimelineProvenance::CheckpointGroup { through }),
        ] {
            let index = RetainedCommitTimeline::new();
            index.observe(CommitVersion::new(3), Timestamp::from_micros(30));
            if let Some(provenance) = provenance {
                index.seed_from_scan(&[entry(3, 30)], provenance);
            }
            index.complete_from_all_rows(&[entry(1, 10), entry(3, 30)]);
            assert_eq!(
                index.provenance(),
                Some(TimelineProvenance::OwnRows),
                "{provenance:?}"
            );
            assert_eq!(
                index.materialized_entries(None),
                Some(vec![entry(1, 10), entry(3, 30)]),
                "{provenance:?}"
            );
        }

        let contradicted = RetainedCommitTimeline::new();
        contradicted.seed_from_scan(&[entry(3, 31)], TimelineProvenance::UnverifiedFork);
        contradicted.complete_from_all_rows(&[entry(3, 30)]);
        assert!(!contradicted.is_complete());
        assert_eq!(contradicted.provenance(), None);
    }

    /// #3766: a complete fork child's index takes in the parent-chain entries
    /// it lacks and the chain's label. A chain that contradicts a held entry
    /// proves nothing: the index keeps its entries, still complete, and is
    /// labelled unverified. With no chain it is only relabelled.
    #[test]
    fn adopt_parent_chain_takes_in_missing_history_or_marks_the_index_unverified() {
        let through = CommitVersion::new(9);
        let child = || {
            let index = RetainedCommitTimeline::new();
            index.seed_from_scan(
                &[entry(3, 30)],
                TimelineProvenance::CheckpointGroup { through },
            );
            index
        };

        let adopted = child();
        adopted.adopt_parent_chain(
            &[entry(1, 10), entry(2, 20)],
            TimelineProvenance::ParentChain,
        );
        assert_eq!(adopted.provenance(), Some(TimelineProvenance::ParentChain));
        assert_eq!(
            adopted.materialized_entries(None),
            Some(vec![entry(1, 10), entry(2, 20), entry(3, 30)])
        );
        assert_eq!(
            adopted.lookup_at_or_before(Timestamp::from_micros(15), None),
            Some(RetainedTimelineLookup::Matched(entry(1, 10)))
        );

        let from_unproven_parent = child();
        from_unproven_parent
            .adopt_parent_chain(&[entry(1, 10)], TimelineProvenance::UnverifiedFork);
        assert_eq!(
            from_unproven_parent.provenance(),
            Some(TimelineProvenance::UnverifiedFork)
        );
        assert_eq!(
            from_unproven_parent.materialized_entries(None),
            Some(vec![entry(1, 10), entry(3, 30)])
        );

        let contradicted = child();
        contradicted.adopt_parent_chain(&[entry(3, 31)], TimelineProvenance::ParentChain);
        assert_eq!(
            contradicted.provenance(),
            Some(TimelineProvenance::UnverifiedFork)
        );
        assert_eq!(
            contradicted.materialized_entries(None),
            Some(vec![entry(3, 30)])
        );

        let unchecked = child();
        unchecked.adopt_parent_chain(&[], TimelineProvenance::UnverifiedFork);
        assert_eq!(
            unchecked.provenance(),
            Some(TimelineProvenance::UnverifiedFork)
        );
        assert_eq!(
            unchecked.materialized_entries(None),
            Some(vec![entry(3, 30)])
        );
    }

    /// #3643: the chunk arithmetic, on both sides of every boundary.
    #[test]
    fn timeline_chunk_plan_truth_table() {
        for (total, sealed, chunk, reused, new_full, tail) in [
            (0, 0, 4, 0, 0..0, 0..0),
            (3, 0, 4, 0, 0..0, 0..3),
            (4, 0, 4, 0, 0..4, 4..4),
            (5, 0, 4, 0, 0..4, 4..5),
            (9, 1, 4, 1, 4..8, 8..9),
            (9, 2, 4, 2, 8..8, 8..9),
            // More sealed refs than full chunks under the bound: re-use only
            // the chunks the bound covers.
            (5, 2, 4, 1, 4..4, 4..5),
            (8, 2, 4, 2, 8..8, 8..8),
        ] {
            assert_eq!(
                timeline_chunk_plan(total, sealed, chunk),
                TimelineChunkPlan {
                    reused,
                    new_full,
                    tail
                },
                "total={total} sealed={sealed} chunk={chunk}"
            );
        }
    }

    #[test]
    fn persist_plan_is_none_until_the_index_is_complete() {
        let index = RetainedCommitTimeline::new();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        assert_eq!(index.persist_plan(CommitVersion::new(1)), None);
    }

    /// A fresh index seals every full chunk and writes the tail; after the
    /// checkpoint completes, the next plan re-uses both until the tail grows.
    #[test]
    fn persist_plan_seals_full_chunks_once_and_reuses_an_unchanged_tail() {
        let index = index_with(N + 3);
        let bound = CommitVersion::new((N + 3) as u64);
        let first = index.persist_plan(bound).expect("complete");
        assert!(first.reused.is_empty());
        assert_eq!(first.new_chunks.len(), 1);
        assert_eq!(first.new_chunks[0].len(), N);
        let TimelineTailPlan::Write(tail) = &first.tail else {
            panic!("a fresh tail is written: {:?}", first.tail);
        };
        assert_eq!(tail.len(), 3);

        let full = segment(1, 1, N);
        let tail_ref = segment(1, N + 1, 3);
        index.adopt_segments(first.revision, &[full], Some(tail_ref));
        let second = index.persist_plan(bound).expect("complete");
        assert_eq!(second.reused, vec![full]);
        assert!(second.new_chunks.is_empty());
        assert_eq!(second.tail, TimelineTailPlan::Reuse(tail_ref));

        // The tail grows: the full chunk is still re-used, the tail rewritten.
        index.observe(
            CommitVersion::new((N + 4) as u64),
            Timestamp::from_micros(((N + 4) * 10) as u64),
        );
        let third = index
            .persist_plan(CommitVersion::new((N + 4) as u64))
            .expect("complete");
        assert_eq!(third.reused, vec![full]);
        assert!(matches!(&third.tail, TimelineTailPlan::Write(tail) if tail.len() == 4));

        // A bound below the tail's end cuts the tail short: not re-usable.
        let bounded = index
            .persist_plan(CommitVersion::new((N + 1) as u64))
            .expect("complete");
        assert!(matches!(&bounded.tail, TimelineTailPlan::Write(tail) if tail.len() == 1));
        // A bound so low the tail range starts at the first entry, with the
        // adopted tail's length: the versions differ, so it is not re-used.
        let rewound = index.persist_plan(CommitVersion::new(4)).expect("complete");
        assert!(matches!(&rewound.tail, TimelineTailPlan::Write(tail) if tail.len() == 4));
        let low = index_with(N + 3);
        low.adopt_segments(
            low.persist_plan(bound).expect("plan").revision,
            &[full],
            Some(tail_ref),
        );
        let low_plan = low.persist_plan(CommitVersion::new(3)).expect("complete");
        assert!(
            matches!(&low_plan.tail, TimelineTailPlan::Write(tail) if tail.len() == 3),
            "a same-length range at another position is not the adopted tail: {:?}",
            low_plan.tail
        );
        // A timeline ending on a chunk boundary has no tail at all.
        let boundary = index
            .persist_plan(CommitVersion::new(N as u64))
            .expect("complete");
        assert_eq!(boundary.tail, TimelineTailPlan::None);
        assert_eq!(boundary.reused, vec![full]);
    }

    /// Rewriting an entry in place (a `committed_at` upgrade) voids the refs
    /// from its chunk on, and refuses an adoption cut before the rewrite.
    #[test]
    fn a_rewritten_entry_voids_its_chunk_and_any_adoption_cut_before_it() {
        let index = index_with(2 * N + 1);
        let bound = CommitVersion::new((2 * N + 1) as u64);
        let plan = index.persist_plan(bound).expect("complete");
        let refs = [segment(1, 1, N), segment(1, N + 1, N)];
        index.adopt_segments(plan.revision, &refs, Some(segment(1, 2 * N + 1, 1)));
        assert_eq!(
            index.persist_plan(bound).expect("plan").reused,
            refs.to_vec()
        );

        // An instant arrives for an entry in the SECOND chunk.
        let stale = index.persist_plan(bound).expect("plan");
        index.observe_committed_at(
            CommitVersion::new((N + 5) as u64),
            Timestamp::from_micros(1_700_000_000_000_000),
        );
        let after = index.persist_plan(bound).expect("plan");
        assert_eq!(after.reused, vec![refs[0]], "the first chunk stays durable");
        assert_eq!(after.new_chunks.len(), 1, "the second chunk is resealed");
        assert!(matches!(after.tail, TimelineTailPlan::Write(_)));

        // A checkpoint whose plan predates the rewrite may not adopt.
        index.adopt_segments(stale.revision, &refs, None);
        assert_eq!(
            index.persist_plan(bound).expect("plan").reused,
            vec![refs[0]]
        );

        // Re-observing an already known instant rewrites nothing.
        let settled = index.persist_plan(bound).expect("plan");
        index.observe_committed_at(
            CommitVersion::new((N + 5) as u64),
            Timestamp::from_micros(1_700_000_000_000_000),
        );
        assert_eq!(
            index.persist_plan(bound).expect("plan").revision,
            settled.revision
        );
    }

    /// An adoption may extend the durable refs but never shrink them, and an
    /// index that lost completeness adopts nothing.
    #[test]
    fn adopt_segments_only_extends_a_complete_index() {
        let index = index_with(2 * N);
        let bound = CommitVersion::new((2 * N) as u64);
        let plan = index.persist_plan(bound).expect("complete");
        let refs = [segment(1, 1, N), segment(1, N + 1, N)];
        index.adopt_segments(plan.revision, &refs, None);
        index.adopt_segments(plan.revision, &refs[..1], None);
        assert_eq!(
            index.persist_plan(bound).expect("plan").reused,
            refs.to_vec()
        );

        let incomplete = index_with(N);
        let plan = incomplete
            .persist_plan(CommitVersion::new(N as u64))
            .expect("plan");
        incomplete.mark_unproven();
        incomplete.adopt_segments(plan.revision, &refs[..1], None);
        incomplete.seed_from_scan(&[], TimelineProvenance::OwnRows);
        assert!(incomplete
            .persist_plan(CommitVersion::new(N as u64))
            .expect("complete again")
            .reused
            .is_empty());
    }

    /// Recovery seeds refs only where the installed entries still hold their
    /// versions at their chunk positions; the first misaligned ref ends the
    /// sealed prefix, and a tail must be the last ref and line up too.
    #[test]
    fn seed_segments_keeps_only_refs_that_line_up_with_the_entries() {
        let index = index_with(2 * N + 2);
        let bound = CommitVersion::new((2 * N + 2) as u64);
        let refs = [
            segment(1, 1, N),
            segment(2, N + 1, N),
            segment(3, 2 * N + 1, 2),
        ];
        index.seed_segments(&refs);
        let plan = index.persist_plan(bound).expect("plan");
        assert_eq!(plan.reused, refs[..2].to_vec());
        assert_eq!(plan.tail, TimelineTailPlan::Reuse(refs[2]));

        // A fenced prefix: the entries no longer start at version 1.
        let fenced = RetainedCommitTimeline::new();
        fenced.mark_complete_from_birth();
        for version in 2..=(N + 1) as u64 {
            fenced.observe(
                CommitVersion::new(version),
                Timestamp::from_micros(version * 10),
            );
        }
        fenced.seed_segments(&[segment(1, 1, N)]);
        assert!(fenced
            .persist_plan(CommitVersion::new((N + 1) as u64))
            .expect("plan")
            .reused
            .is_empty());

        // A partial ref before the last one ends the sealed prefix, and the
        // mismatched tail is not adopted either.
        let short = index_with(N + 2);
        short.seed_segments(&[segment(1, 1, 2), segment(1, 3, N)]);
        let plan = short
            .persist_plan(CommitVersion::new((N + 2) as u64))
            .expect("plan");
        assert!(plan.reused.is_empty());
        assert!(matches!(plan.tail, TimelineTailPlan::Write(_)));

        // A tail that is not the last ref is not adopted.
        let tails = index_with(N + 2);
        tails.seed_segments(&[segment(1, 1, N), segment(1, N + 1, 1), segment(1, N + 2, 1)]);
        let plan = tails
            .persist_plan(CommitVersion::new((N + 2) as u64))
            .expect("plan");
        assert_eq!(plan.reused, vec![segment(1, 1, N)]);
        assert!(matches!(plan.tail, TimelineTailPlan::Write(_)));

        // A reference that lines up as a tail but is not the last one is not
        // adopted: a plan whose tail range it happens to match still writes.
        let early = index_with(3);
        early.seed_segments(&[segment(1, 1, 2), segment(1, 3, 1)]);
        assert!(matches!(
            early
                .persist_plan(CommitVersion::new(2))
                .expect("plan")
                .tail,
            TimelineTailPlan::Write(_)
        ));

        // An incomplete index seeds nothing.
        let incomplete = RetainedCommitTimeline::new();
        incomplete.seed_segments(&refs);
        incomplete.seed_from_scan(&[], TimelineProvenance::OwnRows);
        assert!(incomplete
            .persist_plan(CommitVersion::new(1))
            .expect("plan")
            .reused
            .is_empty());
    }

    /// #3112 S2b: the `observe_committed_at` upgrade rule, arm by arm. The rule
    /// is deliberately fail-soft — an unknown instant is legal, a wrong one is
    /// not — so each arm is pinned separately.
    #[test]
    fn observe_committed_at_upgrades_unknown_to_known() {
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        assert_eq!(
            index.materialized_entries(None).expect("complete")[0].committed_at(),
            None,
            "the row-driven funnel cannot supply the instant"
        );

        index.observe_committed_at(CommitVersion::new(1), Timestamp::from_micros(1_788_000));
        let entries = index.materialized_entries(None).expect("still complete");
        assert_eq!(
            entries[0].committed_at(),
            Some(Timestamp::from_micros(1_788_000))
        );
        // The upgrade must not disturb the identity fields or completeness.
        assert_eq!(entries[0].commit_version(), CommitVersion::new(1));
        assert_eq!(entries[0].commit_timestamp(), Timestamp::from_micros(10));
    }

    #[test]
    fn observe_committed_at_is_idempotent_for_the_same_instant() {
        // Replay re-applies commits a restored checkpoint already covers, so
        // re-observing the SAME instant must be a no-op, not a conflict.
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        index.observe_committed_at(CommitVersion::new(1), Timestamp::from_micros(1_788_000));
        index.observe_committed_at(CommitVersion::new(1), Timestamp::from_micros(1_788_000));

        let entries = index.materialized_entries(None).expect("still complete");
        assert_eq!(
            entries[0].committed_at(),
            Some(Timestamp::from_micros(1_788_000))
        );
    }

    #[test]
    fn observe_committed_at_poisons_completeness_on_a_conflicting_instant() {
        // Two different instants for one commit is an inconsistency, handled
        // exactly like a conflicting commit_timestamp: stop claiming exactness.
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        index.observe_committed_at(CommitVersion::new(1), Timestamp::from_micros(1_788_000));
        index.observe_committed_at(CommitVersion::new(1), Timestamp::from_micros(1_999_000));

        assert!(
            !index.is_complete_for_test(),
            "a conflicting instant must poison completeness"
        );
    }

    #[test]
    fn observe_committed_at_never_forges_an_unobserved_commit() {
        // The commit either never applied or was rolled back; inventing an
        // entry here would fabricate a commit the timeline never saw.
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        index.observe_committed_at(CommitVersion::new(7), Timestamp::from_micros(1_788_000));

        let entries = index.materialized_entries(None).expect("still complete");
        assert_eq!(entries.len(), 1, "no entry may be forged");
        assert_eq!(entries[0].commit_version(), CommitVersion::new(1));
    }

    #[test]
    fn seeding_from_a_scan_preserves_an_already_known_instant() {
        // A scan reads legacy timeline rows, which never carried `committed_at`.
        // Merging one over a live-observed commit must NOT downgrade a known
        // instant to unknown — the seed is a completeness repair, not a source
        // of truth for the wall clock.
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        index.observe_committed_at(CommitVersion::new(1), Timestamp::from_micros(1_788_000));

        index.seed_from_scan(&[entry(1, 10), entry(2, 20)], TimelineProvenance::OwnRows);

        let entries = index
            .materialized_entries(None)
            .expect("complete after seed");
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries[0].committed_at(),
            Some(Timestamp::from_micros(1_788_000)),
            "the scan must not erase an instant it cannot supply"
        );
        assert_eq!(
            entries[1].committed_at(),
            None,
            "a scan-only commit stays unknown"
        );
    }

    fn entry(version: u64, timestamp: u64) -> RetainedTimelineEntry {
        RetainedTimelineEntry::new(
            CommitVersion::new(version),
            Timestamp::from_micros(timestamp),
        )
    }

    /// A dated entry: logical timestamp and wall-clock instant chosen
    /// independently, because conflating the two clocks is exactly the bug
    /// this epic exists to prevent.
    fn dated(version: u64, timestamp: u64, instant: u64) -> RetainedTimelineEntry {
        entry(version, timestamp).with_committed_at(Some(Timestamp::from_micros(instant)))
    }

    fn resolve(entries: &[RetainedTimelineEntry], target: u64) -> WallClockResolution {
        resolve_wall_clock(entries, Timestamp::from_micros(target))
    }

    /// #3112 S4: the batch instant lookup. Order and per-version absence are
    /// the whole contract here — a history view zips these onto rows, so a
    /// shifted or reordered result would silently date every row wrongly.
    #[test]
    fn committed_at_for_versions_answers_in_the_order_asked() {
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        for (version, timestamp, instant) in [(1, 10, 100), (2, 20, 200), (3, 30, 300)] {
            index.observe(
                CommitVersion::new(version),
                Timestamp::from_micros(timestamp),
            );
            index
                .observe_committed_at(CommitVersion::new(version), Timestamp::from_micros(instant));
        }

        // Newest-first, the order a history view asks in — not sorted order.
        let asked = [
            CommitVersion::new(3),
            CommitVersion::new(1),
            CommitVersion::new(2),
        ];
        assert_eq!(
            index.committed_at_for_versions(&asked, None),
            Some(vec![
                Some(Timestamp::from_micros(300)),
                Some(Timestamp::from_micros(100)),
                Some(Timestamp::from_micros(200)),
            ]),
            "answers must follow the order asked, not the index order"
        );
    }

    /// An undated or unretained commit reports `None` in its own slot without
    /// disturbing its neighbours — history stays exact even where dates are
    /// missing.
    #[test]
    fn committed_at_for_versions_reports_per_version_absence() {
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        index.observe(CommitVersion::new(2), Timestamp::from_micros(20));
        index.observe_committed_at(CommitVersion::new(2), Timestamp::from_micros(200));

        let asked = [
            CommitVersion::new(1), // observed, never dated
            CommitVersion::new(2), // dated
            CommitVersion::new(9), // never observed at all
        ];
        assert_eq!(
            index.committed_at_for_versions(&asked, None),
            Some(vec![None, Some(Timestamp::from_micros(200)), None])
        );
    }

    /// An unproven index cannot vouch for any instant, so the caller is told
    /// so once rather than being handed a partially-trustworthy list.
    #[test]
    fn committed_at_for_versions_is_unproven_while_the_index_is_incomplete() {
        let index = RetainedCommitTimeline::new();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        index.observe_committed_at(CommitVersion::new(1), Timestamp::from_micros(100));

        assert_eq!(
            index.committed_at_for_versions(&[CommitVersion::new(1)], None),
            None
        );

        index.seed_from_scan(&[entry(1, 10)], TimelineProvenance::OwnRows);
        assert_eq!(
            index.committed_at_for_versions(&[CommitVersion::new(1)], None),
            Some(vec![Some(Timestamp::from_micros(100))])
        );
    }

    /// The version bound applies here as everywhere else: a pinned view must
    /// not learn dates for commits past its own frontier.
    #[test]
    fn committed_at_for_versions_honors_the_version_bound() {
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        for (version, timestamp, instant) in [(1, 10, 100), (2, 20, 200)] {
            index.observe(
                CommitVersion::new(version),
                Timestamp::from_micros(timestamp),
            );
            index
                .observe_committed_at(CommitVersion::new(version), Timestamp::from_micros(instant));
        }

        assert_eq!(
            index.committed_at_for_versions(
                &[CommitVersion::new(1), CommitVersion::new(2)],
                Some(CommitVersion::new(1))
            ),
            Some(vec![Some(Timestamp::from_micros(100)), None]),
            "version 2 is past the bound, so its date is not visible"
        );
    }

    /// #3112 S3a: the resolution rule's truth table. Each arm is pinned
    /// separately — the arms are the contract, and the mutation gate mutates
    /// each comparison that separates them.
    #[test]
    fn wall_clock_resolves_to_the_boundary_at_or_before_the_target() {
        let entries = [dated(1, 10, 100), dated(2, 20, 200), dated(3, 30, 300)];

        assert_eq!(
            resolve(&entries, 200),
            WallClockResolution::Matched(entries[1]),
            "an exact instant resolves to its own commit"
        );
        assert_eq!(
            resolve(&entries, 250),
            WallClockResolution::Matched(entries[1]),
            "a target between commits resolves to the earlier boundary"
        );
        assert_eq!(
            resolve(&entries, 100),
            WallClockResolution::Matched(entries[0]),
            "the first dated instant is inclusive"
        );
    }

    /// The running max is the whole point: a commit whose instant regressed
    /// below its predecessor's cannot be selected without also selecting that
    /// predecessor, because time travel selects a PREFIX.
    #[test]
    fn wall_clock_running_max_never_selects_past_a_later_instant() {
        // Instants 100, 105, 102, 110 -> runmax 100, 105, 105, 110.
        let entries = [
            dated(1, 10, 100),
            dated(2, 20, 105),
            dated(3, 30, 102),
            dated(4, 40, 110),
        ];

        assert_eq!(
            resolve(&entries, 103),
            WallClockResolution::Matched(entries[0]),
            "V3 carries 102 <= 103 but reaching it would drag in V2 at 105"
        );
        assert_eq!(
            resolve(&entries, 104),
            WallClockResolution::Matched(entries[0]),
            "still below V2's instant"
        );
        assert_eq!(
            resolve(&entries, 105),
            WallClockResolution::Matched(entries[2]),
            "at 105 the regressed V3 becomes reachable, and is the greatest such version"
        );
        assert_eq!(
            resolve(&entries, 109),
            WallClockResolution::Matched(entries[2]),
            "V4's instant is still ahead"
        );
    }

    /// D3: past the tip raises rather than clamping to current state. With
    /// regressed instants "the tip" means the greatest instant, not the last
    /// entry's.
    #[test]
    fn wall_clock_past_the_latest_dated_instant_raises() {
        let entries = [dated(1, 10, 100), dated(2, 20, 110), dated(3, 30, 105)];

        assert_eq!(
            resolve(&entries, 111),
            WallClockResolution::AfterLatestDated
        );
        assert_eq!(
            resolve(&entries, 110),
            WallClockResolution::Matched(entries[2]),
            "the greatest instant itself is in range, and resolves to the greatest version under it"
        );
        assert_eq!(
            resolve(&entries, 106),
            WallClockResolution::Matched(entries[0]),
            "above V3's raw instant (105) but below the max: in range, and the \
             running max still pins it to V1 — past-the-tip means above the MAX"
        );
    }

    /// F3: "before the database existed" and "before the database had a clock"
    /// are different facts, and a client must be able to tell them apart.
    #[test]
    fn wall_clock_before_the_dated_range_distinguishes_an_undated_prefix() {
        let dated_only = [dated(1, 10, 100), dated(2, 20, 200)];
        assert_eq!(
            resolve(&dated_only, 99),
            WallClockResolution::BeforeDatedHistory
        );

        let with_prefix = [entry(1, 10), entry(2, 20), dated(3, 30, 100)];
        assert_eq!(
            resolve(&with_prefix, 99),
            WallClockResolution::BeforeDatedWithUndatedPrefix,
            "history IS retained here — only its wall-clock position is unknown"
        );
    }

    /// Undated commits are part of history at every in-range target: the
    /// resolved boundary is a dated commit, and the undated prefix rides along
    /// below it in version order.
    #[test]
    fn wall_clock_resolution_rides_over_an_undated_prefix() {
        let entries = [
            entry(1, 10),
            entry(2, 20),
            dated(3, 30, 100),
            dated(4, 40, 200),
        ];

        assert_eq!(
            resolve(&entries, 150),
            WallClockResolution::Matched(entries[2]),
            "resolves to the dated boundary; versions 1-2 are included below it"
        );
        assert_eq!(
            resolve(&[entry(1, 10), entry(2, 20)], 150),
            WallClockResolution::NoDatedHistory,
            "a wholly undated branch cannot answer any wall-clock question"
        );
    }

    /// #3798: recovery restores commits from their rows without an instant, so
    /// an undated entry can follow a dated one. Once the search reaches one,
    /// the target refuses, whatever dated entries follow: the undated commit's
    /// instant is unknown and the clock may have stepped back. Targets whose
    /// search stops before it still resolve.
    #[test]
    fn wall_clock_refuses_every_target_whose_search_reaches_an_undated_entry() {
        let among = WallClockResolution::AmongUndatedCommits;
        let interior = [dated(1, 10, 100), entry(2, 20), dated(3, 30, 300)];
        for (target, expected) in [
            (50, WallClockResolution::BeforeDatedHistory),
            (99, WallClockResolution::BeforeDatedHistory),
            (100, among),
            (299, among),
            (300, among),
            (301, among),
        ] {
            assert_eq!(
                resolve(&interior, target),
                expected,
                "interior, at {target}"
            );
        }

        let tail = [dated(1, 10, 100), entry(2, 20)];
        for (target, expected) in [
            (99, WallClockResolution::BeforeDatedHistory),
            (100, among),
            (101, among),
        ] {
            assert_eq!(resolve(&tail, target), expected, "tail, at {target}");
        }

        let both = [
            entry(1, 10),
            dated(2, 20, 100),
            dated(3, 30, 150),
            entry(4, 40),
            dated(5, 50, 200),
        ];
        for (target, expected) in [
            (50, WallClockResolution::BeforeDatedWithUndatedPrefix),
            (120, WallClockResolution::Matched(both[1])),
            (150, among),
            (200, among),
        ] {
            assert_eq!(
                resolve(&both, target),
                expected,
                "prefix and interior, at {target}"
            );
        }

        // The undated V2 really happened at 110, then the clock stepped back:
        // as of 105 the answer is V1, and no rule can tell V3 is not.
        let stepped_back = [dated(1, 10, 100), entry(2, 20), dated(3, 30, 101)];
        assert_eq!(resolve(&stepped_back, 105), among);

        let regressed = [
            dated(1, 10, 100),
            dated(2, 20, 105),
            entry(3, 30),
            dated(4, 40, 102),
            dated(5, 50, 110),
        ];
        for (target, expected) in [
            (103, WallClockResolution::Matched(regressed[0])),
            (106, among),
            (111, among),
        ] {
            assert_eq!(
                resolve(&regressed, target),
                expected,
                "regressed, at {target}"
            );
        }
    }

    /// Commits inside one microsecond are indistinguishable by instant, so the
    /// greatest version at or before the target wins — the same rule the
    /// temporal contract already fixes for duplicate logical timestamps
    /// (decision 6). Wall-clock time addresses BOUNDARIES, not commits.
    #[test]
    fn wall_clock_duplicate_instants_resolve_to_the_greatest_version() {
        let entries = [
            dated(1, 10, 100),
            dated(2, 20, 200),
            dated(3, 30, 200),
            dated(4, 40, 300),
        ];

        assert_eq!(
            resolve(&entries, 200),
            WallClockResolution::Matched(entries[2]),
            "V2 and V3 share instant 200; the greatest wins"
        );
        assert_eq!(
            resolve(&entries, 250),
            WallClockResolution::Matched(entries[2]),
            "and a target between the shared instant and the next commit agrees"
        );
    }

    #[test]
    fn wall_clock_resolution_on_an_empty_branch_reports_no_commits() {
        assert_eq!(resolve(&[], 100), WallClockResolution::NoCommits);
    }

    /// F1: an unproven index has NO fallback for wall-clock, because a scan
    /// cannot supply `committed_at` at all. `None` here is the caller's signal
    /// to refuse, not to scan.
    #[test]
    fn wall_clock_lookup_is_unproven_while_the_index_is_incomplete() {
        let index = RetainedCommitTimeline::new();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        index.observe_committed_at(CommitVersion::new(1), Timestamp::from_micros(100));

        assert_eq!(
            index.resolve_wall_clock(Timestamp::from_micros(100), None),
            None,
            "incomplete index cannot prove exactness"
        );

        index.seed_from_scan(&[entry(1, 10)], TimelineProvenance::OwnRows);
        assert_eq!(
            index.resolve_wall_clock(Timestamp::from_micros(100), None),
            Some(WallClockResolution::Matched(dated(1, 10, 100))),
            "seeding proves coverage and preserves the observed instant"
        );
    }

    /// The version bound applies to wall-clock resolution exactly as it does to
    /// every other lookup: a pinned view must not see past its own frontier.
    #[test]
    fn wall_clock_resolution_honors_the_version_bound() {
        let index = RetainedCommitTimeline::new();
        index.mark_complete_from_birth();
        for (version, timestamp, instant) in [(1, 10, 100), (2, 20, 200), (3, 30, 300)] {
            index.observe(
                CommitVersion::new(version),
                Timestamp::from_micros(timestamp),
            );
            index
                .observe_committed_at(CommitVersion::new(version), Timestamp::from_micros(instant));
        }

        assert_eq!(
            index.resolve_wall_clock(Timestamp::from_micros(300), None),
            Some(WallClockResolution::Matched(dated(3, 30, 300)))
        );
        assert_eq!(
            index.resolve_wall_clock(Timestamp::from_micros(300), Some(CommitVersion::new(2))),
            Some(WallClockResolution::AfterLatestDated),
            "past the bounded prefix's latest instant, so it raises rather than \
             reaching a version the view cannot see"
        );
        assert_eq!(
            index.resolve_wall_clock(Timestamp::from_micros(250), Some(CommitVersion::new(2))),
            Some(WallClockResolution::AfterLatestDated),
            "past-the-tip is relative to the BOUNDED prefix: 250 is in range \
             unbounded, but past the tip a view pinned at version 2 can see"
        );
        assert_eq!(
            index.resolve_wall_clock(Timestamp::from_micros(200), Some(CommitVersion::new(2))),
            Some(WallClockResolution::Matched(dated(2, 20, 200))),
            "the bounded prefix's own latest instant resolves normally"
        );
    }

    fn seeded(entries: &[RetainedTimelineEntry]) -> Arc<RetainedCommitTimeline> {
        let index = RetainedCommitTimeline::new();
        index.seed_from_scan(entries, TimelineProvenance::OwnRows);
        index
    }

    #[test]
    fn unseeded_index_always_falls_back() {
        let index = RetainedCommitTimeline::new();
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(10), None),
            None
        );
        assert_eq!(
            index.timestamp_for_version(CommitVersion::new(1), None),
            RetainedVersionLookup::Unproven
        );
    }

    #[test]
    fn seeded_lookup_matches_scan_semantics() {
        let index = seeded(&[entry(1, 10), entry(2, 20), entry(3, 30)]);
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(5), None),
            Some(RetainedTimelineLookup::BeforeRetainedHistory)
        );
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(20), None),
            Some(RetainedTimelineLookup::Matched(entry(2, 20)))
        );
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(25), None),
            Some(RetainedTimelineLookup::Matched(entry(2, 20)))
        );
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(31), None),
            Some(RetainedTimelineLookup::AfterLatestRetained(entry(3, 30)))
        );
    }

    #[test]
    fn version_bound_excludes_newer_entries_and_unproven_bounds() {
        let index = seeded(&[entry(1, 10), entry(2, 20), entry(3, 30)]);
        // Bounded at version 2: entry 3 is invisible.
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(30), Some(CommitVersion::new(2))),
            Some(RetainedTimelineLookup::AfterLatestRetained(entry(2, 20)))
        );
        assert_eq!(
            index.timestamp_for_version(CommitVersion::new(3), Some(CommitVersion::new(2))),
            RetainedVersionLookup::Absent
        );
        // #2853: a bound beyond the tip serves the clamped provable prefix —
        // retained history SHRINKS past the tip (shed facts are not retained),
        // it does not vanish. The query at the tip's own timestamp matches it.
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(30), Some(CommitVersion::new(9))),
            Some(RetainedTimelineLookup::Matched(entry(3, 30)))
        );
    }

    /// #2853 truth table: a view bound above the index tip (content outlived
    /// the shed timeline facts) serves the clamped prefix on every surface,
    /// and a shed version's mapping is unavailability, never proven absence.
    #[test]
    fn bound_above_tip_serves_the_clamped_prefix() {
        let index = seeded(&[entry(1, 10), entry(3, 30)]);
        let bound = Some(CommitVersion::new(9));

        assert_eq!(
            index.materialized_entries(bound),
            Some(vec![entry(1, 10), entry(3, 30)]),
            "the retained timeline is the provable prefix, not empty",
        );
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(15), bound),
            Some(RetainedTimelineLookup::Matched(entry(1, 10))),
        );
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(45), bound),
            Some(RetainedTimelineLookup::AfterLatestRetained(entry(3, 30))),
            "past the tip's timestamp stays the after-latest refusal shape",
        );
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(5), bound),
            Some(RetainedTimelineLookup::BeforeRetainedHistory),
        );

        // Version→timestamp: within the tip, Found/Absent stay proven; above
        // the tip the mapping may be legally shed — Unproven, never Absent.
        assert_eq!(
            index.timestamp_for_version(CommitVersion::new(3), bound),
            RetainedVersionLookup::Found(Timestamp::from_micros(30)),
        );
        assert_eq!(
            index.timestamp_for_version(CommitVersion::new(2), bound),
            RetainedVersionLookup::Absent,
            "a gap inside the covered prefix is proven absent",
        );
        assert_eq!(
            index.timestamp_for_version(CommitVersion::new(5), bound),
            RetainedVersionLookup::Unproven,
            "a shed version above the tip is unavailable, not absent",
        );
    }

    #[test]
    fn observation_extends_a_seeded_index_and_pairs_deduplicate() {
        let index = seeded(&[entry(1, 10)]);
        index.observe(CommitVersion::new(2), Timestamp::from_micros(20));
        index.observe(CommitVersion::new(2), Timestamp::from_micros(20));
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(20), None),
            Some(RetainedTimelineLookup::Matched(entry(2, 20)))
        );
        assert_eq!(
            index.timestamp_for_version(CommitVersion::new(2), None),
            RetainedVersionLookup::Found(Timestamp::from_micros(20))
        );
    }

    #[test]
    fn non_monotonic_timestamps_fall_back_but_version_lookup_survives() {
        let index = seeded(&[entry(1, 100)]);
        index.observe(CommitVersion::new(2), Timestamp::from_micros(50));
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(60), None),
            None
        );
        assert_eq!(
            index.timestamp_for_version(CommitVersion::new(2), None),
            RetainedVersionLookup::Found(Timestamp::from_micros(50))
        );
    }

    #[test]
    fn version_regression_and_timestamp_disagreement_poison_completeness() {
        let index = seeded(&[entry(5, 50)]);
        index.observe(CommitVersion::new(4), Timestamp::from_micros(40));
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(50), None),
            None
        );

        let index = seeded(&[entry(5, 50)]);
        index.observe(CommitVersion::new(5), Timestamp::from_micros(51));
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(50), None),
            None
        );
    }

    /// WAL replay re-applies commits a restored checkpoint already covers:
    /// exact re-observations must be no-ops, not poison.
    #[test]
    fn replay_reobservation_of_covered_commits_keeps_completeness() {
        let index = seeded(&[entry(1, 10), entry(2, 20), entry(3, 30)]);
        index.observe(CommitVersion::new(1), Timestamp::from_micros(10));
        index.observe(CommitVersion::new(3), Timestamp::from_micros(30));
        index.observe(CommitVersion::new(4), Timestamp::from_micros(40));
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(40), None),
            Some(RetainedTimelineLookup::Matched(entry(4, 40)))
        );
        // A non-matching historical observation still poisons.
        index.observe(CommitVersion::new(2), Timestamp::from_micros(99));
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(40), None),
            None
        );
    }

    #[test]
    fn seed_merges_scan_with_newer_observations() {
        let index = RetainedCommitTimeline::new();
        index.observe(CommitVersion::new(3), Timestamp::from_micros(30));
        index.seed_from_scan(&[entry(1, 10), entry(2, 20)], TimelineProvenance::OwnRows);
        assert_eq!(
            index.lookup_at_or_before(Timestamp::from_micros(30), None),
            Some(RetainedTimelineLookup::Matched(entry(3, 30)))
        );
    }
}
