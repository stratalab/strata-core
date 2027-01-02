# Storage Recovery Contract

Status: accepted. Decisions D1 to D3 were settled on 2026-11-29. This is Phase B
of the recovery-contract program (#3808). It states what durable recovery must
restore, from which source, and with what guarantee. Phase C fixes the ledger
against it, one issue per PR.

## Purpose

Recovery bugs kept arriving one at a time: #3766, #3790, #3792, #3793, #3795,
#3797, #3798, #3803 and #3809. Each fix exposed a neighbour. The whole-DB
simulation's recovery probes (#3810) show they come from three root mechanisms,
not nine independent defects. This document names those mechanisms, states the
contract each artifact must meet, and records the decisions that the fixes
depend on.

Scope: durable local mode. Cache mode has no recovery.

## Terms

- **Surviving row.** A data row that recovery restores, from a table, the
  checkpoint snapshot or the WAL.
- **Lineage.** The history a reopen continues. A lossy crash may shed
  unsynced acks, and their versions and timestamps leave the lineage (MVCC-003,
  MVCC-007).
- **Proven / unproven.** A derived fact is proven when its sources provably
  cover everything it claims. Otherwise it is unproven, and reads that need it
  refuse or fall back. They never answer from it.
- **Recovery-dependent child.** A fork child whose recovered rows depend on
  another branch's recovered state rather than on its own durable artifacts.
  Since #3918 no fork copies rows and nothing rebuilds a child from its
  source; the one child that still depends on its source at an open is one a
  crash left without a manifest, which the open reattaches to its source's
  tables and then publishes (COW-005).

## Principles

- **R1. Rows are authoritative.** Every derived fact (timeline, coverage,
  clocks) is either rebuilt from surviving rows and catalog facts, or recorded
  as unproven. A derived fact may never contradict the rows (DUR-011).
- **R2. Completeness is proven, never assumed.** An index or coverage fact may
  claim completeness only when its sources cover every surviving row it speaks
  for. An empty scan of a source that no longer holds the facts proves nothing.
- **R3. A branch recovers from its own durable artifacts.** No branch's
  recovered rows or floor may depend on another branch's recovered state.
  Inheritance is recorded durably at fork: a child that references its
  source's tables records them in its own manifest (#3475, #3913), a
  materialized child holds its rows in its own tables, and an empty child
  inherits nothing. The exception was an eager
  child whose copy was not yet durable, which the open rebuilt from its source
  (#3822); #3918 deleted the copies and the rebuild.
- **R4. Destructive operations are durable.** What a delete or a prune removed
  stays removed across every recovery path: WAL replay, checkpoint install,
  table manifests and timeline groups. Clear failed this (M3),
  and D3 removed it (#3793).
- **R5. Clocks resume above the lineage.** Versions resume above every surviving
  durable reference (MVCC-008); commit timestamps above every surviving row
  (MVCC-007, #3803). A retained-history floor only bounds reads, so the next
  commit may take the floor version itself, and its timestamp may equal the
  floor's (#3806).
- **R6. Floors never move down within a lineage.** A retained-history floor,
  once durable, is restored, inherited and compacted without being lowered.
  Only a lossy crash that sheds the floor's own publish may lower it.
- **R7. Fail closed on contradiction; degrade on loss.** Contradictory durable
  facts fail the open. Missing facts degrade, with a typed fault and health
  class (`lifecycle/health.rs`).

## Artifact contract

| Artifact | Durable source of truth | Recovered how today | Contract | Gaps |
|---|---|---|---|---|
| Data rows | Tables (manifests), checkpoint snapshot, WAL tail | Manifest install, snapshot install, replay; rows pruned since the checkpoint stay dropped (#3800) | R1, R4 | Fixed: #3793 and #3809 (D3), #3800, #3824 (the fork rebuild that re-added a copied child's pruned versions is gone, #3918), #3951 (a failed fork that cannot remove its child's manifest deletes the child instead of keeping it live). Open: #3946 (a fork whose undo cannot finish leaves a live child the engine does not know; a child recovered from a manifest never made durable becomes a checkpointed base) |
| Version clock | Rows, WAL, checkpoint, catalog anchors, floors | Max of four terms; the restored-state term is raised to one below each branch's floor (MVCC-008) | R5 | Fixed: #3806 |
| Timestamp clock | Rows, WAL, checkpoint, timestamp floors | Max of three terms; the restored-state term counts each branch's timestamp floor (MVCC-007) | R5 | Fixed: #3807, #3806 |
| Retained timeline | Derived from rows. Checkpoint groups (timeline segments) and replayed WAL stamps add `committed_at` | Groups, replay observation, own rows for parentless branches (#3798), parent chain for fork children, or their own and inherited rows when no chain covers them (#3790) | R1, R2 | #3766, #3790. Not repaired: a group an older binary saved without commits a flushed table holds (#3814, #3876) |
| Floor and timestamp coverage | Table-manifest retained-history extension | Manifest install; inherited at fork. The next commit after a reopen lands at or above every floor (#3806) | R3, R5, R6 | Fixed: #3795, #3801, #3806. Not repaired, and moot for new databases since no fork copies (#3918): a child a database written before #3794 holds whose copy became durable without its floor (#3874) |
| Fork inheritance | The child's manifest (inherited layers); no fork copies rows (#3918) | Manifest, required at the fork (#3475); a child a crash in the fork left without one is reattached to its source's tables, and one a checkpoint recorded as a durable base is a missing base (R2). A layer-less child (every layer materialized, or a copy an older database holds) recovers from its own tables | R3 | Fixed: #3795, #3809, #3835, #3918 |
| Clear | Removed by D3 (#3793) | None | R4 | None |
| Flush watermark | Database manifest `flushed_through_commit_id` | Bounds `replay_start`; validated against coverage at publish and at open, which a version below the floor needs no row for (#3804, #3829) | R1, R2 | Fixed: #3804, #3829 |
| Table objects | Manifests and the release ledger | Mark, sweep, purge. A manifest recovery skips as dead is removed at the delete, by a publish in flight at the delete (#3837), and at every open, so the mark stops counting its tables as live (#3834) | R4 | Fixed: #3834, #3805, #3835, #3837 |

## The three root mechanisms

### M1. Completeness claimed without proof (R2)

At recovery, `ensure_branch_timeline_complete` seeds an incomplete index from a
scan of the legacy timeline-row space (`lifecycle/recovery.rs`). Since W3.1c no
commit writes those rows, so the scan finds nothing and still marks the index
complete. Commits that live only in tables, with no checkpoint group and below
`replay_start`, then drop off a timeline that claims to be whole:
- An at-timestamp read answers from the commit before the gap: a stale value
  (#3798).
- An exact version is refused, or the timeline reads as empty (#3798's product
  route, seed 93).

Fixed by #3798 (DUR-020):
- After WAL replay each parentless branch completes from its own rows above
  its checkpoint group's watermark.
- Each fork child then seeds from its parent and fills from its own rows,
  before its own children seed from it.
- A child whose inherited layers reach past its parent's recovered history
  is not seeded from the parent.
- The index records which source proved it (`TimelineProvenance`).

Not repaired: a group saved by a binary without the fix (#3814). The fill
trusts a group to hold every commit of its branch at or below its watermark.
An older binary's reopen could mark a timeline complete without commits a
flushed table held, and its next checkpoint saved that timeline as a group
whose watermark sits at or above them. A clean close always checkpoints.
Those commits stay off the timeline:
- An exact read at one of them is refused.
- A read by time inside their window answers from the commit before them.

The rows are intact, and so are reads at the latest version and reads after
the window. Nothing on disk records which binary wrote a group, so recovery
cannot tell such a group from a correct one:
- Filling from every own row at each open would read the whole database at
  every open.
- Checking each table's commit range against the group misses the gap once
  compaction merges the table that held the missing commits.

A checkpoint marker saying its groups are complete needs a format change
(#3876).

A fork child completed from its own rows, while its history is inherited, is
the same defect on a child (#3766).

Fixed by #3766 (DUR-020):
- The provenance also says whether a fork child's index holds the history it
  inherited. Only a parent chain whose index proves its own history grants it.
  A rebuild from the child's own rows, or a completion recovery could not
  check, is `UnverifiedFork`.
- Recovery checks every fork child against its parent once the parent is
  final, including one its checkpoint group completed, and takes in the
  inherited history the group lacked.
- A miss before such a child's timeline keeps the retryable retention refusal
  instead of naming its first commit.

Fixed by #3790 (DUR-020): a fork child no parent chain covers (a deleted
parent, an unproven parent, or a chain the coverage guard refuses) completes
from all its rows, its own and those its inherited layers serve up to each
layer's fork version. So does the read-time rebuild. Those rows hold the
child's whole history, so its pre-fork reads answer. The cost is reading the
child's inherited tables at every open until it materializes (#3816).

### M2. Eager fork children had no durable state of their own (R3) — resolved by #3918

A copy-on-write child's inherited layers and floor ride its own table manifest,
published at fork. Until #3918 an eager child got its rows as a copy instead. A
fork was eager when its chain could not be used: a table the chain named was
not durably cataloged, no table the source owned or inherited started at or
below the fork version, or the chain exceeded the depth limit or broke the
shape rules. #3913 made a fork of a fork reference its source's chain, #3475
flushed the source first, and #3917 materialized it until the chain fit, so by
#3918 no product fork was eager.

Before #3795, an eager child's copy was a table that was not in the WAL, not in
the durable catalog, and not in any manifest. So every open re-derived it from
the source's recovered state (`rebuild_fork_snapshot_rows`). Three defects
followed:
- The child's floor was not re-inherited, so it read as `None` after a reopen
  (#3795, `pin_3795_*`).
- Rows the source had since pruned were gone from the rebuild, and the child's
  history omitted them silently (#3795, seed 116).
- A source cleared since the fork left nothing to rebuild, so the child lost
  its inherited rows (#3809, `pin_3809_*`). Delete refused this case
  (`require_no_recovery_dependent_children`); clear did not check it, and D3
  removed clear (#3793).

#3795 (D1) wrote an eager fork's copied rows as durable tables at the fork and
published the child's manifest, which carried its inherited floor. An eager
fork whose tables could not be written (over the generated-artifact budget)
kept its rows in memory and was rebuilt at every open, as were children forked
before #3795. #3822 closed the two gaps a rebuilt child had: its source did not
prune while the copy was volatile, and a child that recovered no floor took its
source's. A child whose copy became durable without its floor (forked before
#3794, or flushed under an older binary) was never repaired (#3874).

Resolved by #3918: no fork copies rows. A fork refuses a source with unflushed
rows at or below the fork version, or a chain that does not fit, instead of
copying; a product fork flushes its source (#3475) and materializes it to fit
(#3917) first, so it never reaches either refusal. The open-time rebuild, its
floor repair (#3822, #3873, #3875), the prune gate that protected rebuilt
copies (#3822), the delete refusal (`require_no_recovery_dependent_children`,
DUR-008's old subject) and the fork tables went with the copies.

A database written before #3918 keeps what is durable, and nothing recovery
used to rebuild:
- a child whose copy was in durable tables opens as an ordinary branch with its
  own tables;
- a copy held only in memory is not rebuilt, so that child opens with only its
  own commits;
- a child a crash in a 1.2.8 fork left without a manifest is reattached only
  when its source's rows at or below the fork version are all in tables. A
  1.2.8 fork did not flush its source, so a source whose WAL replay brings such
  rows back declines the reattach, and the child opens with only its own
  commits.

### M3. Clear is not durable (R4)

Clear swaps in an empty in-memory state and bumps the catalog's
`state_revision`. It writes no WAL record, no manifest change and no fence, and
recovery never reads `state_revision`. Every recovery path then brings the
pre-clear branch back: WAL records, checkpoint rows, table manifests and
timeline groups (#3793, `pin_3793_*`). One trajectory fails the reopen outright
on the flush watermark.

Fixed by #3793 (D3): `BranchAction::Clear` and every layer under it are
removed, along with the simulation's clear grammar and its two pins. Nothing
outside `crates/storage` issued it. An absence guard
(`crates/storage/tests/branch_clear_absence.rs`) keeps it out until a clear
comes back with a durable design that every recovery path respects (R4).

## Decisions

### D1. How do eager fork children become durable?

**Decided: A.**

- **A: publish at fork.** Seal the materialized rows into a
  durable table and publish the child's manifest at fork, as copy-on-write
  already does, with the inherited floor in its retained-history extension.
  The child then recovers from its own artifacts (R3), which closes M2.
  The rebuild and the dependent-child refusal shrink to the crash window
  between the catalog publish and the manifest publish. Cost: one
  table write of the fork-visible rows per eager fork. The fork already copies
  those rows into memory.
- B: copy-on-write over sources with inherited layers (layer chains). This
  removes most eager forks, but it is a larger change to COW-001..006 and the
  inherited-layer limits. B was later adopted on top of A, for a fork of a fork
  whose chain fits the depth limit and names only durable tables (#3915,
  #3913). Since #3475 a fork flushes its source first and references its
  tables, and since #3917 a fork past the depth limit or of a chain that
  breaks a shape rule materializes its source until the chain fits. #3918
  deleted the copy, so B replaced A outright.
- C: keep re-derivation and patch each gap: re-inherit the floor at recovery,
  and make the source's clear and prune respect eager dependents. The second
  part couples a source's retention to its children's fork points.

#3822 added both halves of C for the children A left volatile, and #3918
removed them with the copies (M2).

### D2. How does the timeline prove completeness?

**Decided: A.**

- **A: provenance, with rows as the fallback.** An index records
  how it became complete: from birth, from a checkpoint group, from the parent
  chain, or from its own rows. It may claim complete only from sources that
  cover the branch's surviving rows: own rows, plus inherited layers capped at
  each fork version. Anything else stays unproven, and reads resolve from rows
  (the timeline index's scan fallback, inherited layers included). This
  closes M1 with no format change. Commits recovered only from rows have no
  `committed_at`, so a wall-clock lookup on them refuses; that is honest, and
  it is the price. Because a clock can step back, nothing bounds
  such a commit's instant. So any wall-clock read whose search reaches it
  refuses, including reads at instants after later commits; only instants
  before it resolve (DUR-020).
- B: write timeline segments at every flush as well as at checkpoint. The index
  is then always covered, at the cost of a flush-path write and a larger change
  to the checkpoint-only segment lifecycle.

### D3. What is clear?

**Decided: A.**

- **A: remove it.** Nothing outside `crates/storage` issues
  `BranchAction::Clear`. Deleting the operation closes M3, #3793 and #3809 by
  deletion, in line with this repo's rule of deletion over documentation.
- B: clear is delete plus recreate under a new generation, so the existing
  generation fence (`record_predates_current_generation`) covers every recovery
  path.
- C: a durable clear fence in the catalog. This is a format change, so it would
  wait for a format batch.

## Rules that need no decision

- **Floors (R6).** Compaction install takes the max of the current and the
  proof floor (#3801, done: install keeps the live floor and coverage when the
  proof's floor is lower, by the rule the background publish already used). A
  pruning publish can record a floor above history the WAL has not synced:
  the compaction takes its floor from the in-memory clock, and under
  `Standard` nothing syncs the WAL before its manifest publishes. A power loss
  can then shed every commit at or above a durable floor. DUR-004 tolerates
  this dependency. Recovery raises the version clock to at least one below
  each restored floor, and the timestamp clock to at least each floor's
  timestamp (MVCC-007, MVCC-008; #3806, done). Every later commit then lands at
  or above every floor. One below rather than at: a commit can then fill the
  floor version, which the flush-watermark proof needs a row at (DUR-021).
  Catalog anchors are folded the same way, except that the version clock
  resumes strictly above an anchor (#2850). That needs no fsync under the lock,
  and it repairs a database that already holds such a floor.
  The flush-watermark coverage check at open needs no row for a version below
  the floor, in both its release range check and its debug per-version check
  (#3804, done). The cost: below the floor the check no longer notices a table
  missing from the manifest, which used to fail the open. The durable state
  does not record which versions a prune removed, so telling a prune from a
  loss there needs a format change. A lost snapshot leaves the floor out. The
  flush-watermark publish proof applies the same rule (#3829, done). Before
  the fix, a prune of flushed versions above the watermark stopped the
  watermark until the next checkpoint, so WAL piled up. The proof exempts only
  below the lower of the live floor and its own manifest's floor, never more
  than the open will (DUR-021). The live floor can run ahead of the manifest's
  when a compaction's manifest publish fails or defers, and a deleted branch's
  version below it has no row.
- **Replay versus pruning (R4).** A replayed commit whose rows are all absent
  and below both floors, each with a surviving newer version, settles as
  already applied. That extends #3797's `Partial` rule to `Absent` (#3800,
  done). The checkpoint delta is the other route back for pruned rows, and its
  install drops a row under the same rule against the manifest-recovered
  state.
- **Clocks (R5).** Already met (#3807).
- **Reclaim (R4).** A deleted branch's tables are reclaimed (#3834, done).
  Recovery already skipped a Deleted branch's manifest, but the reclaim mark
  counted every manifest on disk as live, so the tables were never freed and
  the audit could not see them. Now the manifests on disk are the ones recovery
  honours:
  - the delete removes the branch's table manifest once the tombstone is
    durable;
  - a background publish for the branch in flight at the delete holds the
    branch's publish slot, so the delete leaves the manifest to it. The
    manifest carries the generation it was built for, and once that generation
    is no longer live the publish's record removes it instead of confirming it,
    once the delete's tombstone is durable (#3837);
  - every open removes the manifests recovery skipped as dead, after a durable
    re-publish of the branch catalog. Those are a Deleted branch's, and a
    re-created branch's predecessor's (#2830).

  The seeded branch's manifest stays, because recovery reads it whatever the
  branch's status. A branch deleted just before a clean close leaves none of
  its table objects unless something defers that, and each such case is
  recorded or temporary:
  - a held reader or the close's reclaim budget, either of which records a
    deferral;
  - a manifest the in-flight publish's record could not remove (its persist
    ended uncertain). The next open removes it. A clean close joins its
    workers, so no publish lands after it (DUR-022, #3869).

  That settles #3805.

  A live branch names whatever it shares with the deleted one in its own
  manifest (inherited layers), so the removal frees nothing a live branch can
  recover. A copy-on-write child's fork-time manifest publish is required
  (#3475): a failed one fails the fork, which undoes itself, so no live child
  holds layers that no manifest records, and the source's delete no longer
  publishes one for it (#3835's fix, now removed).

## Recovery order

The code's order (`LifecycleRecoveryRuntime::recover`, then
`prepare_catalog_and_replay`):
1. Assembly: database manifest, WAL-chain check, segment inventory.
2. Seeded branch: checkpoint install and timeline seed, quarantine, table
   manifest, flush-watermark validation, orphan check, `replay_start`, WAL
   fence scan and tail repair, health, then the checkpoint-and-manifest
   combine with a timeline re-seed.
3. Catalog replay, pending releases, then the non-seeded branches' manifests,
   orphans, checkpoint rows, combine and timeline groups.
4. WAL replay, ending with clock restoration.
5. Fork reattach: a child the branch catalog names with no manifest gets its
   layers again from its source's recovered tables (#3475). Then timeline
   completion:
   parentless branches from their own rows (M1's site, #3798), then fork
   children from their parents and their own rows.
6. Coverage re-establishment, then format upgrade.
7. The reattach publish, once the runtime is assembled and before any
   maintenance is queued: the branch catalog durably, then each reattached
   child's manifest. The reattach rests on a catalog that may not be durable,
   and a manifest published over one that then reverts would name a branch the
   catalog does not. A failed publish of either fails the open.

ARCH-004's statement of the order diverges from this. Only the seeded branch's
manifest precedes flush-watermark validation, the combines precede replay, and
clocks are restored before the fork reattach, which adds no row. ARCH-004 in
the invariant catalog now states this order.

## Documents this supersedes

- `commit-timeline-substrate.md` describes timeline rows written by every
  commit, and timeline validation at recovery. Neither exists: the timeline is
  derived (DUR-013), segments are written only at checkpoint, and no recovery
  step validates entries. That document is marked superseded by this one.
- `l8-lifecycle-recovery-maintenance.md`'s Recovery Sequence predates the
  current order and omits the fork reattach, timeline completion and coverage
  steps. It now points here.

## Phase C slices

In order of risk to users:

1. **D2-A**, timeline provenance: #3798, then #3766 and #3790.
2. **D1-A**, publish eager children at fork: #3795.
3. **D3-A**, remove clear: closes #3793 and #3809. That slice also removes the
   simulation's clear grammar (`with_clears`) and the two clear pins, instead of
   promoting them.
4. The floor and replay rules: #3801, #3800, #3804, #3829, and #3806 (it reproduced).
5. #3805, close-time reclaim. Its direct test found #3834 (done).

Each slice promotes its issue's pin in
`testkit/simulation/whole_db/recovery_pins.rs`, and adds or amends an invariant
catalog entry for the rule it establishes.
