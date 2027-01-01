# Deterministic simulation (DST) — seed corpus and replay contract

The `simulation` module is the whole-runtime deterministic simulation harness
(TCP4.11): one seed derives the workload, the branch/fork/delete grammar, the
maintenance cadence, clock advancement, the fault schedule, and the crash
points. Every trajectory is a pure function of its seed, so **any failure
reproduces from seed + commit** — a nightly finding is a local repro, never a
flake.

## Lanes

| Lane | Entry | Integration target | Grammar |
|---|---|---|---|
| Clean interleaving | `run_simulation_harness` | `tests/simulation_smoke.rs` | KV commits × maintenance cadence × clock advancement, single branch |
| Fault/crash | `run_fault_simulation_harness` | `tests/simulation_faults.rs` | One backend-op fault case + one power-loss crash case per seed over a seeded interleaving |
| Whole-DB | `run_whole_db_harness` | `tests/simulation_whole_db.rs` | Multi-branch (fork current/at-version, delete, delete-recreate), multi-epoch crash → recover → continue, temporal probes; canonical shape 3 epochs × 24 steps |

All three run on the same substrate: `DeterministicInline` maintenance (inline
executor on the real `Background` logic), the manual maintenance clock, one
`SplitMix64` entropy source with XOR-salted streams, and the write-ordering
watchdog stacked over the fault/reordering backends as a continuous oracle.

## The replay contract

A sweep failure names its seed and prints its one-line repro. For the whole-DB
lane:

```text
STRATA_SIM_SEED=<n> cargo test -p strata-storage --features fault-injection \
    --test simulation_whole_db -- replay_single_seed --ignored --nocapture
```

Replay is bit-exact only at the shape the failure ran at. The canonical shape
(3 epochs × 24 steps) is the default; the nightly soak's DEEP pass runs a
larger shape via `STRATA_SIM_EPOCHS` / `STRATA_SIM_STEPS_PER_EPOCH`
(TCP4.11c), and a failure at a non-canonical shape prints those knobs as part
of its repro line — paste the whole line, shape prefix included. The same
seed at the same shape produces
the same action stream, the same commit versions AND timestamps
(`ApiTimestampSource` is a +1µs counter — no wall clock anywhere on the
committed path), the same content-derived identities, and the same crash
materializations. `same_seed_replays_bit_exact` (clean lane),
`fault_case_replays_bit_exact` / `crash_case_replays_bit_exact` (fault lane),
and the whole-DB twin pin this guarantee in CI.

### What is determinized

Workload, branch grammar, fault schedule, crash points, maintenance
scheduling and its clock, logical commit versions, commit timestamps, object
identities, directory listings (sorted).

### What is not (by design)

- OS thread scheduling under the default `Background` (threaded) executor —
  loom owns small interleavings (`crates/storage/src/sync.rs` seam); the DST
  runs maintenance inline instead.
- The WAL coalescing staleness window (`pending_since: Instant`) — affects
  flush *grouping*, never content; the bit-exact twins pass despite it. If a
  twin ever trips on it, de-wall-clock it then.

The environment guard (`assert_deterministic_environment`) refuses to run
under behavior-changing env knobs (`STRATA_SUBCOMPACTIONS`,
`STRATA_COMPACTION_LANES`, `STRATA_ADMISSION` at non-defaults) instead of
diverging silently.

## CI tiers

- **Per-PR**: the harness unit tests (exact-constant sweep pins, bit-exact
  twins, sabotage twins, gate-7 pins) ride the workspace suite; the
  integration smoke tests run wherever `--features fault-injection` lanes
  run.
- **Nightly** (`storage-soak-lanes`): deep multi-seed soaks via the
  `#[ignore]` tests; `STRATA_STORAGE_FAULT_CASES` scales depth. The whole-DB
  soak line is **LIVE** — the #2828 and #2859 trackers both closed at zero
  (2026-07-30/31), the deepened sweep is clean (canonical 0–1999: 0 failures;
  deep 0–399: 0), and the full whole-DB soak runs nightly in the
  deterministic-simulation step.

## Whole-DB seed corpus (canonical shape: 3 epochs × 24 steps)

Recorded so grammar changes are caught deliberately (a grammar change shifts
every constant below — re-pin consciously, and re-validate that the named
seeds still exercise what they are named for).

| Seed | Why it is named | Recorded trajectory |
|---|---|---|
| 0 | Action-histogram pin (kills grammar/label mutants replay twins cannot see) | advance_clock 14, commit 34, delete_branch 4, drain 3, enqueue_checkpoint 4, enqueue_flush 3, fork_at_version 4, fork_current 1, recreate_branch 5; facts: deletes 1, forks 3, recreates 0, deletes_refused 0, forks_unavailable 1, temporal_probes_unavailable 5 |
| 2 | The #2820 → #2823 discovery trajectory (fork + delete-parent + crash; then replay-redundant fork sources). Both fixed; the seed now completes end-to-end and is pinned as `replay_redundant_fork_sources_recover_cleanly` | 3 epochs × 24 steps, completes clean |
| 4, 5 | Distinct-constant facts pins (seed 4: deletes 2, recreates 1; seed 5: deletes 0) — distinct values across configs keep constant-mutants from coinciding with any single pin | see `facts_accessors_report_distinct_pinned_values` |
| 10 | #2827 promoted contract: the `SplitRename` model illegally dropped a completed fork-object publish (the production publish discipline dir-fsyncs every file birth); with the model corrected the trajectory completes — `fork_object_publishes_survive_power_loss_models` | completes clean |
| 11 | Bit-exact replay twin | identical facts across two runs |
| 28 | #2826 gate-7 pin: cross-generation resurrection — `Always` durability, two clean drops, deleted gen-1 `pool-b0`'s commit (o1 @ v10) resurrects into the gen-2 re-fork seeded from `default` ≤ v9; live oracle green, recovery diverges | fails at epoch 2 reopen until fixed (`pin_2826_*`) |
| 258 | Was the DUR-008 refusal seed (seed 6 until #3913): a fork-source delete that was refused. Since #3475 a fork flushes its source and its child references the source's tables, so the delete lands while the child lives (deletes 4, deletes_refused 0, fork-source deletes under a live child 2) and recovery survives — `fork_source_deletion_is_legal_and_recovery_survives` | 3 epochs, completes clean |

The first deepened sweep (seeds 0–199, 2026-07-27) failed 66 seeds across
seven signature families — #2826 (41 seeds, dominant), #2827 (4), and five
families tracked on #2828. Every failing seed reproduced via the replay
contract above, and **all were fixed**: the #2828 tracker (ten fixes) and the
#2859 successor tracker (four fixes) both closed at zero (2026-07-30/31), taking
the deepened sweep to 0 failures (canonical 0–1999 and deep 0–399). **The Phase 4
DST exit gate is CLOSED**; the whole-DB soak now runs nightly born-green.

Fault-lane named seeds: 5 (crash perturbation pin — re-seeded from 3 when
the #2827 model correction made `SplitRename` damage-free), 155 (the
delta-checkpoint missing-manifest-base contract, now planted as explicit
artifact damage on the same trajectory rather than fabricated by the model).
Grammar changes can silently VACUATE a pinned seed — every pin asserts its
own perturbation/non-vacuity fact, never just "passes".

## Adding to the corpus

1. New grammar arm → re-pin the exact-constant sweeps (`mod.rs` unit tests)
   and the seed-0 histogram, and re-verify each named seed still exercises
   its named behavior (assert the fact, not the pass).
2. New oracle → add its sabotage twin (a planted violation must redden it).
3. New finding → pin `pin_<issue>_*` asserting the CURRENT broken behavior +
   a loud shrink-only sweep allowance; the fix PR promotes the pin to a
   permanent contract and removes the allowance (precedent: #2820 → #2824,
   #2823 → #2825).

## Recovery probes and profiles (recovery-contract program, Phase A)

A `SimProfile` picks the grammar and the oracles. `CLASSIC` is the corpus
above, byte-identical to before. The probe profiles add recovery probes. They
draw on their own rng stream, so a seed's action stream is unchanged, but
their reads can seed a branch's retained-timeline index as any read does, so
a finding reproduces under its own profile only. The probes check:
timestamp reads at, after, before and past a commit; exact versions on and
off the timeline, and refusal below the published floor; key history; floor
monotonicity; reopen health; and commit-timestamp monotonicity. `pruning(w)` adds pruning compactions under a
retention window, and `with_system_branch()` keeps a second branch always
live (the engine's shape).

A probe mismatch is a finding, not an abort: the trajectory continues, and
the finding's signature names the probe, the branch's origin and the refusal
code. `whole_db/recovery_pins.rs` holds:
- the ignored sweep (`recovery_smoke_sweep`, knobs `STRATA_SMOKE_*`;
  `STRATA_SIM_TRACE` prints every action). By default it is a bug hunt that
  only prints. With `STRATA_SMOKE_GATE` set it is the nightly gate (#3857,
  `storage-soak-lanes` in `nightly.yml`). The gate fails on any finding class
  or aborted trajectory not on `KNOWN_GAPS`, or a profile whose probes never
  passed. A known gap names a profile, a finding class or a typed abort class
  (`SimAbort`; a panic is never one) and its open issue. It holds the
  trajectory of a gate-7 pin, so the fix that flips the pin also removes the
  entry. A failure prints the command that replays its first seed;
- two clean-seed controls;
- one `pin_<issue>_*` per open recovery issue, asserting its signature class
  at one seed.

## The durable-name audit (#3856)

The footprint audit asks the runtime, and the runtime counts unreferenced
table objects through the reclaim mark. When the mark keeps an object it
should not, the footprint agrees: #3834 left every deleted branch's manifest
on disk, and the footprint read zero. `whole_db/name_audit.rs` reads the
store directory itself, decodes the branch catalog and every table manifest,
and never calls the mark. After every step, every reopen and every clean
close it checks the NAME rules of `docs/audit/ENGINE_INVARIANTS.md`:
- no table manifest remains for a branch the catalog marks deleted (NAME-006);
- every table object a live manifest names, owned or inherited, is on disk at
  the size the manifest records (NAME-001, the loss side);
- after a clean close with nothing deferred, every table object on disk is
  named by a live manifest (the leak side).

The adoption tripwire (`lifecycle::adoption_tripwire`) rides with it. The
simulator arms it on its own thread; each adoption by
`publish_or_load_existing` then reads the object back, and an adopted object
whose bytes differ from the ones built aborts the trajectory. A failure is
`SimAbort::NameAudit`. The sabotage twins plant #3834 and missing, resized and
leaked objects; the #3834 twin also shows the footprint audit missing it.

**Held sweeps.** The inline scheduler sweeps in one lock hold, so under the
classic profiles no action ever meets a name the sweep has staged. With
`SimProfile::with_held_sweeps` the simulator drives the background sweep's
three phases through a runtime seam (`api/runtime/held_sweep.rs`), one action
at a time: `hold_sweep` runs the mark, which stages its names; the first
`advance_sweep` runs the quarantine publishes and source deletes; the second
runs the fold-back, which forgets the names. A sweep is also held after every
acknowledged delete, so the dead generation's tables are staged before
anything re-creates the id, and `fork_retry` forks, deletes the child and
forks into the same id again, as the engine's rollback of a failed fork does
(#3845). While a sweep is held the audit also checks NAME-002: no live
manifest names a staged object. A clean close first runs the held sweep to its
fold-back; a crash drops it mid-phase. The new arms come after every other
arm, so the classic and recovery streams draw as before. The recovery smoke
sweep carries two held profiles (`classic+probes+held`, `pruning+held`).

## 4.12 — elle history checking

**4.12a (landed): single-session lineage/temporal histories** — `history.rs`.
The whole-DB harness above checks point-in-time oracles against `ExpectedState`;
it never records what a client *observed*. `history.rs` adds the elle model: a
traceability-co-designed workload (every write *appends* a unique
`branch:key:seq` token, so a fork child's value must literally begin with the
source's value at the fork version — lineage transitivity becomes a byte prefix
check) records an ordered `History`, then `check_history` reconstructs each
read's expected value from the recorded writes/forks *alone* — a second,
independent oracle — plus a version-monotonicity secondary oracle. It catches
the #2521 dropped-inheritance shape (checker sabotage twin) and the #2522
pre-fork at-version boundary; per-PR sweep rides the workspace lib tests, the
`lineage_history_soak` `#[ignore]` test is the nightly tier
(`STRATA_LINEAGE_SEEDS`). Fork-current only, no faults/pruning — history stays
fully retained so at-version reads are exact.

**4.12b (landed subset; full Adya SSG + faulted/pruned trajectories are
headroom): concurrent isolation histories** — the concurrent read-atomicity
leg landed (`api/tests/concurrent_history.rs` + nightly `concurrent_history_soak`):
single-snapshot multi-key reads judged offline for fractured/torn/phantom reads
(the #2682 class). Still headroom: full Adya-style SSG cycle inference and
faulted/pruned trajectories, seeded from the `stress_random` multi-session workload. `ExpectedState`
(`candidate_watermarks`/`mutations_at`) and the whole-DB per-run facts remain
the substrate a concurrent checker will consume.
