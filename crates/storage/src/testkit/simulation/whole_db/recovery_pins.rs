//! Recovery-probe tests for the whole-DB simulation: the smoke sweep that
//! hunts recovery bugs, clean-seed controls, and one gate-7 pin per open
//! recovery issue (recovery-contract program, Phase A).
//!
//! A pin asserts its issue's CURRENT broken behaviour at one seed. It checks
//! a finding's signature class (probe, outcome, branch origin, refusal code
//! and edge; never the reason text), or the typed class an aborted trajectory
//! reports (`SimAbort`). The issue's fix flips its pin, and the fix PR
//! promotes it to a contract: the class is gone.
//!
//! Under `STRATA_SMOKE_GATE` the sweep is the nightly gate (#3857): a finding
//! class or an abort not on [`KNOWN_GAPS`], or a profile whose probes never
//! passed, fails it.

use std::collections::{BTreeMap, BTreeSet};

use super::name_audit::NameAuditFinding;
use super::{
    run_whole_db_sim_classified, run_whole_db_sim_with, SimAbort, SimProfile, WholeDbFacts,
};
use crate::testkit::TestkitError;

/// The probe profiles, by name: the sweep runs every one, and pins name theirs.
const PROFILES: [(&str, SimProfile); 6] = [
    ("classic+probes", SimProfile::CLASSIC.with_probes()),
    (
        "classic+probes+system",
        SimProfile::CLASSIC.with_probes().with_system_branch(),
    ),
    ("pruning", SimProfile::pruning(2)),
    (
        "pruning+system",
        SimProfile::pruning(2).with_system_branch(),
    ),
    // #3856: sweeps held between their phases while other actions run.
    (
        "classic+probes+held",
        SimProfile::CLASSIC.with_probes().with_held_sweeps(),
    ),
    ("pruning+held", SimProfile::pruning(2).with_held_sweeps()),
];

fn profile(name: &str) -> SimProfile {
    let Some((_, profile)) = PROFILES.iter().find(|(candidate, _)| *candidate == name) else {
        panic!("no probe profile named {name}");
    };
    *profile
}

/// A sweep knob from the environment: unset gives `default`, and a value that
/// does not parse fails loudly rather than falling back.
fn env_knob<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(raw) => raw
            .parse()
            .unwrap_or_else(|_| panic!("{name}={raw} does not parse")),
        Err(_) => default,
    }
}

/// One trajectory at the canonical shape (3 epochs of 24 steps).
fn run(name: &str, seed: u64) -> Result<WholeDbFacts, TestkitError> {
    let dir = tempfile::tempdir().expect("tmp");
    run_whole_db_sim_with(dir.path(), seed, 3, 24, profile(name))
}

/// A finding signature's class: the signature without the refusal's reason
/// text and without a trailing tag.
fn class(signature: &str) -> &str {
    let untagged = signature.split(" ~").next().unwrap_or(signature);
    untagged.split('(').next().unwrap_or(untagged)
}

fn classes(facts: &WholeDbFacts) -> BTreeSet<String> {
    facts
        .findings()
        .iter()
        .map(|finding| class(&finding.signature).to_owned())
        .collect()
}

/// What a known gap tolerates: a finding class, or the typed class an aborted
/// trajectory reports. A panic, or an abort with no class, is never one.
#[derive(Clone, Copy, Debug)]
enum GapClass {
    Finding(&'static str),
    Abort(SimAbort),
}

/// A class the gate tolerates while its issue is open. It names its profile
/// too, so the same class under another profile still fails the gate.
struct KnownGap {
    profile: &'static str,
    class: GapClass,
    issue: u32,
}

/// #3864: a clean close leaves the close drain's flush object unreferenced.
const CLOSE_DRAIN_LEAK: GapClass =
    GapClass::Abort(SimAbort::NameAudit(NameAuditFinding::LeakedObject));

/// The gate's known gaps. Each holds the trajectory of a gate-7 pin: the fix
/// that flips the pin removes the entries.
const KNOWN_GAPS: [KnownGap; 6] = [
    // A parent deleted and re-created at the same creation point lends its
    // history to an older fork child after a crash
    // (`pin_3818_a_recreated_parent_lends_its_history_to_a_fork_child` and
    // `pin_3818_a_recreated_parent_lends_its_history_to_a_fork_at_version_child`).
    KnownGap {
        profile: "pruning+held",
        class: GapClass::Finding("version.answered_off_timeline[fork_current+reopened]"),
        issue: 3818,
    },
    KnownGap {
        profile: "pruning+held",
        class: GapClass::Finding("version.answered_off_timeline[fork_at_version+reopened]"),
        issue: 3818,
    },
    // #3864, under the four profiles that reached it in seeds 0-1999. Every
    // known seed's leak came from a flush the close's shutdown ran, which
    // DUR-022 removed (`test_a_clean_close_runs_no_flush_queued_before_it`);
    // the mechanism stays reachable from a flush just before the close.
    KnownGap {
        profile: "classic+probes+held",
        class: CLOSE_DRAIN_LEAK,
        issue: 3864,
    },
    KnownGap {
        profile: "pruning",
        class: CLOSE_DRAIN_LEAK,
        issue: 3864,
    },
    KnownGap {
        profile: "pruning+held",
        class: CLOSE_DRAIN_LEAK,
        issue: 3864,
    },
    KnownGap {
        profile: "pruning+system",
        class: CLOSE_DRAIN_LEAK,
        issue: 3864,
    },
];

impl KnownGap {
    fn tolerates_finding(&self, profile: &str, class: &str) -> bool {
        self.profile == profile && matches!(self.class, GapClass::Finding(known) if known == class)
    }

    fn tolerates_abort(&self, profile: &str, abort: Option<SimAbort>) -> bool {
        self.profile == profile
            && matches!(self.class, GapClass::Abort(known) if Some(known) == abort)
    }
}

/// The sweep's findings: (profile, signature) to the number of seeds that hit
/// it and its first trajectories, as (seed, line).
type SweepTable = BTreeMap<(String, String), (usize, Vec<(u64, String)>)>;

/// Each profile's probe counter sums and its abort count.
type SweepCounters = BTreeMap<&'static str, ([usize; 7], usize)>;

/// Every aborted trajectory: its profile, its typed class (`None` for a panic
/// or an abort the simulator did not classify) and its seed.
type SweepAborts = Vec<(&'static str, Option<SimAbort>, u64)>;

/// The table key prefix of an aborted trajectory.
const ABORT: &str = "ABORT ";

/// Why the gate fails a profile.
#[derive(Debug, PartialEq, Eq)]
enum GateFailure {
    /// A finding class no known gap names, first hit at `seed`.
    Unexpected {
        profile: String,
        class: String,
        seed: u64,
    },
    /// A trajectory aborted with this class (`None` for a panic or an
    /// unclassified abort), first at `seed`.
    Aborted {
        profile: String,
        class: Option<SimAbort>,
        seed: u64,
    },
    /// A probe kind never passed, so the profile's run proved nothing.
    Vacuous { profile: String },
}

/// The gate's verdict on a sweep: every failure, empty when it passes.
fn gate_failures(
    table: &SweepTable,
    aborts: &SweepAborts,
    counters: &SweepCounters,
    known: &[KnownGap],
) -> Vec<GateFailure> {
    let mut failures: Vec<GateFailure> = counters
        .iter()
        .filter(|(_, (sums, _))| sums[..3].contains(&0))
        .map(|(profile, _)| GateFailure::Vacuous {
            profile: (*profile).to_owned(),
        })
        .collect();
    for &(profile, abort, seed) in aborts {
        if known.iter().any(|gap| gap.tolerates_abort(profile, abort)) {
            continue;
        }
        let first = failures.iter_mut().find_map(|failure| match failure {
            GateFailure::Aborted {
                profile: seen,
                class,
                seed,
            } if seen == profile && *class == abort => Some(seed),
            _ => None,
        });
        match first {
            Some(first) => *first = (*first).min(seed),
            None => failures.push(GateFailure::Aborted {
                profile: profile.to_owned(),
                class: abort,
                seed,
            }),
        }
    }
    // Aborts come from their typed record above; the table only prints them.
    let mut unexpected: BTreeMap<(&str, &str), u64> = BTreeMap::new();
    for ((profile, signature), (_, examples)) in table {
        if signature.starts_with(ABORT) {
            continue;
        }
        let class = class(signature);
        if known
            .iter()
            .any(|gap| gap.tolerates_finding(profile, class))
        {
            continue;
        }
        let seed = examples
            .iter()
            .map(|(seed, _)| *seed)
            .min()
            .expect("a table entry records its first trajectory");
        let first = unexpected.entry((profile, class)).or_insert(seed);
        *first = (*first).min(seed);
    }
    failures.extend(unexpected.into_iter().map(|((profile, class), seed)| {
        GateFailure::Unexpected {
            profile: profile.to_owned(),
            class: class.to_owned(),
            seed,
        }
    }));
    failures
}

/// Fails the sweep on any gate failure, after printing which known gaps fired
/// and each failure with the command that replays it.
fn enforce_gate(table: &SweepTable, aborts: &SweepAborts, counters: &SweepCounters, steps: usize) {
    for gap in &KNOWN_GAPS {
        if !counters.contains_key(gap.profile) {
            continue;
        }
        let fired = table
            .keys()
            .any(|(profile, signature)| gap.tolerates_finding(profile, class(signature)))
            || aborts
                .iter()
                .any(|&(profile, abort, _)| gap.tolerates_abort(profile, abort));
        eprintln!(
            "SMOKE-GATE known gap #{} [{}] {:?}: {}",
            gap.issue,
            gap.profile,
            gap.class,
            if fired { "fired" } else { "did not fire" }
        );
    }
    let failures = gate_failures(table, aborts, counters, &KNOWN_GAPS);
    for failure in &failures {
        eprintln!("SMOKE-GATE FAIL {failure:?}");
        if let GateFailure::Unexpected { profile, seed, .. }
        | GateFailure::Aborted { profile, seed, .. } = failure
        {
            eprintln!(
                "SMOKE-GATE     replay: STRATA_SMOKE_PROFILE={profile} STRATA_SMOKE_FIRST_SEED={seed} \
                 STRATA_SMOKE_SEEDS=1 STRATA_SMOKE_STEPS={steps} cargo test -p strata-storage \
                 --features fault-injection --lib -- recovery_smoke_sweep --ignored --nocapture"
            );
        }
    }
    assert!(
        failures.is_empty(),
        "the recovery sweep gate failed: {failures:?}"
    );
}

/// The recovery smoke sweep: many seeds under each probe profile, every
/// finding grouped by signature with its first trajectories.
/// `STRATA_SMOKE_SEEDS` sets the depth. A bug hunt that only prints, unless
/// `STRATA_SMOKE_GATE` is set: then it is the nightly gate (`enforce_gate`).
#[test]
#[ignore = "recovery smoke sweep; run with --ignored --nocapture"]
#[expect(
    clippy::too_many_lines,
    reason = "one sweep: run every profile and seed, group findings, print the table and counters"
)]
fn recovery_smoke_sweep() {
    let seeds: u64 = env_knob("STRATA_SMOKE_SEEDS", 40);
    let steps: usize = env_knob("STRATA_SMOKE_STEPS", 24);
    // Unset runs every profile.
    let only = std::env::var("STRATA_SMOKE_PROFILE").ok();
    let profiles = PROFILES;
    let first_seed: u64 = env_knob("STRATA_SMOKE_FIRST_SEED", 0);
    let normalize = |text: &str| -> String {
        let text = text.split("] ").skip(1).collect::<Vec<_>>().join("] ");
        let mut out = String::new();
        let mut last_digit = false;
        for ch in text.chars() {
            if ch.is_ascii_digit() {
                if !last_digit {
                    out.push('#');
                }
                last_digit = true;
            } else {
                out.push(ch);
                last_digit = false;
            }
        }
        out.chars().take(220).collect()
    };
    if let Some(only) = only.as_deref() {
        assert!(
            profiles.iter().any(|(name, _)| *name == only),
            "STRATA_SMOKE_PROFILE names no profile: {only}"
        );
    }
    let mut table = SweepTable::new();
    let mut aborted = SweepAborts::new();
    let mut counters = SweepCounters::new();
    for (name, profile) in profiles {
        if only.as_deref().is_some_and(|only| only != name) {
            continue;
        }
        let mut sums = [0usize; 7];
        let mut aborts = 0;
        for seed in first_seed..first_seed + seeds {
            let dir = tempfile::tempdir().expect("tmp");
            let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                run_whole_db_sim_classified(dir.path(), seed, 3, steps, profile)
            }));
            let run = match run {
                Ok(run) => run,
                Err(panic) => {
                    let message = panic
                        .downcast_ref::<&str>()
                        .map(|text| (*text).to_owned())
                        .or_else(|| panic.downcast_ref::<String>().cloned())
                        // A payload that is neither text type reads as empty.
                        .unwrap_or_default();
                    Err((None, TestkitError::new(format!("[panic] PANIC {message}"))))
                }
            };
            match run {
                Ok(facts) => {
                    for (index, value) in facts.probe_counters().into_iter().enumerate() {
                        if index == 5 {
                            sums[5] = sums[5].max(value);
                        } else {
                            sums[index] += value;
                        }
                    }
                    let mut seen = std::collections::BTreeSet::new();
                    for finding in facts.findings() {
                        let entry = table
                            .entry((name.to_owned(), finding.signature.clone()))
                            .or_default();
                        if seen.insert(finding.signature.clone()) {
                            entry.0 += 1;
                            if entry.1.len() < 3 {
                                entry.1.push((
                                    seed,
                                    format!(
                                        "seed {seed} step {}: {}",
                                        finding.step, finding.detail
                                    ),
                                ));
                            }
                        }
                    }
                }
                Err((abort, error)) => {
                    aborts += 1;
                    aborted.push((name, abort, seed));
                    let text = format!("{error:?}");
                    if std::env::var_os("STRATA_SMOKE_RAW").is_some() {
                        eprintln!("SMOKE-RAW [{name}] seed {seed}: {text}");
                    }
                    let entry = table
                        .entry((name.to_owned(), format!("{ABORT}{}", normalize(&text))))
                        .or_default();
                    entry.0 += 1;
                    if entry.1.len() < 3 {
                        entry.1.push((seed, format!("seed {seed}")));
                    }
                }
            }
        }
        counters.insert(name, (sums, aborts));
    }
    for ((profile, signature), (seeds_hit, examples)) in &table {
        eprintln!("SMOKE [{profile}] {seeds_hit} seed(s): {signature}");
        for (_, example) in examples {
            eprintln!("SMOKE     {example}");
        }
    }
    for (name, (sums, aborts)) in &counters {
        eprintln!(
            "SMOKE-COUNTERS [{name}] aborts={aborts} ts_ok={} version_ok={} history_ok={} \
             refused_below_floor={} compactions={} max_floor={} skipped_inexact={}",
            sums[0], sums[1], sums[2], sums[3], sums[4], sums[5], sums[6]
        );
    }
    if std::env::var_os("STRATA_SMOKE_GATE").is_some() {
        enforce_gate(&table, &aborted, &counters, steps);
    }
}

/// Asserts a clean trajectory: no finding at all, and probes of every kind
/// passed, so a clean result is not a vacuous one.
fn assert_clean(name: &str, seed: u64) -> [usize; 7] {
    let facts = run(name, seed).unwrap_or_else(|error| panic!("[{name}] seed {seed}: {error:?}"));
    assert_eq!(classes(&facts), BTreeSet::new(), "[{name}] seed {seed}");
    let counters = facts.probe_counters();
    assert!(
        counters[0] > 0 && counters[1] > 0 && counters[2] > 0,
        "[{name}] seed {seed}: a probe kind never passed: {counters:?}"
    );
    counters
}

/// Control: with no recovery defect on the path, the probes report nothing.
/// It also guards the model's timestamp, version and history resolution: an
/// oracle that resolves wrongly reports findings here.
#[test]
fn recovery_probes_report_nothing_on_a_clean_trajectory() {
    assert_clean("classic+probes+system", 0);
}

/// Control: a trajectory under pruning whose fork of an eager child became
/// copy-on-write over the child's durable tables (#3795), so neither prunes
/// while they share them. Nothing is reported.
#[test]
fn recovery_probes_report_nothing_on_a_trajectory_whose_eager_fork_is_shared() {
    assert_clean("pruning+system", 4);
}

/// Control: the same under pruning. The floor rises, reads below it refuse as
/// the contract requires, and nothing else is reported. (Seed 4 stopped
/// pruning in #3795: its fork of an eager child became copy-on-write over the
/// child's now durable tables, and a shared table does not prune.)
#[test]
fn recovery_probes_report_nothing_on_a_clean_pruning_trajectory() {
    let counters = assert_clean("pruning+system", 16);
    assert!(counters[4] > 0, "no compaction ran: {counters:?}");
    assert!(counters[5] > 0, "no floor rose: {counters:?}");
    assert!(
        counters[3] > 0,
        "no read below the floor was refused: {counters:?}"
    );
}

/// Contract (#3798, was its gate-7 pin). A queued flush on a one-branch
/// runtime advances the flush watermark, then a zero-loss crash. Recovery
/// completes `default`'s timeline from its rows, so a read at a flushed
/// commit's timestamp answers with that commit and its exact version is
/// retained. Forks taken after the reopen copy the complete timeline, so they
/// report nothing either.
#[test]
fn flushed_commits_stay_on_a_single_branch_timeline_across_a_crash() {
    assert_clean("classic+probes", 52);
}

/// Contract (#3798 on the product's shape, was its gate-7 pin). `default`'s
/// commits are durable in tables while a second branch stays live, and a
/// lossy crash sheds the WAL tail. Its rows come back, and so does its
/// timeline.
#[test]
fn a_lossy_crash_keeps_a_flushed_branch_on_its_timeline() {
    assert_clean("pruning+system", 93);
}

/// Contract (#3798, was #3790's gate-7 pin). A fork-at-version child whose
/// own commits a lossy crash shed reads its inherited history by time after
/// the reopen. The pin's route was the recovery order: the root completed its
/// timeline only after its fork children had seeded from it, so this child
/// completed from its own rows alone. Roots now complete first (DUR-020).
/// #3790's own trigger, a parent index that stays unproven through recovery,
/// is still open and has no seed.
#[test]
fn a_fork_child_reads_inherited_history_by_time_after_a_crash() {
    assert_clean("classic+probes+system", 105);
}

/// Contract (#3798). A hybrid fork copies the source's newest pre-fork rows
/// into the child's own table, then a lossy crash rolls the source back below
/// them while the child's table survives. The child fills its timeline from
/// its own rows as well as its parent's, so a read by time at those commits
/// answers with them instead of the older state the parent kept.
#[test]
fn a_fork_child_reads_its_own_copy_of_history_its_parent_lost() {
    assert_clean("classic+probes+system", 141);
}

/// Contract (#3790). A copy-on-write fork of a fork outlives its parent, which
/// is deleted before a reopen. No parent chain checks the child, so it
/// completes its timeline from its own rows and the rows its inherited layers
/// serve, each capped at its fork. Its pre-fork reads by time and by version
/// answer instead of being refused.
#[test]
fn a_fork_child_of_a_deleted_parent_reads_inherited_history_after_a_reopen() {
    assert_clean("pruning", 128);
}

/// Contract (#3795). An eager fork child inherited floor v5 and kept it only
/// in memory, so a crash lost it and reads below the source's pruning stopped
/// refusing. The fork now publishes the child's manifest, which carries the
/// floor.
#[test]
fn an_eager_fork_child_keeps_its_floor_across_a_zero_loss_reopen() {
    assert_clean("pruning", 34);
}

/// Contract (#3795). An eager fork child was rebuilt from its source at every
/// reopen, after the source had pruned a version it forked: the prefix oracle
/// reported a gap. The child now holds its forked rows in its own durable
/// tables.
#[test]
fn an_eager_fork_child_keeps_its_versions_across_a_reopen() {
    assert_clean("pruning+system", 75);
}

/// Contract (#3795). The source of an eager fork child pruned a version the
/// child forked; the rebuild at the next reopen left it out, and the child's
/// history omitted it silently, with no floor to refuse the read.
#[test]
fn an_eager_fork_child_keeps_a_row_its_source_pruned() {
    assert_clean("pruning", 116);
}

/// Gate-7 pin (#3818, the same-creation-point case). `pool-b3` forks from
/// `default` at v1, and `pool-b2` forks from `pool-b3`. `pool-b3` is then
/// deleted and re-created as a fork of `default` at v4, with no commit in
/// between, so both generations share a creation point and #3766's fence
/// passes. After the crash, `pool-b2`'s parent link resolves to the new
/// generation, and a read at v2, which only the new generation inherited,
/// answers instead of refusing. Reached by the held-sweep grammar's
/// `fork_retry` (#3856). The fix flips this pin.
#[test]
fn pin_3818_a_recreated_parent_lends_its_history_to_a_fork_child() {
    let facts = run("pruning+held", 104).expect("the trajectory completes");
    assert_eq!(
        classes(&facts),
        BTreeSet::from(["version.answered_off_timeline[fork_current+reopened]".to_owned()])
    );
}

/// Gate-7 pin (#3818, a fork-at-version child). `pool-b3` forks from `pool-b0`
/// at v11, and `pool-b0` is deleted and re-created as a fork of `default` at
/// v13 with no commit in between. After the reopen, a read of `pool-b3` at v3
/// resolves through the new generation and answers instead of refusing.
/// Reached by the #3857 gate at 2,000 seeds. The fix flips this pin.
#[test]
fn pin_3818_a_recreated_parent_lends_its_history_to_a_fork_at_version_child() {
    let facts = run("pruning+held", 1782).expect("the trajectory completes");
    assert_eq!(
        classes(&facts),
        BTreeSet::from(["version.answered_off_timeline[fork_at_version+reopened]".to_owned()])
    );
}

/// The #3864 trajectory: a flush of `default` is queued just before a clean
/// close. Its manifest publish would fail, because the branch holds a table
/// with no durable catalog entry, and leave the flushed object on disk with
/// no manifest naming it. The close's shutdown used to run that flush on the
/// closing thread, and the durable-name audit's leak side aborted the
/// trajectory at the close. The close's cancel flag now stops it (DUR-022),
/// so the trajectory runs clean to its end with every audit on. #3864 stays
/// open: a flush that fails the same way just before the close still leaves
/// its object.
#[test]
fn test_a_clean_close_runs_no_flush_queued_before_it() {
    let dir = tempfile::tempdir().expect("tmp");
    if let Err((abort, error)) =
        run_whole_db_sim_classified(dir.path(), 1094, 3, 24, profile("pruning"))
    {
        panic!("the trajectory aborts with {abort:?}: {error:?}");
    }
}

/// A hand-built sweep table: each (profile, signature, seed) is one hit.
fn sweep_table(hits: &[(&str, &str, u64)]) -> SweepTable {
    let mut table = SweepTable::new();
    for (profile, signature, seed) in hits {
        let entry = table
            .entry(((*profile).to_owned(), (*signature).to_owned()))
            .or_default();
        entry.0 += 1;
        entry.1.push((*seed, format!("seed {seed}")));
    }
    table
}

/// Counters for profiles whose every probe kind passed.
fn probed(profiles: &[&'static str]) -> SweepCounters {
    profiles
        .iter()
        .map(|profile| (*profile, ([1; 7], 0)))
        .collect()
}

const OFF_TIMELINE: &str = "version.answered_off_timeline[fork_current+reopened]";

const LEAK: SimAbort = SimAbort::NameAudit(NameAuditFinding::LeakedObject);

/// A finding gap and an abort gap, both under `pruning`.
const TEST_GAPS: [KnownGap; 2] = [
    KnownGap {
        profile: "pruning",
        class: GapClass::Finding(OFF_TIMELINE),
        issue: 1,
    },
    KnownGap {
        profile: "pruning",
        class: GapClass::Abort(LEAK),
        issue: 2,
    },
];

/// Gate (#3857): a known gap's class passes under its own profile, whatever
/// reason text and tag its signatures carry.
#[test]
fn the_sweep_gate_passes_a_known_gap_under_its_own_profile() {
    let table = sweep_table(&[
        ("pruning", OFF_TIMELINE, 3),
        (
            "pruning",
            &format!("{OFF_TIMELINE}(read answered) ~held"),
            8,
        ),
    ]);
    assert_eq!(
        gate_failures(
            &table,
            &SweepAborts::new(),
            &probed(&["pruning"]),
            &TEST_GAPS
        ),
        Vec::new()
    );
}

/// Gate: the same class under another profile is not the known gap, and it
/// fails once, at its first seed.
#[test]
fn the_sweep_gate_fails_a_known_class_under_another_profile() {
    let table = sweep_table(&[
        ("pruning+held", OFF_TIMELINE, 9),
        (
            "pruning+held",
            &format!("{OFF_TIMELINE}(another reason)"),
            4,
        ),
    ]);
    assert_eq!(
        gate_failures(
            &table,
            &SweepAborts::new(),
            &probed(&["pruning", "pruning+held"]),
            &TEST_GAPS
        ),
        vec![GateFailure::Unexpected {
            profile: "pruning+held".to_owned(),
            class: OFF_TIMELINE.to_owned(),
            seed: 4,
        }]
    );
}

/// Gate: an abort whose class is a known gap passes under that gap's profile
/// only. A panic or an unclassified abort always fails, once per class, at its
/// first seed. The printed table's abort rows play no part.
#[test]
fn the_sweep_gate_fails_an_abort_unless_its_class_is_a_known_gap() {
    let missing = Some(SimAbort::NameAudit(NameAuditFinding::MissingObject));
    let aborts: SweepAborts = vec![
        ("pruning", Some(LEAK), 4),
        ("pruning", None, 9),
        ("pruning", None, 6),
        ("pruning", missing, 3),
        ("pruning+held", Some(LEAK), 7),
    ];
    let table = sweep_table(&[("pruning", &format!("{ABORT}[panic] PANIC"), 1)]);
    assert_eq!(
        gate_failures(
            &table,
            &aborts,
            &probed(&["pruning", "pruning+held"]),
            &TEST_GAPS
        ),
        vec![
            GateFailure::Aborted {
                profile: "pruning".to_owned(),
                class: None,
                seed: 6,
            },
            GateFailure::Aborted {
                profile: "pruning".to_owned(),
                class: missing,
                seed: 3,
            },
            GateFailure::Aborted {
                profile: "pruning+held".to_owned(),
                class: Some(LEAK),
                seed: 7,
            },
        ]
    );
}

/// Gate: a profile fails when any of the timestamp, version or history probes
/// never passed. The other counters (refusals below the floor, compactions,
/// the floor, inexact skips) may be zero, as they are without pruning.
#[test]
fn the_sweep_gate_fails_a_profile_whose_probes_never_passed() {
    for index in 0..7 {
        let mut counters = probed(&["classic+probes"]);
        if let Some((sums, _)) = counters.get_mut("classic+probes") {
            sums[index] = 0;
        }
        let expected = if index < 3 {
            vec![GateFailure::Vacuous {
                profile: "classic+probes".to_owned(),
            }]
        } else {
            Vec::new()
        };
        assert_eq!(
            gate_failures(
                &SweepTable::new(),
                &SweepAborts::new(),
                &counters,
                &TEST_GAPS
            ),
            expected,
            "counter {index}"
        );
    }
}

/// Gate: every known gap names a profile the sweep runs, so none is dead.
#[test]
fn every_known_gap_names_a_sweep_profile() {
    for gap in &KNOWN_GAPS {
        profile(gap.profile);
    }
}
