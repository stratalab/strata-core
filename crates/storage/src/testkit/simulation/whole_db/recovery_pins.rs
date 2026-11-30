//! Recovery-probe tests for the whole-DB simulation: the smoke sweep that
//! hunts recovery bugs, clean-seed controls, and one gate-7 pin per open
//! recovery issue (recovery-contract program, Phase A).
//!
//! A pin asserts its issue's CURRENT broken behaviour at one seed. It checks
//! a finding's signature class (probe, outcome, branch origin, refusal code
//! and edge; never the reason text), or the typed class an aborted trajectory
//! reports (`SimAbort`). The issue's fix flips its pin, and the fix PR
//! promotes it to a contract: the class is gone.

use std::collections::BTreeSet;

use super::{
    run_whole_db_sim_classified, run_whole_db_sim_with, SimAbort, SimProfile, ViolationKind,
    WholeDbFacts,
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
    ("pruning+clears", SimProfile::pruning(2).with_clears()),
    (
        "pruning+clears+system",
        SimProfile::pruning(2).with_clears().with_system_branch(),
    ),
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

/// The recovery smoke sweep: many seeds under each probe profile, every
/// finding grouped by signature with its first trajectories. A bug hunt,
/// not a gate: `STRATA_SMOKE_SEEDS` sets the depth.
#[test]
#[ignore = "recovery smoke sweep; run with --ignored --nocapture"]
#[expect(
    clippy::too_many_lines,
    reason = "one sweep: run every profile and seed, group findings, print the table and counters"
)]
fn recovery_smoke_sweep() {
    use std::collections::BTreeMap;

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
    let mut table: BTreeMap<(String, String), (usize, Vec<String>)> = BTreeMap::new();
    let mut counters = BTreeMap::new();
    for (name, profile) in profiles {
        if only.as_deref().is_some_and(|only| only != name) {
            continue;
        }
        let mut sums = [0usize; 9];
        let mut aborts = 0;
        for seed in first_seed..first_seed + seeds {
            let dir = tempfile::tempdir().expect("tmp");
            let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                run_whole_db_sim_with(dir.path(), seed, 3, steps, profile)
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
                    Err(crate::testkit::TestkitError::new(format!(
                        "[panic] PANIC {message}"
                    )))
                }
            };
            match run {
                Ok(facts) => {
                    for (index, value) in facts.probe_counters().into_iter().enumerate() {
                        if index == 6 {
                            sums[6] = sums[6].max(value);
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
                                entry.1.push(format!(
                                    "seed {seed} step {}: {}",
                                    finding.step, finding.detail
                                ));
                            }
                        }
                    }
                }
                Err(error) => {
                    aborts += 1;
                    let text = format!("{error:?}");
                    if std::env::var_os("STRATA_SMOKE_RAW").is_some() {
                        eprintln!("SMOKE-RAW [{name}] seed {seed}: {text}");
                    }
                    let entry = table
                        .entry((name.to_owned(), format!("ABORT {}", normalize(&text))))
                        .or_default();
                    entry.0 += 1;
                    if entry.1.len() < 3 {
                        entry.1.push(format!("seed {seed}"));
                    }
                }
            }
        }
        counters.insert(name, (sums, aborts));
    }
    for ((profile, signature), (seeds_hit, examples)) in &table {
        eprintln!("SMOKE [{profile}] {seeds_hit} seed(s): {signature}");
        for example in examples {
            eprintln!("SMOKE     {example}");
        }
    }
    for (name, (sums, aborts)) in &counters {
        eprintln!(
            "SMOKE-COUNTERS [{name}] aborts={aborts} ts_ok={} version_ok={} history_ok={} \
             refused_below_floor={} compactions={} clears={} max_floor={} \
             skipped_inexact={} clears_refused={}",
            sums[0], sums[1], sums[2], sums[3], sums[4], sums[5], sums[6], sums[7], sums[8]
        );
    }
}

/// Asserts the trajectory aborts, and with the class `expected`.
fn assert_aborts(name: &str, seed: u64, expected: SimAbort) {
    let dir = tempfile::tempdir().expect("tmp");
    match run_whole_db_sim_classified(dir.path(), seed, 3, 24, profile(name)) {
        Err((class, error)) => assert_eq!(
            class,
            Some(expected),
            "[{name}] seed {seed}: aborted with another class: {error:?}"
        ),
        Ok(facts) => panic!(
            "[{name}] seed {seed}: completed; expected an abort with {expected:?} (findings {:#?})",
            classes(&facts)
        ),
    }
}

/// Asserts a clean trajectory: no finding at all, and probes of every kind
/// passed, so a clean result is not a vacuous one.
fn assert_clean(name: &str, seed: u64) -> [usize; 9] {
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
    assert!(counters[6] > 0, "no floor rose: {counters:?}");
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

/// Gate-7 pin, #3793. A cleared root branch after a queued flush: the reopen
/// fails, because the manifest's flush watermark expects table state the
/// clear removed.
#[test]
fn pin_3793_a_cleared_branch_fails_the_reopen_after_a_flush() {
    assert_aborts(
        "pruning+clears",
        2,
        SimAbort::ReopenFailed {
            code: "failed_precondition.storage_api.recovery_degraded",
        },
    );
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

/// Gate-7 pin, #3793. This seed first pinned #3809: clearing the source of an
/// eager fork child lost the child's inherited rows at the next reopen. Since
/// #3795 the child holds them in its own durable tables, so the seed runs on
/// until the child is cleared itself, and its fork-time manifest brings the
/// cleared rows back after a crash.
#[test]
fn pin_3793_a_cleared_eager_fork_child_gets_its_rows_back_after_a_crash() {
    assert_aborts(
        "pruning+clears",
        38,
        SimAbort::ReopenPrefix(ViolationKind::Phantom),
    );
}
