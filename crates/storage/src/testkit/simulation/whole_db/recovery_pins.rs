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
    run_whole_db_sim_classified, run_whole_db_sim_with, FootprintDebt, SimAbort, SimProfile,
    ViolationKind, WholeDbFacts,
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

/// Asserts the trajectory completes with `expected` among its finding classes.
fn assert_finding(name: &str, seed: u64, expected: &[&str]) {
    let facts = run(name, seed).unwrap_or_else(|error| panic!("[{name}] seed {seed}: {error:?}"));
    let found = classes(&facts);
    for class in expected {
        assert!(
            found.contains(*class),
            "[{name}] seed {seed}: no `{class}` finding; found {found:#?}"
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

/// Control: the same under pruning. The floor rises, reads below it refuse as
/// the contract requires, and nothing else is reported.
#[test]
fn recovery_probes_report_nothing_on_a_clean_pruning_trajectory() {
    let counters = assert_clean("pruning+system", 4);
    assert!(counters[4] > 0, "no compaction ran: {counters:?}");
    assert!(counters[6] > 0, "no floor rose: {counters:?}");
    assert!(
        counters[3] > 0,
        "no read below the floor was refused: {counters:?}"
    );
}

/// Gate-7 pin, #3798. A queued flush on a one-branch runtime advances the
/// flush watermark, then a zero-loss crash: the flushed commits drop out of
/// `default`'s retained timeline. A read at a flushed commit's timestamp
/// answers from the commit before it (a stale value), and an exact read at
/// that commit's version is refused.
#[test]
fn pin_3798_flushed_commits_leave_a_single_branch_timeline_after_a_crash() {
    assert_finding(
        "classic+probes",
        52,
        &[
            "timestamp.wrong_answer[root+reopened]",
            "version.refused_answerable[root+reopened]:history_unavailable.storage_api.retained",
        ],
    );
}

/// Gate-7 pin, #3798 on the product's shape (a second branch always live).
/// `default`'s commits are durable in tables and a lossy crash sheds the WAL
/// tail: its rows come back, its timeline is empty.
#[test]
fn pin_3798_a_lossy_crash_empties_the_timeline_of_a_flushed_branch() {
    assert_finding(
        "pruning+system",
        93,
        &["timestamp.after_latest_label[root+reopened]:history_unavailable.storage_api.timestamp"],
    );
}

/// Gate-7 pin, #3790. A fork-at-version child whose own commits a lossy crash
/// shed comes back with no inherited history on its timeline: a pre-fork read
/// its inherited layer could serve is refused.
#[test]
fn pin_3790_a_fork_child_cannot_read_inherited_history_by_time_after_a_crash() {
    assert_finding(
        "classic+probes+system",
        105,
        &["timestamp.refused_answerable[fork_at_version+reopened]:history_unavailable.storage_api.timestamp"],
    );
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

/// Gate-7 pin, #3795. A fork child's inherited retained-history floor is lost
/// across a zero-loss reopen (v5 before, none after), so reads below the
/// parent's pruning no longer refuse.
#[test]
fn pin_3795_a_fork_child_loses_its_floor_on_a_zero_loss_reopen() {
    assert_finding("pruning", 34, &["floor.moved_down[fork_current+reopened]"]);
}

/// Gate-7 pin, #3795. An eager fork child loses an inherited version across a
/// reopen: the prefix oracle reports a gap in the child's history.
#[test]
fn pin_3795_an_eager_fork_child_loses_a_version_on_reopen() {
    assert_aborts(
        "pruning+system",
        75,
        SimAbort::ReopenPrefix(ViolationKind::Gap),
    );
}

/// Gate-7 pin, #3805. A branch deleted just before a clean close leaves a
/// table object the close-time reclaim neither removes nor defers.
#[test]
fn pin_3805_a_deleted_branch_table_survives_the_close_reclaim() {
    assert_aborts(
        "classic+probes+system",
        122,
        SimAbort::Footprint(FootprintDebt::TableObjects),
    );
}

/// Gate-7 pin, #3809. Clearing the source of an eager fork child succeeds,
/// although deleting it would be refused; at the next reopen the child has
/// lost its inherited rows.
#[test]
fn pin_3809_clearing_a_fork_source_loses_its_eager_childs_rows() {
    assert_aborts(
        "pruning+clears",
        38,
        SimAbort::ReopenPrefix(ViolationKind::Gap),
    );
}
