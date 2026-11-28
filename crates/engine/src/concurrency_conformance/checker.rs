//! A randomized linearizability checker (#3782, A3).
//!
//! The pair harness holds two operations at every window it can name. This
//! holds longer histories to the same contract without choosing windows:
//! two or three threads each run a short random program of one catalog's
//! operations at once, while random pauses at persistence calls shuffle the
//! interleaving. The run must be explained by one serial order of all of its
//! operations that keeps each thread's program order and every real-time
//! precedence (an operation that returned before another was invoked comes
//! first), and whose serial replay from the seed gives every operation's
//! answer and the final state.
//!
//! Generation is seeded, so a failure names a history that can be rerun; the
//! interleaving is not, which is what the checker samples. Replays run in
//! cache mode, whatever mode the history ran in: a serial answer that differs
//! between the modes is itself a finding.

use std::sync::Barrier;
use std::time::{Duration, Instant};

use super::harness::{scenario_name, Answer, Catalog, Mode, RunDatabase};
use super::ledger;

/// One operation of a history as it ran.
#[derive(Clone, Debug)]
struct Event {
    op: usize,
    answer: Answer,
    invoked: Duration,
    returned: Duration,
}

/// The programs of one history: one list of operation indexes per thread.
#[derive(Clone, Debug)]
struct History {
    programs: Vec<Vec<usize>>,
}

/// A small deterministic generator, so a failing history names its seed.
struct SplitMix(u64);

impl SplitMix {
    const fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        let bound = u64::try_from(bound).expect("a small bound");
        usize::try_from(self.next() % bound).expect("below a usize bound")
    }
}

/// A pause armed at one persistence call: its kind, how many calls of that
/// kind pass first, and how long it sleeps.
#[derive(Clone, Copy, Debug)]
enum PauseKind {
    Read,
    Scan,
    Commit,
}

/// How many pauses a history arms, and the longest one.
const PAUSES: usize = 12;
const LONGEST_PAUSE_MICROS: u64 = 400;

fn generate(catalog: &Catalog, rng: &mut SplitMix) -> History {
    loop {
        let threads = 2 + rng.below(2);
        let programs = (0..threads)
            .map(|_| {
                let length = 1 + rng.below(3);
                (0..length).map(|_| rng.below(catalog.ops.len())).collect()
            })
            .collect();
        let history = History { programs };
        if !runs_a_pair_by_contract(catalog, &history) {
            return history;
        }
    }
}

/// Whether two threads of `history` run a pair the ledger allows to be
/// non-serializable by contract; such a history has no serial explanation
/// to find.
fn runs_a_pair_by_contract(catalog: &Catalog, history: &History) -> bool {
    history.programs.iter().enumerate().any(|(i, left)| {
        history.programs.iter().enumerate().any(|(j, right)| {
            i != j
                && left.iter().any(|&a| {
                    right.iter().any(|&b| {
                        let pair = scenario_name(&catalog.ops[a], &catalog.ops[b]);
                        ledger::BY_CONTRACT
                            .iter()
                            .any(|(scenario, _)| *scenario == pair)
                    })
                })
        })
    })
}

/// Runs `history` once from the seed, threads started together, with
/// `PAUSES` random sleeps armed at persistence calls.
fn run(
    catalog: &Catalog,
    history: &History,
    mode: Mode,
    rng: &mut SplitMix,
) -> (Vec<Vec<Event>>, Answer) {
    let mut run = RunDatabase::open(mode);
    (catalog.seed)(&mut run.database);
    for _ in 0..PAUSES {
        let kind = match rng.below(3) {
            0 => PauseKind::Read,
            1 => PauseKind::Scan,
            _ => PauseKind::Commit,
        };
        let skip = rng.below(4);
        let pause = Duration::from_micros(rng.next() % LONGEST_PAUSE_MICROS);
        let hook = move || std::thread::sleep(pause);
        match kind {
            PauseKind::Read => run.database.on_point_read_for_test(skip, hook),
            PauseKind::Scan => run.database.on_scan_for_test(skip, hook),
            PauseKind::Commit => run.database.on_commit_for_test(skip, hook),
        }
    }
    let shared = &run.database;
    let start = Barrier::new(history.programs.len());
    let origin = Instant::now();
    let events = std::thread::scope(|scope| {
        let threads = history
            .programs
            .iter()
            .map(|program| {
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    program
                        .iter()
                        .map(|&op| {
                            let invoked = origin.elapsed();
                            let answer = (catalog.ops[op].run)(shared);
                            let returned = origin.elapsed();
                            Event {
                                op,
                                answer,
                                invoked,
                                returned,
                            }
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        threads
            .into_iter()
            .map(|thread| thread.join().expect("a history thread does not panic"))
            .collect::<Vec<_>>()
    });
    let state = (catalog.digest)(&mut run.database);
    (events, state)
}

/// Searches for a serial order that explains `events` and `state`.
struct Explainer<'a> {
    catalog: &'a Catalog,
    events: &'a [Vec<Event>],
    state: &'a Answer,
    /// The next unplaced operation of each thread.
    next: Vec<usize>,
    /// The order placed so far, as `(thread, position)`.
    prefix: Vec<(usize, usize)>,
    /// A cache database holding the seed with `prefix` applied, or `None`
    /// once a failed attempt has run past it.
    replay: Option<RunDatabase>,
    /// Replay steps taken, to bound a pathological search.
    steps: u64,
}

/// A search that runs this many replay steps has gone wrong; fail loudly
/// rather than spin.
const STEP_BUDGET: u64 = 200_000;

impl Explainer<'_> {
    fn explain(&mut self) -> bool {
        if self
            .next
            .iter()
            .zip(self.events)
            .all(|(&next, thread)| next == thread.len())
        {
            let digest = (self.catalog.digest)(&mut self.replay_at_prefix().database);
            // The digest reads through the replay, so start the next attempt
            // from a fresh one.
            self.replay = None;
            return digest == *self.state;
        }
        let events = self.events;
        for (thread, thread_events) in events.iter().enumerate() {
            if !self.may_come_next(thread) {
                continue;
            }
            let position = self.next[thread];
            let event = &thread_events[position];
            let answer = (self.catalog.ops[event.op].run)(&self.replay_at_prefix().database);
            self.steps += 1;
            assert!(
                self.steps < STEP_BUDGET,
                "the linearizability search ran past its step budget"
            );
            if answer != event.answer {
                // The replay has run past the prefix.
                self.replay = None;
                continue;
            }
            self.next[thread] += 1;
            self.prefix.push((thread, position));
            if self.explain() {
                return true;
            }
            self.prefix.pop();
            self.next[thread] -= 1;
            self.replay = None;
        }
        false
    }

    /// Whether `thread`'s next operation may be placed next: it exists, and
    /// no unplaced operation returned before it was invoked.
    fn may_come_next(&self, thread: usize) -> bool {
        let Some(candidate) = self.events[thread].get(self.next[thread]) else {
            return false;
        };
        self.events.iter().enumerate().all(|(other, events)| {
            other == thread
                || events
                    .get(self.next[other])
                    .is_none_or(|earliest| earliest.returned >= candidate.invoked)
        })
    }

    /// The replay database with exactly `prefix` applied, rebuilt from the
    /// seed when an attempt ran past it.
    fn replay_at_prefix(&mut self) -> &mut RunDatabase {
        if self.replay.is_none() {
            let mut replay = RunDatabase::open(Mode::Cache);
            (self.catalog.seed)(&mut replay.database);
            for &(thread, position) in &self.prefix {
                let event = &self.events[thread][position];
                // The prefix's answers already matched when it was placed;
                // replaying it only rebuilds the state it left.
                let _replayed = (self.catalog.ops[event.op].run)(&replay.database);
                self.steps += 1;
            }
            self.replay = Some(replay);
        }
        self.replay.as_mut().expect("the replay was just built")
    }
}

fn describe(catalog: &Catalog, events: &[Vec<Event>], state: &Answer) -> String {
    let mut lines = Vec::new();
    for (thread, events) in events.iter().enumerate() {
        for event in events {
            lines.push(format!(
                "  thread {thread}: {:>8?} .. {:>8?}  {}  -> {}",
                event.invoked, event.returned, catalog.ops[event.op].label, event.answer
            ));
        }
    }
    lines.push(format!("  final state: {state}"));
    lines.join("\n")
}

/// Runs `histories` random histories of `catalog` from `seed` in `mode`,
/// and fails on the first that no serial order explains.
pub(super) fn check_random_histories(catalog: &Catalog, mode: Mode, seed: u64, histories: u64) {
    for index in 0..histories {
        let history_seed = seed.wrapping_add(index);
        let mut rng = SplitMix(history_seed);
        let history = generate(catalog, &mut rng);
        let (events, state) = run(catalog, &history, mode, &mut rng);
        let mut explainer = Explainer {
            catalog,
            events: &events,
            state: &state,
            next: vec![0; events.len()],
            prefix: Vec::new(),
            replay: None,
            steps: 0,
        };
        assert!(
            explainer.explain(),
            "{} history {history_seed} ({mode:?}) has no serial explanation:\n{}",
            catalog.family,
            describe(catalog, &events, &state)
        );
    }
}
