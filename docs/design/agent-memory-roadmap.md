# Agent memory: roadmap and implementation plan

Status: DM1, DM3 and DM4 adopted 2027-01-02 (see "Decisions"); DM2, DM5 and DM6
open. Proposed workstream code **M13** (search and memory substrate). Its slice
codes replace the search plan's `S0`–`S8` labels; the mapping is given per slice.

## Summary

- **The goal.** Make Strata the best embedded substrate for agent memory: the store
  of raw episodes, the indexes over them, retrieval that understands time, and
  provenance and erasure that a memory store needs and no memory vendor can offer.
  The evidence is a deep-research report dated 2027-01-02, filed with the strategy
  docs in strata-internal. "How much to trust the research" says which of its
  conclusions this plan relies on.
- **What the field learned.** Production memory systems converged on *keep raw
  episodes, derive cheaply, retrieve well*. Hybrid lexical and semantic retrieval
  beats either alone. Facts that change are invalidated, not deleted. Write-time LLM
  conflict resolution is fragile; Mem0 replaced it in April 2026. Time, provenance
  and deletion are where the open problems are, and Strata is strongest there.
- **The boundary holds, with one addition.** Strata's core ships primitives that a
  non-agent search app would also want (the 2026-10-03 rule, search plan §10).
  Memory *policy* (what to remember, extraction, consolidation, decay) stays out of
  the engine. New: an **optional memory library on top** (layer B below), in its own
  package, built only on public surfaces. It gives developers a reason to choose
  Strata over Mem0 or Graphiti, and every private hook it would need becomes a
  primitive issue instead.
- **The order.**
  1. **Filter (1.3):** typed filters and the `search` command.
  2. **Rank (1.4):** BM25 and hybrid fusion, moved ahead of HNSW, because exact scan
     is enough for per-user memory at first.
  3. **Live (1.5):** a change feed, with auto-embedding as its first consumer, and
     production HNSW.
  4. **Trust (1.6):** write attribution, branch revert, and an erasure design.

  Evaluation starts now, in parallel, and gates every ranking claim.
- **No format change until erasure.** Every slice before erasure uses ordinary
  versioned rows, as the search plan already requires. Erasure needs one (the event
  hash chain covers payload bytes today) and goes into a planned format window.

## The three layers

| Layer | What it owns | Where it lives | Test |
|---|---|---|---|
| **A. Database primitives** | Indexes, filters, `search`, BM25, fusion, change feed, attribution, revert, purge | strata-core: engine, surfaced through the IDL to CLI, Python, MCP, TypeScript | A docs search, news feed or catalog wants it too |
| **B. Memory library (optional)** | Memory schemas as data conventions, reference pipelines (extraction, supersession, consolidation), adapters to agent frameworks | Its own package and repository, built only on public Strata surfaces | A developer can adopt or ignore it; Strata works the same either way |
| **C. Harness policy** | What to remember, when to recall, decay weights, prompt formatting, which model | The application | Nothing in Strata decides it |

Rules for layer B:
- It calls only public commands. If it needs something the public surface does not
  offer, that is a layer-A issue with its own non-agent justification, or it is
  refused.
- It does not add commands to Strata. There is no `memory.*` command family in the
  core.
- It ships and versions separately, with its own evals.

## What Strata has today, checked against the code

The research report's gap analysis was checked against `main` at `107894749`. Three
corrections:

- **Personalized PageRank already ships.** `graph analytics pagerank` takes
  personalization weights (`crates/engine/src/data/graph/iterative.rs`, the
  HippoRAG-style variant). The report lists it as missing. Entity-seeded graph
  recall needs no new primitive.
- **Every command already takes a branch.** The report asks for a `branch`
  parameter on search; it comes with the command shape, nothing to add.
- **`as_of` on indexed search is mostly free by design.** Search-plan index entries
  are ordinary rows written in the same commit as their source (§3), so filters and
  BM25 postings read at any retained version. Only vector ANN artifacts are
  sidecars; `as_of` vector search scans until S5 adds its indexed path.

Facts the plan depends on:

- **The event hash chain covers payload bytes.** `compute_event_hash` in
  `event/hash.rs` hashes the serialized payload directly. Erasing a payload would
  break `event verify-chain`. The hash is versioned (`HASH_VERSION_SHA256 = 1`), so
  a second version that chains over a payload digest is possible, but it is a
  format change.
- **Event timestamps are the engine's wall clock**, and they are part of the hash.
  A caller cannot backdate an event. `as_of` is *transaction time*: when Strata
  committed a row, not when the thing it describes happened. Imported history, and
  every benchmark with dated sessions, needs event time stored as a field.
- **History is kept by default.** `VersionRetention::KeepAll` is the default, and
  pruning is opt-in (`StrataConfig`, #3502). Nothing purges a key's history today.
- **Commits carry no author or source.** No attribution exists anywhere in engine
  or storage.
- **Branch revert and cherry-pick are absent**, enforced by
  `crates/engine/tests/branch_merge_absence.rs`. Revert is the planned M12F slice.
- **Search-plan "where we are" still holds:**
  - every vector query is an exact scan;
  - vector filters only test equality on top-level fields;
  - JSON index rows are written but never read;
  - there is no text search;
  - there is no change feed (#3733) and no TypeScript client (#3734).

## How much to trust the research

The report is useful and uneven. The plan relies only on conclusions that several
independent sources support:

| Conclusion the plan relies on | Support | Used for |
|---|---|---|
| Hybrid lexical + semantic retrieval beats either alone | LongMemEval paper, MGMem's local runs, the agentmemory evaluation, and every major vendor now fusing | Rank before HNSW |
| Keep raw episodes; derive, don't replace | LongMemEval (round granularity, key expansion), Mem0's April 2026 rewrite, Graphiti's episode/edge split, AgentCore's event tier | Episodes in the event log and JSON; `collapse` |
| Invalidate, don't delete, changing facts | Graphiti's bi-temporal edges; the LongMemEval lookback result (deletion loses lookback questions) | Timestamp fields, `exists`/`missing`, weighted fusion |
| Vendor benchmark numbers are not comparable | The Mem0–Zep dispute, the independent audits, same-harness reruns | Our own harness; publish per-question outputs |
| Memory poisoning is real; provenance and rollback mitigate it | MINJA, MPBench and several 2026 papers | Attribution, revert, quarantine branches |

Treated with caution:
- **Single-source numbers become targets we re-derive, not adopt.** Examples: BM25
  at 84.7% recall-all@5 (one repository's run); the n = 42 same-harness comparison;
  Mem0 at 92.5/94.4 (vendor-run).
- **Market claims from secondary coverage** are not inputs to any decision. These
  include the Chroma acquisition, the SurrealDB and Neo4j product details, and a
  "market analysis" page that reads as promotional.
- **Several cited arXiv identifiers and 2026 posts postdate what this author can
  confirm.** Spot-check the sources behind any claim before quoting it externally.

## Roadmap at a glance

| Release | Theme | Slices | Memory capability it unlocks |
|---|---|---|---|
| now, parallel | **Measure** | M13E1–E3 | A baseline every later slice must move |
| **1.3** | **Filter** | M13A0–A3 (S0–S3) | Scoped recall: current facts only, facts valid at a date, known-at-T, projection |
| **1.4** | **Rank** | M13B0–B3 (S4, S6a, S7) | Hybrid recall: BM25 + vector + RRF, recency blending, many derived keys per source |
| **1.5** | **Live** | M13C0–C5 (#3733, S6b, S5, S7b) | Background extraction and embedding, fresh-next-turn recall, scale to millions |
| **1.6** | **Trust** | M13D1–D3 (+ erasure slices in the format window) | Who wrote a memory, undoing a consolidation, a designed path to erasure |
| parallel | **Surfaces** | M13F1 (#3734) | TypeScript harnesses, the Claude Code memory mod |
| after 1.3 | **Layer B** | separate package | Bi-temporal memory embedded, offline and reversible |
| later | **Model stages** | M13G1–G2 (S8) | Reranking and time-aware expansion, only where the eval shows a gain |

Critical path: A0 → A1 → A2 → B1 and B2 in parallel → B3 → the 1.4 eval gate. A3
(key matching) is off the memory path. It stays in 1.3 for the consumers already
waiting on it, and can slip to 1.4 without blocking anything.

Sizing: each slice is one PR or a short series under about 1,500 lines, with its
tests. A new command goes through the IDL and reaches the CLI, Python SDK and MCP
in the same slice (and TypeScript once M13F1 lands).

## Implementation plan

### Measure (M13E): starts now, in strata-eval

Numbers live in strata-eval (`~/Documents/GitHub/strata-benchmarks`). Correctness
tests live in strata-core. A result counts only with its per-question outputs
published.

- **M13E1. Retrieval-only harness.**
  - **Data:** LongMemEval-S (cleaned release) at pinned dataset hashes. Each round is
    ingested as a JSON document with its session date as a field, plus a vector
    embedded by the collection's model.
  - **Metrics:** recall-all@k and any-hit@k against the evidence sessions. No LLM
    judge.
  - **Baselines:**
    - today's Strata, vector-only by exact scan with a local embedding model;
    - a reference BM25 run by the harness itself, so the 1.4 target is ours, not a
      quoted figure;
    - a grep/files baseline.
- **M13E2. Latency and scale suite.**
  - p50/p95/p99 search latency at 10K, 100K and 1M items, with and without filters
    and `as_of`.
  - Write cost per item, with and without embedding.
  - RSS, disk and cold open.
  - Reuses `benches/harness`.
- **M13E3. Temporal correctness suite, in strata-core.** A generated corpus of facts
  with known valid and transaction times, asserting exact answers to the query
  shapes in "Temporal memory on these primitives". It runs as an engine or executor
  integration test from the 1.3 exit onward. This is a test, not a benchmark.
- **M13E4 (after 1.4). QA and scale.**
  - LoCoMo (with an audited answer key, if that audit checks out), BEAM-1M, and
    MemoryAgentBench with the last-write baseline shown beside it.
  - QA runs with two fixed open-weight readers and judges and three seeds,
    reporting raw counts and confidence intervals.
  - Adapters for Mem0 OSS, Graphiti and a files baseline over the same corpus.
- **M13E5 (with the reference consumer). Session eval set.**
  - 300–500 labelled questions from consented real sessions of the Claude Code
    memory mod.
  - Covers knowledge update (current and lookback), temporal, provenance,
    cross-agent and deletion.
  - This is the search plan's S8 eval set.

### 1.3 Filter (M13A)

Scope as the search plan's S0–S3, plus the additions that memory's temporal
queries need.

- **M13A0 (S0). Design note and IDL shapes.**
  - Index declarations, filter clauses, and the `search` request and response.
  - Retire `json.index.*` (D3).
  - Rewrite the stale retrieval and derived-state contract doc.
  - Additions:
    - a **`timestamp` field type**: accepts RFC 3339 or microseconds, stored
      order-preserving;
    - **nested JSON paths**;
    - **tag arrays indexed per element**;
    - **`exists` / `missing`**;
    - **`return` projection**.
- **M13A1 (S1). Index layer** for tag, numeric and timestamp fields.
  - Same-commit maintenance for JSON prefixes.
  - Bounded backfill with `index.info` progress.
  - Promotion re-derivation (closes #3728).
  - Space-delete sweep.
  - Tests across forks, `as_of`, deletes and promotion.
- **M13A2 (S2). `search`:** filters, sort, stable cursors, `as_of`, projection, and
  source validation (hard rule 26).
  - A work-bound test: rows examined grow with the page, not the index.
  - Closes #2703, #3482, py#60.
- **M13A3 (S3). Key matching.**
  - Glob with honest cost stats, prefix autocomplete, and a trigram key index.
  - Addition: a **`delimiter` listing** (common prefixes, as in S3 object stores),
    so file-shaped keys list like directories.
  - Closes #3017, #3483.

**Exit gate:**
- M13E3's filter-only shapes (current truth, valid-at-V, known-at-T) answer exactly.
- Filtered search p95 at 100K documents is under a bound set from the M13E2
  baseline.

### 1.4 Rank (M13B)

The search plan put BM25 (S4), HNSW (S5), vectors in `search` (S6) and fusion (S7)
in one release. This plan ships the ranking half first. Fusion needs only two
ranked lists, and exact scan over a filtered candidate set is fast at per-user
memory sizes.

- **M13B0. BM25 corpus statistics, design note first.** This is the risk the search
  plan names in §6: statistics rows updated on every commit become a write hotspot
  and a source of conflicts, while counting postings at query time costs reads on
  common terms. Decide from a measurement on the M13E2 write path. Either way the
  statistics are versioned rows, so `as_of` BM25 stays exact.
- **M13B1 (S4). Text fields and BM25.**
  - The fixed analyzer from §6, plus one **`code` preset** that splits camelCase and
    snake_case identifiers. Coding agents are the reference consumer.
  - Postings rows, `match` and `prefix`.
  - Multilingual segmentation beyond Unicode word boundaries is not in this slice.
- **M13B2 (S6a). `near` in `search`, by exact scan over the filtered candidates.**
  - Vector metadata gets the typed filters.
  - `max_distance`.
  - Query text is embedded with the collection's recorded model, as `vector.query`
    does today.
  - No HNSW and no auto-embedding yet.
- **M13B3 (S7). Fusion.**
  - RRF (k = 60).
  - Weighted fusion with a numeric or timestamp field as a ranked list (recency).
  - A per-hit score breakdown.
  - **`collapse` on a field**, as in Elasticsearch field collapsing: many derived
    entries (extracted facts, summaries, chunk embeddings) that carry one `source`
    key return as one hit per source. This is the report's "multi-key indexing",
    and the non-agent case is chunked-document search.

**Exit gate (M13E1):**
- hybrid recall-all@5 on LongMemEval-S beats both BM25-only and vector-only;
- BM25-only is at least the harness's reference BM25;
- search p95 at 100K is within the M13E2 bound.

### 1.5 Live (M13C)

- **M13C0. Commit journal, design note first.**
  - **Proposal:** one derived **journal entry per commit** in the branch's system
    space: a header row (version, `committed_at`, later the attribution) and one row
    per changed key (key, operation, capability). These are ordinary rows written in
    the same commit. Forks inherit them by copy-on-write, and retention prunes them
    with their versions.
  - **The journal is the single source for both the change feed and attribution.**
  - **The design note must measure:**
    - the write amplification on the hot path, against the per-PR perf floors;
    - the bulk-commit case (Arrow import);
    - the journal must never store values: keys only.
- **M13C1. `changes` (#3733).**
  - Shape: `since_version`, `space`, `prefix` and `capability` filters, paged, in
    commit order, with each key's operation.
  - A `since_version` below the retained floor fails with the existing typed
    retained-history error (time-travel invariant #7).
- **M13C2. Waiting.**
  - A long-poll `changes` over IPC.
  - `wait_for` / `fresh` on `search` (search plan §10), so a memory written this
    turn is found next turn.
  - Tests with writers and readers in separate processes.
- **M13C3 (S6b). Auto-embedding as a change-feed consumer.**
  - A declared `vector` field with `embed: { model }`, embedded in the background,
    with freshness in `index.info`.
  - Model identity per index (hard rule 24; `embedding_model_mismatch` is
    documented but not yet built).
  - Embedding reuse by model and content hash, so a fork does not re-embed.
  - It lives in the small search-only intelligence crate the search plan's D5
    recommends. The change feed is exactly the input that crate needs, with no
    model call in the engine.
- **M13C4 (S5). Production HNSW.**
  - Auto-seal, a realistic threshold, and the indexed `as_of` path.
  - **Filtered search that does not under-return** (iterative scan, the lesson
    pgvector shipped a fix for).
  - A recall monitor against exact scan, and the latency-versus-size perf gate.
- **M13C5 (S7b). Event payload indexes,** so session history is searchable by
  field.

**Exit gate:**
- no missed or duplicated changes under multi-process load (a hammer or DST test);
- recall@10 ≥ 0.95 against exact scan at 1M vectors;
- M13E2 at 1M items.

### 1.6 Trust (M13D)

- **M13D1. Write attribution.**
  - Attribution is set once per session: on the database handle, with a CLI flag,
    or in the MCP server config. One canonical path, not a field on every mutation
    command.
  - It holds a `principal`, `agent` and `source`, recorded in the commit journal
    header.
  - Returned by `changes` and by the history commands.
  - Trust labels on memories need nothing new: they are indexed fields from 1.3.
  - The non-agent case is an audit trail.
- **M13D2 (M12F). Branch revert.**
  - A new commit that undoes a merge, with the strict-refusal tests M12F planned. It
    drops `branch_revert` from the absence guard.
  - This makes a consolidation run undoable: fork, consolidate, review the diff,
    merge, and revert if it was wrong.
- **M13D3. Erasure RFC.** The RFC must cover:
  - purging a key's history across versions and every branch that shares it by
    copy-on-write, including WAL, snapshots, index entries, derived vectors and
    journal rows;
  - event hash version 2, chained over a payload digest, so a payload can be
    redacted while `verify-chain` still passes;
  - an erasure record in the audit trail;
  - a purge-completeness test that byte-scans the database directory;
  - the COW reachability invariant (deletion needs reachability across all branches);
  - crypto-shredding, evaluated but not committed to.
  - It must also measure what delete plus opt-in `VersionRetention` pruning actually
    erases today, rather than assume it.
- **Erasure slices** follow the RFC, in a planned format window batched with the
  other `needs-format-change` issues.
- **Until then, Strata's docs do not pitch memory for personal data under erasure
  obligations.**

### Surfaces (M13F): parallel from now

- **M13F1. TypeScript client (#3734).**
  - Generated from the IDL like the Python SDK, so commands, envelopes and errors
    are identical.
  - Over IPC or a Node native binding, decided in the issue.
  - Prerequisite for the Claude Code memory mod and for JavaScript framework
    adapters.

### Layer B: optional memory library (separate package)

It starts after 1.3 and grows with each release. A sketch, to be planned in its own
repository once its home and name are decided.

- **B0 (on 1.3). Schemas as data conventions.** Each schema comes with the index
  declarations it needs:
  - **Episode:** a raw round or tool call, appended to the event log and mirrored as
    a JSON document with its event time.
  - **Fact:** `text`, `subject`, `valid_at`, `invalid_at`, `superseded_by`,
    `derived_from[]`, `confidence`, `source`.
  - **Entity:** a graph node.
  - **Procedure:** a skill document.
  - **MergeEvent:** a record of a consolidation run.
- **B1 (on 1.4). Reference pipelines.**
  - Add-only extraction through `inference generate`, with a local or cloud model.
  - Supersede, don't delete: set `invalid_at` and `superseded_by`.
  - Recall by hybrid search, current facts ranked above superseded ones (lookback
    still works).
  - Token budgets through `inference tokenize`.
- **B2 (on 1.5). Workers on the change feed.**
  - Asynchronous extraction.
  - A consolidation worker that runs **on a fork**, reports `branch diff-summary`,
    and merges or discards by eval. Each merge is recorded as a MergeEvent, and
    undone by revert once 1.6 ships.
- **B3. Entity and time.**
  - Entity linking into the graph, with recall boosted by the personalized PageRank
    that already ships.
  - Time-aware query rewriting.
- **B4. Adapters.**
  - A LangGraph store.
  - Mastra storage.
  - A backend for Anthropic's memory tool. It projects keys as files over the
    `delimiter` listing. An atomic rename needs either a `kv` move or a mixed batch,
    decided when B4 starts; manual transactions stay removed.
- **The reference consumer** is the Claude Code memory mod (search plan §10). It
  runs on B0–B2 and the TypeScript client, and is the source of the M13E5 eval set.

### Later: model stages (M13G, the search plan's S8)

- **M13G1. `rerank` inside `search`.** Needs a reranker model in the catalog
  (#3380).
- **M13G2. Time-aware query expansion.** This is the expansion with evidence behind
  it (LongMemEval's temporal questions). Generic expansion has little.

Each is enabled only where M13E1 or M13E4 shows a gain.

## Temporal memory on these primitives

How a bi-temporal memory (Graphiti's model) maps onto Strata, and when each query
shape becomes possible.

| Question | How it is asked | Available |
|---|---|---|
| What is true now | `filter: invalid_at` equals the open-interval sentinel (or `missing`) | 1.3 |
| What was true at date V | `filter: valid_at lte V, invalid_at gt V` | 1.3 |
| What did the agent know at time T | the same `search` with `as_of: T` | 1.3 filters, 1.4 ranking |
| Both at once | `as_of: T` plus the valid-at-V filter | 1.3 |
| What changed since T | `changes since_version` on a branch; `branch diff` across branches | 1.5 |
| Why does the agent believe X | `derived_from` tags → the episodes; `filter: derived_from in [E]` for the reverse | 1.3 |
| What was it before it changed | search without the current-only filter; weighted fusion ranks current above superseded | 1.4 |
| Who wrote this memory | the commit journal's attribution | 1.6 |

One consequence for layer B: filters are AND-only in 1.3 (search plan D2). So an
open interval stores a far-future `invalid_at` sentinel rather than leaving the
field missing; otherwise valid-at-V needs an OR. If a real query needs OR across
fields, that is D2's `any` group, decided then.

## What we will not build

- LLM-driven update or delete decisions in the engine.
- Importance scores, decay curves or "what to remember" policy in the core.
- A `memory.*` command family in the core.
- GraphRAG community summarization in the core.
- Automatic semantic merge of diverging memories. Key-level strict and source-wins
  merge stay as they are; supersession is layer B's job.
- Token budgets in the engine. They depend on a model's tokenizer (hard rule 23);
  layer B budgets with `inference tokenize`.
- A hosted memory service. Strata is embedded.
- Cross-machine sync. It is out of V1 scope; device sync over branches is a later
  research spike.
- Leaderboard claims without published per-question outputs.

## Decisions

Decided 2027-01-02: DM1, DM3, DM4. Open: DM2, DM5, DM6.

- **DM1. Boundary. Decided:** keep the core boundary and add layer B as a separate,
  optional package built only on public surfaces. The alternative, memory
  semantics in the core, fossilizes the parts the field keeps changing: Mem0
  reversed its write algorithm within a year, and Letta moved its memory to git
  files.
- **DM2. Layer B's home, language and name.** *Recommended:*
  - its own repository;
  - Python first, because the eval harness and the Python SDK exist today;
  - TypeScript after M13F1;
  - a codename until its name clears the Strata identity bar. It borrows Strata's
    surface but is not Strata, so not "strata-memory" by default.
- **DM3. Release map. Decided:** 1.3 Filter, 1.4 Rank, 1.5 Live, 1.6 Trust, with
  A3 allowed to slip. This supersedes the search plan's D6 split (which put BM25,
  HNSW and fusion together in 1.4). The search plan keeps owning each slice's
  design; this document owns order and gates.
- **DM4. Erasure. Decided:** the RFC in 1.6 planning; implementation in a planned
  format window batched with other format changes. Until it ships, Strata does not
  pitch memory for personal data under erasure obligations. The version tier is
  open: purge across shared history is systemic enough to be a 2.x candidate.
- **DM5. Which layer calls the model** (search plan D5). Revive a small search-only
  intelligence crate in 1.5, fed by the change feed. *Recommended:* it keeps the
  executor thin and the engine model-free.
- **DM6. Commit journal.** One journal serves both the change feed and attribution.
  *Recommended,* pending M13C0's write-amplification numbers.

## Risks

- **History versus erasure.** Default-on history without a purge is the largest
  legal risk for memory use. This is why DM4 is a design item in the plan, not
  left for later.
- **BM25 statistics and the journal are on the write path.** Both get a design note
  and a perf measurement before code.
- **Long context and agentic search keep raising the baselines.** The plan bets on
  retrieval, time and provenance primitives, which stay useful either way, not on
  extraction.
- **Public benchmarks are saturated and noisy.** Treat LoCoMo and LongMemEval-S as
  regression checks. BEAM, LongMemEval-M and the session eval set are the credible
  targets.
- **"Git for memory" can overpromise.** Branches give isolation, quarantine,
  experiments and undo. They do not decide whether two memories conflict, and the
  docs should say so.
