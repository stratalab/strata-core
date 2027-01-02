---
title: "Count branch differences"
description: "Count how many entities differ between two branches, per primitive and space."
source: strata-core@1.2.9
section: branch
---

Counts the authored entities that differ between two branches, grouped by
capability and space: how many are `added` on `branch_b`, `removed` relative to
`branch_a`, and `modified` on both sides. It is the same comparison as
`branch.diff`, directional from `branch_a` to `branch_b`, and its counts are
exactly the lengths of the lists `branch.diff` would report; only capabilities
and spaces with at least one difference appear.

The summary holds the counts, never the entities, and reads each branch a page
at a time, so its memory and output stay small however far two branches have
drifted. It still reads every entity of both branches, so its time grows with
the branches, not with the difference. Use `branch.diff` to see which entities
changed.

Derived rows (search and vector indexes, graph reverse maps) are omitted. A
graph or space whose deletion is still being swept on a branch compares as
absent on that branch, exactly as a deleted one does. A missing branch is
rejected with `not_found.engine.branch`.

Status commands return a scalar or compact status payload and do not mutate database state.

## Examples

Count how far a fork has drifted from the branch it came from.

### CLI

```console
$ strata kv put config base
created config
$ strata kv put stale old
created stale
$ strata branch fork default experiment
forked experiment from default
$ strata command run --command-json '{"branch":"experiment","key":"Y29uZmln","type":"kv_put","value":"dHVuZWQ="}'  # modify an entry on the fork
updated config
$ strata command run --command-json '{"branch":"experiment","key":"ZnJlc2g=","type":"kv_put","value":"bmV3"}'  # add one
created fresh
$ strata command run --command-json '{"branch":"experiment","key":"c3RhbGU=","type":"kv_delete"}'  # and remove one
deleted stale
$ strata branch diff-summary default experiment  # one added, one removed, one modified, without listing them
branch_a  default
branch_b  experiment
spaces
  ADDED  CAPABILITY  MODIFIED  REMOVED  SPACE
      1  kv                 1        1  default
```

### Wire

```json
{"key":"Y29uZmln","type":"kv_put","value":"YmFzZQ=="}
{"key":"c3RhbGU=","type":"kv_put","value":"b2xk"}
{"branch":"experiment","source":"default","type":"branch_fork_current"}
{"branch":"experiment","key":"Y29uZmln","type":"kv_put","value":"dHVuZWQ="}
{"branch":"experiment","key":"ZnJlc2g=","type":"kv_put","value":"bmV3"}
{"branch":"experiment","key":"c3RhbGU=","type":"kv_delete"}
{"branch_a":"default","branch_b":"experiment","type":"branch_diff_summary"}
```

## Parameters

| Name | Type | Required | Description |
|---|---|---|---|
| `at_timestamp` | `integer` | no | Optional read-as-of commit timestamp: compare each branch as of the `timestamp` from `history` output (a commit-timeline position, not the `version`). |
| `branch_a` | `string` | yes | The first branch (the `A` side). |
| `branch_b` | `string` | yes | The second branch (the `B` side). |

## Returns

`StatusResponse<BranchComparisonSummaryItem>`.

## Errors

- [`failed_precondition.engine.runtime_closed`](https://stratadb.org/e/failed_precondition.engine.runtime_closed)
- [`not_found.engine.branch`](https://stratadb.org/e/not_found.engine.branch)
- [`invalid_argument.engine.branch_name`](https://stratadb.org/e/invalid_argument.engine.branch_name)
- [`invalid_argument.engine.branch_name_reserved`](https://stratadb.org/e/invalid_argument.engine.branch_name_reserved)

## Invocation

- CLI: `strata branch diff-summary`
- Wire type: `branch_diff_summary`
