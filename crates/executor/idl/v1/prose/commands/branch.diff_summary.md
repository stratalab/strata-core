---
summary: Count how many entities differ between two branches, per primitive and space.
mcp_description: Use this when the user wants to know how far two branches have drifted — how many keys, documents, vectors, events, or graph nodes/edges/ontology were added, removed, or modified — without listing them.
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
