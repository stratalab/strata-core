---
summary: Create a new empty root branch.
mcp_description: Use this when the user wants a fresh branch that shares no history with any existing branch. It cannot be merged with any branch that exists now; to work on a copy that merges back, use branch.fork.
---

Creates an empty root branch with no parent and no data. This is not a fork: the new branch starts from nothing, and its `parent` is null. Use `branch.fork` to start from an existing branch's data. Creating a name that already exists fails with `already_exists.engine.branch`; names reserved for engine control data are rejected.

A root branch shares no branch point with any branch that already exists, so `branch.merge` and `branch.preview` refuse to pair it with one (`invalid_argument.engine.branch_point`). `branch.diff` still compares it with any branch. Work meant to be merged back belongs on a fork.
