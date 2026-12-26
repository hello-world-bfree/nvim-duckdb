# Design

## Context

See proposal.md - Why. The behaviour is implemented; this change records it in the spec.

## Decisions

- **`v1` marks a connection busy while it drives a pending result.** Every entry point that runs SQL on the connection checks the mark first and returns the same message as `v2`: `[RESOURCE_IN_USE] Connection busy: a query is already running on this connection`. The mark clears before the completion callback runs, so a script's next statement can start from that callback. Alternative rejected: queue the second query until the first ends. It hides the conflict from the caller and differs from `v2`, which refuses.
- **One message for both engines.** Callers and tests match a single text whatever the engine.

## Risks / Trade-offs

- [The busy mark lives in Lua, so a caller that reaches the C handle directly bypasses it] → The plugin exposes no such path; all SQL goes through the query module.
