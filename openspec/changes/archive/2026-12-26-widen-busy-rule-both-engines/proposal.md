# Proposal

## Why

The `query-engine` spec requires the "connection busy" refusal on the `v2` engine only. The `v1` engine let a second query wait on the connection lock, which froze Neovim until the first query ended and then failed the first query with `Attempting to execute an unsuccessful or closed pending query result`. Commit 0e54063 gave `v1` the same refusal as `v2`, so the requirement now understates what both engines guarantee.

## What Changes

- The requirement "One running statement per connection" applies to both engines: a query started on a connection with a running statement fails at once with a "connection busy" error, and the running statement completes.
- No code changes: `v1` and `v2` already behave this way, and `tests/plenary/async_spec.lua` checks it on both.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `query-engine`: "One running statement per connection" drops its `v2`-only qualifier.

## Impact

- `openspec/specs/query-engine/spec.md` after archive.
- The README already documents the behaviour for both engines.
