# Proposal

## Why

DuckDB 2.0.1 (released Nov 20, 2026) is the current release, and Homebrew already installs it. The plugin targets the 1.5 line, and its CI downloads a release asset (`libduckdb-linux-amd64.zip`) that 2.0 no longer publishes. 2.0 also ships C API v2 (`duckdb_v2_*`), which adds a SQL tokenizer, non-blocking result stepping, cancellation reported as a status, and thread-safe progress. The plugin currently works around the lack of all four.

DuckDB 1.5 is an LTS release supported until March 2027, and many users still run it. The plugin therefore has to run on both 1.5 and 2.0 until then.

## What Changes

**Phase 1: run on 2.0 through the v1 API, keeping 1.5 working**
- Add the enum values that 2.0 introduced to the FFI declarations: `DUCKDB_TYPE_TIMESTAMP_TZ_NS`, three statement types, and two error types.
- Render `TIMESTAMP_TZ_NS` columns. Render untyped `NULL` columns, which 2.0 reports as `SQLNULL`.
- Recover the persistent session connection after a failed statement inside an explicit transaction. In 2.0, any error aborts the transaction.
- Check at runtime which C API symbols the loaded library exports, so that code using 2.0-only functions is turned off on 1.5.
- Report the DuckDB version and C API v2 availability in `:checkhealth duckdb`.
- Test in CI against both 1.5.x and 2.0.1, using each version's release asset name.

**Phase 2: SQL tokenizer (2.0 only)**
- Find the statement under the cursor in the scratch buffer with the v2 tokenizer, so that a `;` inside a string literal or a comment no longer ends a statement. On 1.5, keep the current line-based detection.

**Phase 3: v2 execution engine (2.0 only, opt-in)**
- Add an `engine = "v1" | "v2"` option. The default stays `"v1"`.
- Under `"v2"`, run queries by stepping results without blocking. Report cancellation as a cancelled outcome, not an error. Expose query progress.
- When `engine = "v2"` is set but the library lacks C API v2, use `"v1"` and warn once.

**Removal planned for later (not part of this change):** drop 1.5 support in the first release after the 1.5 LTS ends in March 2027.

## Capabilities

### New Capabilities
- `duckdb-runtime`: which DuckDB library versions the plugin loads, how it detects optional C API features, how it renders the column types each version returns, how the session connection recovers from errors, and what health reporting shows.
- `sql-tokenizing`: how the plugin splits buffer text into SQL statements. Covers statement-under-cursor detection in the scratch buffer.
- `query-engine`: choosing the execution engine, running queries asynchronously, cancellation, and progress reporting.

### Modified Capabilities
None. `openspec/specs/` is empty.

## Impact

- **Code:** `lua/duckdb/ffi.lua` (enum values, v2 declarations, symbol probe), `lua/duckdb/query.lua` (type rendering, v2 engine beside `drive_prepared_async`), `lua/duckdb/init.lua` (config option, session recovery), `lua/duckdb/scratch.lua` (statement detection), `lua/duckdb/health.lua`.
- **CI:** `.github/workflows/tests.yml` becomes a version matrix.
- **Users:** no change by default. The v2 engine is opt-in.
- **Data:** a session `.db` file written by DuckDB 2.0 uses storage format v69, which 1.x cannot open. Users who downgrade lose access to that file. The plugin cannot prevent this, so the README documents it.
- **Dependencies:** none added. C API v2 is part of `libduckdb` 2.0.
