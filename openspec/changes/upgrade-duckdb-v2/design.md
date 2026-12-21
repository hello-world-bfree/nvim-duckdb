# Design

## Context

See proposal.md (Why) for motivation. This section covers only the constraints that shape the approach.

- All C calls go through LuaJIT FFI. `lua/duckdb/ffi.lua` declares the v1 API in a single `ffi.cdef` block, guarded so the block runs once (LuaJIT cannot redefine types), and loads the first `libduckdb` it finds. Nearly every call site is in `lua/duckdb/query.lua`. `health.lua` calls `duckdb_library_version` directly.
- From 1.5 to 2.0, the v1 C API changed only by adding 2 functions and some enum values. Every declaration that exists today still resolves against 2.0.1.
- C API v2 is exported from the same `libduckdb` 2.0. Its header is labelled "unstable", but that label is only in the header; the symbols are ordinary exports. v1 and v2 handles **cannot be mixed**: no function converts a `duckdb_connection` into a v2 connection or back. A query run on a v1 connection can never be stepped or monitored through v2.
- v2 has no appender. `append_rows` (`query.lua:1319`) would need a `column_data_collection` attached through `statement_add_collection`, followed by `INSERT … SELECT`.
- Async queries today use `drive_prepared_async` (`query.lua:761`). It runs a `vim.uv` timer that calls `duckdb_pending_execute_task`, then collects the result in one blocking `collect_result` call.
- Scratch statement detection (`scratch.lua:30-61`) scans outward from the cursor for lines that end in `;`.
- In 2.0, any error inside an explicit transaction aborts it. Several errors already did this in 1.5.

## Goals / Non-Goals

**Goals:**
- One plugin build that runs on whichever of 1.5 or 2.0 is installed, with no user configuration.
- v2 code isolated so that removing 1.5 support later means deleting probes and fallbacks, not untangling shared code paths.

**Non-Goals:**
- Using v2 log sinks or any v2 callback that DuckDB might invoke on its worker threads. LuaJIT callbacks are unsafe off the main thread, and nobody has checked which thread these run on.
- Placing diagnostics at error positions. v2 error info exposes only code, text and raw text; there is no position getter.
- Running the v1 and v2 engines side by side in one Neovim process on the same database.
- Making `"v2"` the default engine. Decide that in a later change, once C API v2 drops the "unstable" label.

## Decisions

### D1. Support 1.5 and 2.0 until the 1.5 LTS ends
Phase 1 targets both versions. Phases 2 and 3 are 2.0-only and are switched on by a runtime probe.
- *Rejected: require 2.0 now.* It breaks users on distro packages and on the 1.5 LTS (including Homebrew installs that have not upgraded), and the v1 ABI is stable enough that dual support costs only a CI matrix entry and a few probes.
- *Drop date:* the first plugin release after March 2027 removes the probes and the 1.5 CI job.

### D2. Detect features by symbol, not by version string
`ffi.lua` gets a second guarded `ffi.cdef` block for the v2 declarations the plugin uses. After the library loads, the plugin probes a sentinel symbol (`duckdb_v2_tokenize_sql`) with `pcall(function() return lib.duckdb_v2_tokenize_sql end)`. The result is exposed as `ffi.has_v2`. The 2 new v1 functions get the same probe if a task ends up using them.
- *Why symbols:* what matters is what the binary exports. Builds with patch suffixes (`v2.0.1-dev…`) break version-string parsing.
- *Why one sentinel:* v2 ships as a single unit. Probing all 632 functions would add load time and no extra safety.
- Declaring a v2 type in `ffi.cdef` against a 1.5 library is harmless: LuaJIT resolves a symbol only when it is first indexed.

### D3. New enum values are added unconditionally
Adding `DUCKDB_TYPE_TIMESTAMP_TZ_NS = 42`, statement types 28–30, and error types 43–44 to the v1 enum declarations is safe on 1.5, because 1.5 never returns those values. `extract_vector_value` gets a `TIMESTAMP_TZ_NS` branch, and `SQLNULL` (36) renders as NULL.

### D4. Session recovery: probe, then roll back
When a statement on the session connection fails, run `SELECT 1` on that connection. If the probe fails with `duckdb_result_error_type == DUCKDB_ERROR_TRANSACTION`, run `ROLLBACK` and send a one-line notice. Otherwise do nothing.
- *Rejected: `SET default_transaction_invalidation_policy = 'SYNTACTIC_ERRORS_DO_NOT_INVALIDATE'`.* The setting does not exist in 1.5, so it would need its own version gate. It also covers only syntactic errors.
- *Rejected: always `ROLLBACK` after an error.* `ROLLBACK` with no open transaction raises its own error, which the user would see.
- Only the session connection needs this. Ephemeral connections are discarded after each query.

### D5. Tokenizer on a private in-memory v2 instance
Tokenizing runs on a lazily opened in-memory v2 database. That instance has no catalog shared with user data, which satisfies the "does not touch user databases" requirement by construction, and it runs on the default `v1` engine too, because it shares no handles with it. The instance is closed on `VimLeavePre`.
`scratch.lua` tokenizes the whole buffer text. It uses the `TERMINATOR` tokens' byte offsets as statement boundaries and selects the span that contains the cursor's byte offset. If `ffi.has_v2` is false, it keeps the current line-based scan unchanged.
- *Rejected: a Lua SQL lexer.* It would duplicate DuckDB's grammar (dollar quoting, nested comments) and drift from it.
- *Rejected: `duckdb_extract_statements` (v1).* It needs a live connection and returns statements without source offsets, so it cannot locate the cursor.

### D6. v2 engine as a separate module, dispatched inside `query.lua`
A new `lua/duckdb/query_v2.lua` implements the same public functions as `query.lua` (`create_connection`, `execute_query[_async]`, `execute_query_with_params_async`, `execute_script_async`, `interrupt`, `append_rows`, …). `query.lua` keeps its v1 implementation and exposes `query.use_engine(name)`, which `init.lua` calls once at setup. When the engine is `"v2"`, `query.lua` replaces each public function on its own module table with the `query_v2` version. The dispatch must live in `query.lua` because `init`, `ui`, `actions`, `validate`, `stats` and `telescope` each call `require("duckdb.query")` directly; swapping a reference held by `init.lua` would leave those six modules on v1. Value-formatting helpers stay in `query.lua` and are exported for `query_v2` to reuse. **Changing the engine requires restarting Neovim**, because handles from one API cannot serve the other.
- *Async loop:* a `vim.uv` timer calls `duckdb_v2_result_step`, which does not block. `CHUNK` appends rows, `WAITING` yields until the next tick, `FINISHED` renders, and `CANCELLED` reports cancellation. This replaces both the pending-task loop and the blocking `collect_result`.
- *Progress:* run `SET enable_progress_bar = true` on each v2 connection. Each tick reads `connection_progress_get` and calls `nvim_echo` when the value is ≥ 0 and has changed.
- *Busy connection:* v2 itself rejects a second running statement with `ERROR_RESOURCE_IN_USE`. The plugin maps that error to a "connection busy" message and does not queue the query.
- *Parameters:* bind positionally, matching the v1 path. Named `$name` binding is out of scope.
- *Append:* build a `column_data_collection`, attach it with `statement_add_collection`, and run `INSERT INTO t SELECT * FROM <collection>`.
- *Rejected: a hybrid where v1 executes and v2 monitors.* The handle types cannot be bridged.
- *Rejected: switching engines per query.* Each engine would need its own handle to the session file, and DuckDB allows only one read-write process attachment per database file.

### D7. CI matrix over DuckDB versions
`tests.yml` gets a `duckdb: ["1.5.4", "2.0.1"]` axis crossed with the existing OS axis. Each cell downloads the official release asset for its version: `libduckdb-<os>-<arch>.zip` for 1.5, and the `duckdb-shared-libs-*.tar.gz` bundle for 2.0. macOS also downloads the asset instead of using `brew install`, which would always install the newest version. The test suite runs unchanged in every cell. Specs that only apply to v2 are skipped when `has_v2` is false.

## Risks / Trade-offs

- [C API v2 changes shape in 2.1] → `"v1"` stays the default and v2 is opt-in, so a breaking 2.1 affects only users who opted in. Pin the CI v2 cell to 2.0.1 and add 2.1 deliberately.
- [Two engines double the test burden] → `query_v2.lua` must pass the existing `buffer_query_spec`/`stress_test_spec` suites unchanged (the "Engines return equivalent results" requirement). Engine-specific tests cover only progress, cancellation and the busy connection.
- [`SELECT 1` probe adds a round trip after every session error] → Errors are rare and the probe runs in microseconds on an idle connection.
- [Session `.db` written by 2.0 cannot be opened by 1.x] → Outside the plugin's control. Document it in the README.
- [The tokenizer instance costs memory even when unused] → Open it lazily on the first scratch run. An empty in-memory database is small.
- [Removing 1.5 support later leaves dead fallbacks] → Every fallback branches on `ffi.has_v2`. Searching for that one name finds them all.

## Migration Plan

No user action is needed. The defaults keep current behaviour. Phases ship as separate releases (1, then 2, then 3), and each is reverted by reverting its commits. Users opt into Phase 3 by setting `engine = "v2"` and restarting Neovim.

## Open Questions

- How `TIMESTAMP_TZ_NS` values are stored in a vector (expected: an int64 of nanoseconds since the epoch, as `TIMESTAMP_NS` is). Check the 2.0.1 `duckdb.h` comment while implementing task 2.2. The answer changes only the formatting code, not the approach.
- The exact filename of the 2.0.1 shared-library asset for each platform. Read it from the release page while implementing task 1.3.
