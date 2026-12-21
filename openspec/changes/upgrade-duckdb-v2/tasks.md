# Tasks

## 1. Phase 1: version matrix and feature probe

- [x] 1.1 Add a second guarded `ffi.cdef` block in `lua/duckdb/ffi.lua` holding only the v2 opaque handle types and the `duckdb_v2_tokenize_sql` signature, copied verbatim from the v2.0.1 `duckdb_v2.h`. Verify that `require("duckdb.ffi")` loads without error against both 1.5.x and 2.0.1.
- [x] 1.2 Add the `ffi.has_v2` probe (design D2). Add a test in `tests/plenary/ffi_cleanup_spec.lua` asserting `has_v2 == false` on 1.5 and `true` on 2.0. Verify that `tests/run_tests.sh` passes locally against the Homebrew 1.5.6 library.
- [x] 1.3 Convert `.github/workflows/tests.yml` to the `duckdb: ["1.5.4", "2.0.1"]` × OS matrix, downloading each version's official release asset on both Linux and macOS (D7). Read the 2.0.1 asset filenames from the release page. Verify that all four matrix cells pass on a pushed branch.
- [x] 1.4 Add a test helper that skips a spec when `has_v2` is false. Verify that a sample skipped spec is reported as pending, not failed, in the 1.5 cells.

## 2. Phase 1: 2.0 compatibility on the v1 API

- [x] 2.1 Add `DUCKDB_TYPE_TIMESTAMP_TZ_NS = 42`, statement types `COPY_DATABASE = 28`, `UPDATE_EXTENSIONS = 29`, `MERGE_INTO = 30`, and error types `DUCKDB_ERROR_DATA_CORRUPTION = 43`, `DUCKDB_ERROR_RESOURCE_IN_USE = 44` to the v1 enums in `ffi.lua`. Verify each value against the 2.0.1 `duckdb.h`, and verify that the suite still passes on 1.5.
- [x] 2.2 Render `TIMESTAMP_TZ_NS` in `extract_vector_value` (`query.lua:248`) with nine fractional digits, after checking the storage representation in `duckdb.h`. Render `SQLNULL` columns as NULL. Add specs for both scenarios in the `duckdb-runtime` spec, gated to 2.0. Verify they pass in the 2.0 cells.
- [x] 2.3 Implement session recovery (D4) on the session connection in `init.lua`/`query.lua`: after an error, probe, then `ROLLBACK` and notify. Add specs for "error inside an explicit transaction" (next query succeeds, notice shown) and "error outside a transaction" (no notice). Verify both pass on 1.5 and 2.0.
- [x] 2.4 Extend `health.lua` to report C API v2 availability, and to list the features that are off when it is missing. Verify by running `:checkhealth duckdb` against 1.5.6 and 2.0.1 and checking that the output matches the `duckdb-runtime` health scenarios.
- [x] 2.5 Document in `README.md` the supported versions (1.5.x and 2.0.x), the planned removal of 1.5 support after March 2027, and that session `.db` files written by 2.0 cannot be opened by 1.x. Verify that the README states all three.

## 3. Phase 2: tokenizer-based statement detection

- [x] 3.1 Add a module that lazily opens a private in-memory v2 instance and exposes `tokenize(text) -> { {type, start, len}, ... }`, closing the instance on `VimLeavePre` (D5). Declare the remaining v2 signatures it needs in the v2 `cdef` block. Add a unit spec that tokenizes `SELECT 'a;b'; -- c;` and checks the token types and offsets. Verify that it passes in the 2.0 cells and is skipped in the 1.5 cells.
- [x] 3.2 Switch statement-under-cursor detection in `scratch.lua` to token-based boundaries when `has_v2` is true, keeping the line scan as the fallback. Convert the byte offsets to buffer positions. Add specs to `scratch_spec.lua` for the three `sql-tokenizing` scenarios plus the 1.5 fallback. Verify that all pass in their matching cells.
- [x] 3.3 Add a spec showing that tokenizing leaves an open session transaction unchanged. Verify that it passes on 2.0.
- [x] 3.4 Document token-aware statement detection, and its 2.0 requirement, in `README.md`. Verify that the README states both.

## 4. Phase 3: v2 execution engine

- [x] 4.1 Add the `engine` setup option to `init.lua`, with validation and an error that names `"v1"` and `"v2"`, plus the once-per-session fallback warning when `has_v2` is false. Add `query.use_engine(name)` to `query.lua` (D6) and call it from setup; it swaps the module's public functions in place so every module that requires `duckdb.query` gets the selected engine. Add specs for the default, invalid-value and fallback scenarios. Verify that they pass on 1.5 and 2.0.
- [x] 4.2 Create `lua/duckdb/query_v2.lua` with `create_connection`, `close_connection` and synchronous `execute_query`, reusing `query.lua`'s value-formatting helpers by exporting them instead of copying them. Verify that `buffer_query_spec.lua` passes with `engine = "v2"`.
- [x] 4.3 Implement `execute_query_async` and `execute_query_with_params_async` on a `result_step` timer loop (D6), covering the WAITING, CHUNK, FINISHED and CANCELLED states. Add a spec that holds the editor responsive during a long query. Verify that it passes on the `v2` engine.
- [x] 4.4 Implement `interrupt` so that a cancelled query reports a cancelled outcome, not an error. Map `ERROR_RESOURCE_IN_USE` to a "connection busy" error. Add specs for both `query-engine` scenarios. Verify that they pass on the `v2` engine.
- [ ] 4.5 Implement progress reporting: set `enable_progress_bar` on each v2 connection, and poll `connection_progress_get` on each tick, echoing the percentage when it is ≥ 0 and has changed. Add a spec asserting that the reported values never decrease over a long scan. Verify that it passes on the `v2` engine.
- [ ] 4.6 Implement `execute_script_async` and `append_rows`. `append_rows` uses a `column_data_collection` plus `statement_add_collection` with `INSERT … SELECT`. Verify that `actions_spec.lua` and `stress_test_spec.lua` pass with `engine = "v2"`.
- [ ] 4.7 Run the full plenary suite once per engine in the 2.0 CI cells (add an `engine` axis, or a second test step). Verify that both runs produce identical pass sets, which satisfies "Engines return equivalent results".
- [ ] 4.8 Document the `engine` option, the restart requirement, the "unstable" label on C API v2, and the cancellation and progress behaviour in `README.md`. Verify that the documented `setup({ engine = "v2" })` example works as written.

## Workflow follow-up

- Archive the change after the project's review requirements are met.
- In the first release after March 2027, open a follow-up change that removes the 1.5 support: the `has_v2` fallbacks and the 1.5 CI cell.
