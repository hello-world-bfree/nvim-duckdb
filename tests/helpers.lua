-- Shared helpers for plenary specs. minimal_init.lua puts tests/ on package.path,
-- so specs load this with `require('helpers')`.
local M = {}

---Declare a test that needs DuckDB's C API v2 (libduckdb >= 2.0).
---Against a library without it, the test is reported as pending instead of run:
---calling `pending()` inside an `it` would still count the test as a success.
---@param desc string
---@param fn function
function M.it_v2(desc, fn)
  if require('duckdb.ffi').has_v2 then
    it(desc, fn)
  else
    pending(desc .. ' (needs DuckDB C API v2)')
  end
end

---Declare a test of behaviour only the v2 engine has (DUCKDB_TEST_ENGINE=v2).
---On the v1 engine it is reported as pending with the suffix "(v2 engine only)",
---which tests/compare_engine_runs.lua relies on to excuse it from the
---identical-pass-set check.
---@param desc string
---@param fn function
function M.it_v2_engine(desc, fn)
  if require('duckdb.query').engine == 'v2' then
    it(desc, fn)
  else
    pending(desc .. ' (v2 engine only)')
  end
end

---Declare a test of the fallback used when C API v2 is missing (libduckdb 1.5).
---Against a library that has C API v2, the test is reported as pending.
---@param desc string
---@param fn function
function M.it_without_v2(desc, fn)
  if require('duckdb.ffi').has_v2 then
    pending(desc .. ' (runs only without DuckDB C API v2)')
  else
    it(desc, fn)
  end
end

---Major and minor version of the loaded libduckdb, or nil without a library.
---@return integer? major
---@return integer? minor
function M.duckdb_version()
  local duckdb_ffi = require('duckdb.ffi')
  if not duckdb_ffi.lib then
    return nil
  end
  local v = require('ffi').string(duckdb_ffi.C.duckdb_library_version())
  local major, minor = v:match('v?(%d+)%.(%d+)')
  return tonumber(major), tonumber(minor)
end

return M
