---Shared plumbing for DuckDB's C API v2 (libduckdb >= 2.0): the process-wide
---environment and error-info handling. Only call into this module when
---`require("duckdb.ffi").has_v2` is true.
---@class DuckDBV2
local M = {}

local ffi = require("ffi")
local duckdb_ffi = require("duckdb.ffi")

local env = nil

---Turn a DUCKDB_V2_ERROR return code into a message, consuming the error info.
---@param code integer DUCKDB_V2_ERROR returned by the call
---@param err_slot ffi.cdata* duckdb_v2_error_info_handle[1] passed to the call
---@return string? message nil when code is DUCKDB_V2_ERROR_NONE
---@return integer? code
function M.take_error(code, err_slot)
  code = tonumber(code)
  if code == duckdb_ffi.v2_error.NONE then
    return nil
  end
  local msg = string.format("DuckDB error %d", code)
  if err_slot ~= nil and err_slot[0] ~= nil then
    local text = ffi.new("duckdb_v2_str[1]")
    if duckdb_ffi.C.duckdb_v2_error_info_get_text(err_slot[0], text) == 0 and text[0].ptr ~= nil then
      msg = ffi.string(text[0].ptr, text[0].len)
    end
    duckdb_ffi.C.duckdb_v2_error_info_destroy(err_slot)
  end
  return msg, code
end

---The process-wide v2 environment, created on first use. The header asks for
---one environment per program; every v2 instance the plugin opens shares it.
---@return ffi.cdata*? env duckdb_v2_environment_handle
---@return string? error
function M.environment()
  if env then
    return env[0]
  end
  local out = ffi.new("duckdb_v2_environment_handle[1]")
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local msg = M.take_error(duckdb_ffi.C.duckdb_v2_environment_create(out, err), err)
  if msg then
    return nil, msg
  end
  env = out
  return env[0]
end

---Destroy the environment. DuckDB refuses while instances created through it
---are alive, so callers close their instances first.
function M.destroy_environment()
  if env then
    if tonumber(duckdb_ffi.C.duckdb_v2_environment_destroy(env)) == duckdb_ffi.v2_error.NONE then
      env = nil
    end
  end
end

---Open an in-memory instance and one connection to it.
---@return { instance: ffi.cdata*, conn: ffi.cdata* }? handles slots holding the handles
---@return string? error
function M.open_memory()
  local e, env_err = M.environment()
  if not e then
    return nil, env_err
  end
  local C = duckdb_ffi.C
  local instance = ffi.new("duckdb_v2_instance_handle[1]")
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local msg = M.take_error(C.duckdb_v2_instance_create(e, instance, err), err)
  if msg then
    return nil, msg
  end
  local conn = ffi.new("duckdb_v2_connection_handle[1]")
  msg = M.take_error(C.duckdb_v2_connection_create(instance[0], conn, err), err)
  if msg then
    C.duckdb_v2_instance_destroy(instance)
    return nil, msg
  end
  return { instance = instance, conn = conn }
end

---Destroy handles from open_memory. Safe to call twice.
---@param handles { instance: ffi.cdata*, conn: ffi.cdata* }
function M.close(handles)
  duckdb_ffi.C.duckdb_v2_connection_destroy(handles.conn)
  duckdb_ffi.C.duckdb_v2_instance_destroy(handles.instance)
end

return M
