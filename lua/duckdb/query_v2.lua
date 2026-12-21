---@class DuckDBQueryV2
---Execution engine on DuckDB's C API v2 (libduckdb >= 2.0). `query.use_engine("v2")`
---copies each function here over the same-named `duckdb.query` function; any
---function not defined here keeps its v1 implementation.
---
---Results match v1's QueryResult exactly: v1 type ids, v1 statement types, the
---same "[CATEGORY] message" errors and the same value formatting (the formatters
---are query.lua's, shared through `query._format`).
local M = {}

local ffi = require("ffi")
local bit = require("bit")
local duckdb_ffi = require("duckdb.ffi")
local v2 = require("duckdb.v2")

local T = duckdb_ffi.types

-- Resolved per call, not captured at load: specs reload `duckdb.query` with
-- `package.loaded` cleared, and the NULL sentinel must be the live module's.
local function query_module()
  return require("duckdb.query")
end

-- ============================================================================
-- Errors
-- ============================================================================

---Consume a v2 error and format it as v1 does: "[CATEGORY] message".
---@param code integer DUCKDB_V2_ERROR
---@param err ffi.cdata* duckdb_v2_error_info_handle[1]
---@return string? message nil when code is NONE
---@return integer? code
local function take_error(code, err)
  local msg, c = v2.take_error(code, err)
  if not msg then
    return nil
  end
  local category = duckdb_ffi.v2_error_category[c]
  if category then
    msg = string.format("[%s] %s", category, msg)
  end
  return msg, c
end

-- ============================================================================
-- Logical type descriptors
-- ============================================================================

---Read parameter `index` of a logical type. The value is owned: the caller
---passes it to `destroy_value`.
---@return ffi.cdata* value duckdb_v2_value_handle[1]
---@return string? name nil for a positional parameter
local function get_param(logical, index)
  local name = ffi.new("duckdb_v2_identifier_t[1]")
  local value = ffi.new("duckdb_v2_value_handle[1]")
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local msg = v2.take_error(duckdb_ffi.C.duckdb_v2_logical_type_get_param(logical, index, name, value, err), err)
  if msg then
    error(msg)
  end
  local n = name[0].ptr ~= nil and ffi.string(name[0].ptr, name[0].len) or nil
  return value, n
end

local function destroy_value(value)
  duckdb_ffi.C.duckdb_v2_value_destroy(value)
end

local function param_count(logical)
  local out = ffi.new("idx_t[1]")
  duckdb_ffi.C.duckdb_v2_logical_type_get_param_count(logical, out, nil)
  return tonumber(out[0])
end

local function param_number(logical, index, ctype, getter)
  local value = get_param(logical, index)
  local out = ffi.new(ctype)
  duckdb_ffi.C[getter](value[0], out, nil)
  destroy_value(value)
  return tonumber(out[0])
end

local describe_type

---Describe the TYPE value at parameter `index` (a child type).
local function describe_param_type(logical, index)
  local value, name = get_param(logical, index)
  local child = ffi.new("duckdb_v2_logical_type_handle[1]")
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local msg = v2.take_error(duckdb_ffi.C.duckdb_v2_value_get_type(value[0], child, err), err)
  destroy_value(value)
  if msg then
    error(msg)
  end
  local desc = describe_type(child[0])
  duckdb_ffi.C.duckdb_v2_logical_type_destroy(child)
  return desc, name
end

---Build a Lua description of a logical type, once per result, so per-chunk
---readers make no type calls. The id is v1's (`duckdb_ffi.types`).
---@param logical ffi.cdata* duckdb_v2_logical_type_handle (borrowed)
---@return table desc
describe_type = function(logical)
  local raw = ffi.new("DUCKDB_V2_LOGICAL_TYPE_ID[1]")
  duckdb_ffi.C.duckdb_v2_logical_type_get_id(logical, raw, nil)
  local desc = { id = duckdb_ffi.v2_type_to_v1[tonumber(raw[0])] or T.INVALID }
  local id = desc.id

  if id == T.DECIMAL then
    -- Storage tiers by width are contract (duckdb_v2.h, vector_get_view).
    local width = param_number(logical, 0, "uint8_t[1]", "duckdb_v2_value_get_utinyint")
    desc.scale = param_number(logical, 1, "uint8_t[1]", "duckdb_v2_value_get_utinyint")
    desc.storage = width <= 4 and "int16_t*" or width <= 9 and "int32_t*" or width <= 18 and "int64_t*"
      or "duckdb_v2_hugeint_t*"
  elseif id == T.ENUM then
    local count = param_count(logical)
    local dict = {}
    for i = 0, count - 1 do
      local value = get_param(logical, i)
      local s = ffi.new("duckdb_v2_str[1]")
      duckdb_ffi.C.duckdb_v2_value_get_varchar(value[0], s, nil)
      dict[i] = ffi.string(s[0].ptr, s[0].len)
      destroy_value(value)
    end
    desc.dict = dict
    -- Index width by dictionary size is contract (duckdb_v2.h, vector_get_view).
    desc.storage = count <= 255 and "uint8_t*" or count <= 65535 and "uint16_t*" or "uint32_t*"
  elseif id == T.LIST then
    desc.child = describe_param_type(logical, 0)
  elseif id == T.ARRAY then
    desc.child = describe_param_type(logical, 0)
    desc.size = param_number(logical, 1, "int64_t[1]", "duckdb_v2_value_get_bigint")
  elseif id == T.MAP then
    desc.key = describe_param_type(logical, 0)
    desc.value = describe_param_type(logical, 1)
  elseif id == T.STRUCT then
    desc.fields = {}
    for i = 0, param_count(logical) - 1 do
      local child, name = describe_param_type(logical, i)
      desc.fields[i + 1] = { name = name or "", desc = child }
    end
  end
  return desc
end

-- Types read through a nested descriptor and rendered with render_value, as
-- v1's collect_result does for the same set.
local complex_types = {
  [T.LIST] = true,
  [T.ARRAY] = true,
  [T.STRUCT] = true,
  [T.MAP] = true,
  [T.ENUM] = true,
  [T.DECIMAL] = true,
}

-- ============================================================================
-- Vector readers
-- ============================================================================

local function vector_child(vector, index)
  local out = ffi.new("duckdb_v2_vector_handle[1]")
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local msg = v2.take_error(duckdb_ffi.C.duckdb_v2_vector_get_child(vector, index, out, err), err)
  if msg then
    error(msg)
  end
  return out[0]
end

---Leaf decoders: given the view's data pointer, return a function from a
---physical index to the formatted value. Output matches v1's
---extract_vector_value type for type.
local function leaf_decoder(desc, data)
  local id = desc.id
  local fmt = query_module()._format

  local function cast_number(ctype)
    local p = ffi.cast(ctype, data)
    return function(i)
      return tonumber(p[i])
    end
  end

  if id == T.BOOLEAN then
    local p = ffi.cast("bool*", data)
    return function(i)
      return p[i]
    end
  elseif id == T.TINYINT then
    return cast_number("int8_t*")
  elseif id == T.SMALLINT then
    return cast_number("int16_t*")
  elseif id == T.INTEGER then
    return cast_number("int32_t*")
  elseif id == T.BIGINT then
    return cast_number("int64_t*")
  elseif id == T.UTINYINT then
    return cast_number("uint8_t*")
  elseif id == T.USMALLINT then
    return cast_number("uint16_t*")
  elseif id == T.UINTEGER then
    return cast_number("uint32_t*")
  elseif id == T.UBIGINT then
    return cast_number("uint64_t*")
  elseif id == T.FLOAT then
    return cast_number("float*")
  elseif id == T.DOUBLE then
    return cast_number("double*")
  elseif id == T.VARCHAR or id == T.BLOB then
    local p = ffi.cast("duckdb_v2_bytes*", data)
    return function(i)
      local len = p[i].value.inlined.length
      if len <= 12 then
        return ffi.string(p[i].value.inlined.inlined, len)
      end
      return ffi.string(p[i].value.pointer.ptr, len)
    end
  elseif id == T.TIMESTAMP or id == T.TIMESTAMP_TZ then
    local p = ffi.cast("int64_t*", data)
    return function(i)
      return fmt.timestamp(tonumber(p[i]))
    end
  elseif id == T.TIMESTAMP_S or id == T.TIMESTAMP_MS or id == T.TIMESTAMP_NS or id == T.TIMESTAMP_TZ_NS then
    local per_second = id == T.TIMESTAMP_S and 1 or id == T.TIMESTAMP_MS and 1000 or 1000000000
    local p = ffi.cast("int64_t*", data)
    return function(i)
      return fmt.timestamp_scaled(p[i], per_second)
    end
  elseif id == T.DATE then
    local p = ffi.cast("int32_t*", data)
    return function(i)
      return fmt.date(tonumber(p[i]))
    end
  elseif id == T.TIME or id == T.TIME_TZ then
    -- TIME_TZ is read as v1 reads it: the packed 64-bit word as microseconds.
    local p = ffi.cast("int64_t*", data)
    return function(i)
      return fmt.time(tonumber(p[i]))
    end
  elseif id == T.INTERVAL then
    local p = ffi.cast("duckdb_v2_interval_t*", data)
    return function(i)
      return fmt.interval(p + i)
    end
  elseif id == T.HUGEINT then
    local p = ffi.cast("duckdb_v2_hugeint_t*", data)
    return function(i)
      return fmt.hugeint(p + i)
    end
  elseif id == T.UHUGEINT then
    local p = ffi.cast("duckdb_v2_uhugeint_t*", data)
    return function(i)
      return fmt.u128_to_decimal(p[i].upper, p[i].lower)
    end
  elseif id == T.UUID then
    -- Stored as a hugeint with the top bit flipped; see v1's UUID branch.
    local p = ffi.cast("duckdb_v2_hugeint_t*", data)
    return function(i)
      local hi = bit.bxor(ffi.cast("uint64_t", p[i].upper), 0x8000000000000000ULL)
      local hex = string.format("%016x%016x", hi, ffi.cast("uint64_t", p[i].lower))
      return string.format("%s-%s-%s-%s-%s", hex:sub(1, 8), hex:sub(9, 12), hex:sub(13, 16), hex:sub(17, 20),
        hex:sub(21, 32))
    end
  elseif id == T.DECIMAL then
    local p = ffi.cast(desc.storage, data)
    local wide = desc.storage == "duckdb_v2_hugeint_t*"
    return function(i)
      local int_str = wide and fmt.hugeint(p + i) or string.format("%d", p[i])
      return fmt.apply_decimal_scale(int_str, desc.scale)
    end
  elseif id == T.ENUM then
    local p = ffi.cast(desc.storage, data)
    return function(i)
      return desc.dict[tonumber(p[i])]
    end
  end

  local placeholder = string.format("[%s]", duckdb_ffi.type_names[id] or "UNKNOWN")
  return function()
    return placeholder
  end
end

local make_reader

---Build a reader for one vector of the current chunk: a function from a
---logical row to the value (nil for NULL). The vector is flattened first, so
---CONSTANT, DICTIONARY and compressed vectors need no special cases; the
---view's selection is still honoured in case flattening leaves one.
---@param vector ffi.cdata* duckdb_v2_vector_handle (borrowed from the chunk)
---@param desc table from describe_type
---@return fun(row: integer): any
make_reader = function(vector, desc)
  local C = duckdb_ffi.C
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local msg = v2.take_error(C.duckdb_v2_vector_flatten(vector, err), err)
  if msg then
    error(msg)
  end
  local view = ffi.new("duckdb_v2_vector_view[1]")
  msg = v2.take_error(C.duckdb_v2_vector_get_view(vector, view, err), err)
  if msg then
    error(msg)
  end
  local data, validity, sel = view[0].data, view[0].validity, view[0].sel
  local has_sel = sel ~= nil
  local has_validity = validity ~= nil

  -- Returns the physical index for a logical row, or nil when the row is NULL.
  -- Validity is one bit per physical row, 64 to a word; a set bit is valid.
  local function locate(row)
    local i = has_sel and sel[row] or row
    if has_validity then
      local word = validity[math.floor(i / 64)]
      if bit.band(bit.rshift(word, i % 64), 1ULL) == 0ULL then
        return nil
      end
    end
    return i
  end

  local id = desc.id
  local value_at
  if id == T.LIST or id == T.MAP then
    local entries = ffi.cast("duckdb_v2_list_entry*", data)
    local child = vector_child(vector, 0)
    if id == T.LIST then
      local read_child = make_reader(child, desc.child)
      value_at = function(i)
        local offset, length = tonumber(entries[i].offset), tonumber(entries[i].length)
        local out = { __kind = "list", n = length }
        for k = 0, length - 1 do
          out[k + 1] = read_child(offset + k)
        end
        return out
      end
    else
      -- A MAP's child is a STRUCT(key, value) vector of entries.
      local read_key = make_reader(vector_child(child, 0), desc.key)
      local read_value = make_reader(vector_child(child, 1), desc.value)
      value_at = function(i)
        local offset, length = tonumber(entries[i].offset), tonumber(entries[i].length)
        local out = { __kind = "map", n = length }
        for k = 0, length - 1 do
          out[k + 1] = { key = read_key(offset + k), value = read_value(offset + k) }
        end
        return out
      end
    end
  elseif id == T.ARRAY then
    local read_child = make_reader(vector_child(vector, 0), desc.child)
    local size = desc.size
    value_at = function(i)
      local out = { __kind = "list", n = size }
      for k = 0, size - 1 do
        out[k + 1] = read_child(i * size + k)
      end
      return out
    end
  elseif id == T.STRUCT then
    local readers = {}
    for f, field in ipairs(desc.fields) do
      readers[f] = make_reader(vector_child(vector, f - 1), field.desc)
    end
    value_at = function(i)
      local out = { __kind = "struct", fields = {} }
      for f, field in ipairs(desc.fields) do
        out.fields[f] = { name = field.name, value = readers[f](i) }
      end
      return out
    end
  else
    value_at = leaf_decoder(desc, data)
  end

  return function(row)
    local i = locate(row)
    if i == nil then
      return nil
    end
    return value_at(i)
  end
end

-- ============================================================================
-- Results
-- ============================================================================

---Read schema, rows and counts from an executed result. Does not destroy it.
---@param result ffi.cdata* duckdb_v2_result_handle
---@return QueryResult? result
---@return string? error
local function collect_result(result)
  local C = duckdb_ffi.C
  local q = query_module()
  local err = ffi.new("duckdb_v2_error_info_handle[1]")

  local stype = ffi.new("DUCKDB_V2_STATEMENT_TYPE[1]")
  local msg = take_error(C.duckdb_v2_result_get_statement_type(result, stype, err), err)
  if msg then
    return nil, msg
  end
  local rtype = ffi.new("DUCKDB_V2_RESULT_TYPE[1]")
  msg = take_error(C.duckdb_v2_result_get_result_type(result, rtype, err), err)
  if msg then
    return nil, msg
  end
  local schema = ffi.new("duckdb_v2_schema_handle[1]")
  msg = take_error(C.duckdb_v2_result_get_schema(result, schema, err), err)
  if msg then
    return nil, msg
  end

  local ok, out = pcall(function()
    local count = ffi.new("idx_t[1]")
    C.duckdb_v2_schema_get_count(schema[0], count, nil)
    local column_count = tonumber(count[0])

    local columns, descs = {}, {}
    local name = ffi.new("duckdb_v2_identifier_t[1]")
    local logical = ffi.new("duckdb_v2_logical_type_handle[1]")
    for col = 0, column_count - 1 do
      local m = take_error(C.duckdb_v2_schema_get_field(schema[0], col, name, logical, err), err)
      if m then
        error(m, 0)
      end
      columns[col + 1] = name[0].ptr ~= nil and ffi.string(name[0].ptr, name[0].len)
        or string.format("column_%d", col)
      descs[col + 1] = describe_type(logical[0])
    end

    local rows = {}
    local chunk = ffi.new("duckdb_v2_data_chunk_handle[1]")
    local size = ffi.new("idx_t[1]")
    local vector = ffi.new("duckdb_v2_vector_handle[1]")
    while true do
      local m = take_error(C.duckdb_v2_result_fetch_chunk(result, chunk, err), err)
      if m then
        error(m, 0)
      end
      if chunk[0] == nil then
        break
      end
      local chunk_ok, chunk_err = pcall(function()
        C.duckdb_v2_data_chunk_get_size(chunk[0], size, nil)
        local readers = {}
        for col = 0, column_count - 1 do
          C.duckdb_v2_data_chunk_get_vector(chunk[0], col, vector, nil)
          readers[col + 1] = make_reader(vector[0], descs[col + 1])
        end
        for row = 0, tonumber(size[0]) - 1 do
          local row_data = {}
          for col = 1, column_count do
            local value = readers[col](row)
            if value ~= nil and complex_types[descs[col].id] then
              value = q._render_value(value)
            end
            -- Explicit nil check: `value or NULL` would turn `false` into NULL.
            if value == nil then
              value = q.NULL
            end
            row_data[col] = value
          end
          rows[#rows + 1] = row_data
        end
      end)
      C.duckdb_v2_data_chunk_destroy(chunk)
      if not chunk_ok then
        error(chunk_err, 0)
      end
    end

    -- v1's duckdb_rows_changed is the Count cell of a CHANGED_ROWS result, else 0.
    local rows_changed = 0
    if tonumber(rtype[0]) == duckdb_ffi.v2_result_type.CHANGED_ROWS and rows[1] then
      rows_changed = tonumber(rows[1][1]) or 0
    end

    local st = tonumber(stype[0])
    return {
      columns = columns,
      rows = rows,
      row_count = #rows,
      column_count = column_count,
      rows_changed = rows_changed,
      statement_type = duckdb_ffi.v2_statement_type_to_v1[st] or st,
    }
  end)

  C.duckdb_v2_schema_destroy(schema)
  if not ok then
    return nil, tostring(out)
  end
  return out
end

-- ============================================================================
-- Connection management
-- ============================================================================

---Create a new DuckDB connection on C API v2
---@param path string? File path for a persistent database; nil opens in-memory
---@return DuckDBConnection? connection
---@return string? error
function M.create_connection(path)
  if not duckdb_ffi.has_v2 then
    return nil, "DuckDB C API v2 not available (needs libduckdb >= 2.0)"
  end
  local C = duckdb_ffi.C
  local env, env_err = v2.environment()
  if not env then
    return nil, env_err
  end

  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local instance = ffi.new("duckdb_v2_instance_handle[1]")
  local msg = take_error(C.duckdb_v2_instance_create(env, instance, err), err)
  if msg then
    return nil, "Failed to open DuckDB database: " .. msg
  end

  -- A v2 instance starts with no database attached. Attaching ":memory:" for
  -- nil gives the same default catalog ("memory") as v1's duckdb_open(NULL).
  local target = path or ":memory:"
  local path_str = ffi.new("duckdb_v2_str[1]", { { target, #target } })
  msg = take_error(C.duckdb_v2_instance_attach(instance[0], nil, path_str, nil, true, err), err)
  if msg then
    C.duckdb_v2_instance_destroy(instance)
    return nil, "Failed to open DuckDB database: " .. msg
  end

  local conn = ffi.new("duckdb_v2_connection_handle[1]")
  msg = take_error(C.duckdb_v2_connection_create(instance[0], conn, err), err)
  if msg then
    C.duckdb_v2_instance_destroy(instance)
    return nil, "Failed to create DuckDB connection: " .. msg
  end

  return {
    db = instance,
    conn = conn,
    temp_files = {},
    _closed = false,
  }
end

---Close a v2 connection and clean up temp files. Safe to call twice.
---@param connection DuckDBConnection
function M.close_connection(connection)
  if connection._closed then
    return
  end
  connection._closed = true

  if connection.temp_files then
    for _, filepath in ipairs(connection.temp_files) do
      pcall(os.remove, filepath)
    end
    connection.temp_files = {}
  end

  -- Connection first: the instance stays alive while a connection references it.
  if connection.conn then
    duckdb_ffi.C.duckdb_v2_connection_destroy(connection.conn)
    connection.conn = nil
  end
  if connection.db then
    duckdb_ffi.C.duckdb_v2_instance_destroy(connection.db)
    connection.db = nil
  end
end

-- ============================================================================
-- Execution
-- ============================================================================

---Parse `sql` and run every statement. Returns the result v1's duckdb_query
---returns, found by probing 2.0.1: the first row-producing statement's result
---if there is one, otherwise the last statement's. Empty SQL gives an empty
---result, not an error.
---@param connection DuckDBConnection
---@param sql string
---@return QueryResult? result
---@return string? error
---@return integer? code DUCKDB_V2_ERROR on failure
local function run_sql(connection, sql)
  local C = duckdb_ffi.C
  local conn = connection.conn[0]
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local iterator = ffi.new("duckdb_v2_statement_iterator_handle[1]")
  local msg, code = take_error(C.duckdb_v2_parse_sql(conn, sql, true, iterator, err), err)
  if msg then
    return nil, msg, code
  end

  local stmt = ffi.new("duckdb_v2_sql_statement_handle[1]")
  local result = ffi.new("duckdb_v2_result_handle[1]")
  local changed = ffi.new("idx_t[1]")
  local rtype = ffi.new("DUCKDB_V2_RESULT_TYPE[1]")
  local chosen, chosen_is_query
  while true do
    msg, code = take_error(C.duckdb_v2_statement_iterator_next(iterator[0], stmt, err), err)
    if msg or stmt[0] == nil then
      break
    end
    msg, code = take_error(C.duckdb_v2_statement_execute(conn, stmt[0], nil, nil, 0, result, err), err)
    C.duckdb_v2_sql_statement_destroy(stmt)
    if msg then
      break
    end

    -- A result must be consumed before the next statement may run on this
    -- connection. Once a row-producing result is chosen, later ones are only
    -- drained; before that, each is collected, since it may be the last.
    if chosen_is_query then
      msg, code = take_error(C.duckdb_v2_result_drain(result[0], changed, err), err)
    else
      C.duckdb_v2_result_get_result_type(result[0], rtype, nil)
      local collected, collect_err = collect_result(result[0])
      if collect_err then
        -- Errors are sticky, so drain reports the same code the fetch hit.
        code = tonumber(C.duckdb_v2_result_drain(result[0], changed, nil))
        msg = collect_err
      else
        chosen = collected
        chosen_is_query = tonumber(rtype[0]) == duckdb_ffi.v2_result_type.QUERY_RESULT
      end
    end
    C.duckdb_v2_result_destroy(result)
    if msg then
      break
    end
  end
  C.duckdb_v2_statement_iterator_destroy(iterator)

  if msg then
    return nil, msg, code
  end
  return chosen
    or { columns = {}, rows = {}, row_count = 0, column_count = 0, rows_changed = 0, statement_type = 0 }
end

local function check_connection(connection)
  if connection._closed or not connection.conn then
    return "Connection is closed"
  end
  return nil
end

---Execute a query synchronously on a v2 connection.
---@param connection DuckDBConnection
---@param query string SQL query
---@return QueryResult? result
---@return string? error
function M.execute_query(connection, query)
  local conn_err = check_connection(connection)
  if conn_err then
    return nil, conn_err
  end
  local result, err = run_sql(connection, query)
  return result, err
end

---After a failed statement, roll back the connection's explicit transaction if
---the failure left it aborted. Same protocol as v1: probe, then ROLLBACK.
---@param connection DuckDBConnection
---@return boolean rolled_back
function M.recover_aborted_transaction(connection)
  if check_connection(connection) then
    return false
  end
  local ok, _, code = run_sql(connection, "SELECT 1")
  if ok or code ~= duckdb_ffi.v2_error.DATABASE_TRANSACTION then
    return false
  end
  return run_sql(connection, "ROLLBACK") ~= nil
end

return M
