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

-- DUCKDB_V2_LOGICAL_TYPE_ID of VARCHAR (v1 numbers it 17).
local V2_VARCHAR = 25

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

---@class DuckDBV2Collector
---@field columns string[]
---@field descs table[] describe_type output per column
---@field rows any[][]
---@field rtype integer DUCKDB_V2_RESULT_TYPE
---@field stype integer DUCKDB_V2_STATEMENT_TYPE

---Read a result's metadata and start an empty row set. Chunks are added with
---`add_chunk` and the QueryResult built with `finish_collector`, so the
---blocking fetch loop and the stepping loop share one decoder. Types are
---described here, once per result; readers are built per chunk.
---@param result ffi.cdata* duckdb_v2_result_handle (borrowed)
---@return DuckDBV2Collector? collector
---@return string? error
local function open_collector(result)
  local C = duckdb_ffi.C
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
    local columns, descs = {}, {}
    local name = ffi.new("duckdb_v2_identifier_t[1]")
    local logical = ffi.new("duckdb_v2_logical_type_handle[1]")
    for col = 0, tonumber(count[0]) - 1 do
      local m = take_error(C.duckdb_v2_schema_get_field(schema[0], col, name, logical, err), err)
      if m then
        error(m, 0)
      end
      columns[col + 1] = name[0].ptr ~= nil and ffi.string(name[0].ptr, name[0].len)
        or string.format("column_%d", col)
      descs[col + 1] = describe_type(logical[0])
    end
    return {
      columns = columns,
      descs = descs,
      rows = {},
      rtype = tonumber(rtype[0]),
      stype = tonumber(stype[0]),
    }
  end)

  C.duckdb_v2_schema_destroy(schema)
  if not ok then
    return nil, tostring(out)
  end
  return out
end

---Decode one chunk's rows onto the collector. The chunk stays the caller's.
---@param collector DuckDBV2Collector
---@param chunk ffi.cdata* duckdb_v2_data_chunk_handle (borrowed)
---@return boolean ok
---@return string? error
local function add_chunk(collector, chunk)
  local C = duckdb_ffi.C
  local q = query_module()
  local ok, err = pcall(function()
    local size = ffi.new("idx_t[1]")
    local vector = ffi.new("duckdb_v2_vector_handle[1]")
    C.duckdb_v2_data_chunk_get_size(chunk, size, nil)
    local descs, rows = collector.descs, collector.rows
    local column_count = #descs
    local readers = {}
    for col = 0, column_count - 1 do
      C.duckdb_v2_data_chunk_get_vector(chunk, col, vector, nil)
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
  if not ok then
    return false, tostring(err)
  end
  return true
end

---@param collector DuckDBV2Collector
---@return QueryResult
local function finish_collector(collector)
  local rows = collector.rows
  -- v1's duckdb_rows_changed is the Count cell of a CHANGED_ROWS result, else 0.
  local rows_changed = 0
  if collector.rtype == duckdb_ffi.v2_result_type.CHANGED_ROWS and rows[1] then
    rows_changed = tonumber(rows[1][1]) or 0
  end
  return {
    columns = collector.columns,
    rows = rows,
    row_count = #rows,
    column_count = #collector.columns,
    rows_changed = rows_changed,
    statement_type = duckdb_ffi.v2_statement_type_to_v1[collector.stype] or collector.stype,
  }
end

---Read schema, rows and counts from an executed result, blocking until the
---stream ends. Does not destroy it.
---@param result ffi.cdata* duckdb_v2_result_handle
---@return QueryResult? result
---@return string? error
local function collect_result(result)
  local C = duckdb_ffi.C
  local collector, msg = open_collector(result)
  if not collector then
    return nil, msg
  end
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local chunk = ffi.new("duckdb_v2_data_chunk_handle[1]")
  while true do
    msg = take_error(C.duckdb_v2_result_fetch_chunk(result, chunk, err), err)
    if msg then
      return nil, msg
    end
    if chunk[0] == nil then
      break
    end
    local ok, chunk_err = add_chunk(collector, chunk[0])
    C.duckdb_v2_data_chunk_destroy(chunk)
    if not ok then
      return nil, chunk_err
    end
  end
  return finish_collector(collector)
end

-- ============================================================================
-- Connection management
-- ============================================================================

---Create a new DuckDB connection on C API v2
---@param path string? File path for a persistent database; nil opens in-memory
---@return DuckDBConnection? connection
---@return string? error
function M.create_connection(path)
  if not duckdb_ffi.lib then
    return nil, "DuckDB library not loaded"
  end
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

local BUSY_MESSAGE = "[RESOURCE_IN_USE] Connection busy: a query is already running on this connection"

---statement_execute with its error taken. ERROR_RESOURCE_IN_USE is mapped to
---the "connection busy" message here only: from this call it can only mean a
---statement still running on the connection, while elsewhere (attach, for
---one) the same code means something else.
---@param conn ffi.cdata* duckdb_v2_connection_handle
---@param statement ffi.cdata* duckdb_v2_sql_statement_handle[1], borrowed
---@param values ffi.cdata*? duckdb_v2_value_handle[count], borrowed
---@param count integer
---@param result ffi.cdata* duckdb_v2_result_handle[1] receiving the result
---@return string? error
---@return integer? code
local function execute_statement(conn, statement, values, count, result)
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local code = duckdb_ffi.C.duckdb_v2_statement_execute(conn, statement[0], nil, values, count, result, err)
  local msg, c = take_error(code, err)
  if c == duckdb_ffi.v2_error.RESOURCE_IN_USE then
    msg = BUSY_MESSAGE
  end
  return msg, c
end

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
    msg, code = execute_statement(conn, stmt, nil, 0, result)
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

-- ============================================================================
-- Asynchronous execution
-- ============================================================================

---Interrupt the query running on this connection. A no-op when none is.
---@param connection DuckDBConnection
function M.interrupt(connection)
  if connection.conn and not connection._closed then
    duckdb_ffi.C.duckdb_v2_connection_interrupt(connection.conn[0], nil)
  end
end

-- Upper bound on how long one timer tick keeps stepping while chunks keep
-- arriving, or while steps run query work on this thread.
local STEP_BUDGET_NS = 4e6

-- A WAITING step that took longer than this ran query work on this thread;
-- a shorter one only found the work running on DuckDB's threads. Measured on
-- DuckDB 2.0.1: 0.3 us for the second kind, 0.2-1.5 ms for the first.
local STEP_WORKED_NS = 5e4

-- DuckDB schedules a query's tasks when the result is created, and the first
-- step takes one if no worker thread has picked it up yet (a step is the
-- executor's ExecuteTask, as in DuckDB 2.0.1 capi_v2_result.cpp). The query then
-- runs on this thread in slices, 30x slower: a range() scan that takes 2.2 s
-- ran past 70 s. In a 2-CPU Linux container with a fresh database per query,
-- stepping at once lost the race in about 1 run in 30, a 5 ms delay in 1 in
-- 100, and 20 ms in none of 240.
local FIRST_STEP_DELAY_MS = 20

local uv = vim.uv or vim.loop

---Parse `sql` into its only statement. Like v1's duckdb_prepare, the async
---entry points refuse a script; execute_script_async runs those.
---@param connection DuckDBConnection
---@param sql string
---@return ffi.cdata*? statement duckdb_v2_sql_statement_handle[1], owned by the caller
---@return string? error
local function parse_single(connection, sql)
  local C = duckdb_ffi.C
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local iterator = ffi.new("duckdb_v2_statement_iterator_handle[1]")
  local msg = take_error(C.duckdb_v2_parse_sql(connection.conn[0], sql, true, iterator, err), err)
  if msg then
    return nil, msg
  end
  local first = ffi.new("duckdb_v2_sql_statement_handle[1]")
  local second = ffi.new("duckdb_v2_sql_statement_handle[1]")
  msg = take_error(C.duckdb_v2_statement_iterator_next(iterator[0], first, err), err)
  if not msg and first[0] ~= nil then
    msg = take_error(C.duckdb_v2_statement_iterator_next(iterator[0], second, err), err)
  end
  C.duckdb_v2_statement_iterator_destroy(iterator)

  if not msg and first[0] == nil then
    msg = "[INVALID_INPUT] No statement to prepare!"
  elseif not msg and second[0] ~= nil then
    msg = "[INVALID_INPUT] Cannot prepare multiple statements at once!"
  end
  if msg then
    C.duckdb_v2_sql_statement_destroy(second)
    C.duckdb_v2_sql_statement_destroy(first)
    return nil, msg
  end
  return first
end

---Build one owned value per entry of `values`: VARCHAR for a value, a VARCHAR
---NULL for nil or the NULL sentinel. v1 binds an untyped NULL, but the factory
---refuses the SQLNULL type id; a VARCHAR NULL casts to any parameter type.
---@param connection DuckDBConnection
---@param values any[]
---@param count integer
---@return ffi.cdata*? handles duckdb_v2_value_handle[count]; free with destroy_values
---@return string? error
local function make_values(connection, values, count)
  local C = duckdb_ffi.C
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local factory = ffi.new("duckdb_v2_factory_handle[1]")
  local msg = take_error(C.duckdb_v2_connection_get_factory(connection.conn[0], factory, err), err)
  if msg then
    return nil, msg
  end

  local handles = ffi.new("duckdb_v2_value_handle[?]", math.max(count, 1))
  local null_type = ffi.new("duckdb_v2_logical_type_handle[1]")
  local slot = ffi.new("duckdb_v2_value_handle[1]")
  local str = ffi.new("duckdb_v2_str[1]")
  local NULL = query_module().NULL
  for i = 1, count do
    local v = values[i]
    if v == nil or v == NULL then
      if null_type[0] == nil then
        msg = take_error(
          C.duckdb_v2_factory_create_type_from_id(factory[0], V2_VARCHAR, nil, nil, 0, null_type, err),
          err
        )
      end
      if not msg then
        msg = take_error(C.duckdb_v2_value_create_null(factory[0], null_type[0], slot, err), err)
      end
    else
      local s = tostring(v)
      str[0].ptr, str[0].len = s, #s
      msg = take_error(C.duckdb_v2_value_create_varchar(factory[0], str, slot, err), err)
    end
    if msg then
      msg = string.format("Failed to bind parameter %d: %s", i, msg)
      break
    end
    handles[i - 1] = slot[0]
  end
  C.duckdb_v2_logical_type_destroy(null_type)

  if msg then
    for i = 0, count - 1 do
      if handles[i] ~= nil then
        slot[0] = handles[i]
        C.duckdb_v2_value_destroy(slot)
      end
    end
    return nil, msg
  end
  return handles
end

local function destroy_values(handles, count)
  local slot = ffi.new("duckdb_v2_value_handle[1]")
  for i = 0, count - 1 do
    slot[0] = handles[i]
    duckdb_ffi.C.duckdb_v2_value_destroy(slot)
  end
end

---Execute `statement` and step its result from a libuv timer until it ends.
---Each tick steps while chunks keep arriving, up to STEP_BUDGET_NS, and yields
---on WAITING, so the editor stays responsive. Settles exactly once; the
---callback runs on the main loop. Prepare-time errors (binder, catalog) reach
---the callback before this returns.
---@param connection DuckDBConnection
---@param statement ffi.cdata* duckdb_v2_sql_statement_handle[1], borrowed
---@param values ffi.cdata*? duckdb_v2_value_handle[count], borrowed
---@param count integer
---@param callback fun(result: QueryResult?, err: string?)
---@param opts? { interval_ms?: integer, on_progress?: fun(percent: integer) }
---@return boolean started
local function drive_async(connection, statement, values, count, callback, opts)
  local C = duckdb_ffi.C
  local S = duckdb_ffi.v2_step_status
  local interval = (opts and opts.interval_ms) or 5
  local on_progress = opts and opts.on_progress
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local result = ffi.new("duckdb_v2_result_handle[1]")

  -- DuckDB publishes progress only with enable_progress_bar on. Its terminal
  -- bar is turned off too: it writes to the process's stdout, under the editor.
  if not connection._progress_enabled
    and run_sql(connection, "SET enable_progress_bar = true; SET enable_progress_bar_print = false")
  then
    connection._progress_enabled = true
  end

  local msg = execute_statement(connection.conn[0], statement, values, count, result)
  if msg then
    callback(nil, msg)
    return false
  end

  local collector, collect_err = open_collector(result[0])
  if not collector then
    C.duckdb_v2_result_destroy(result)
    callback(nil, collect_err)
    return false
  end

  local timer = uv.new_timer()
  local settled = false

  -- Called from the timer callback, a fast context: stop ticking at once, then
  -- release the result and run the callback on the main loop.
  local function settle(query_result, query_err)
    settled = true
    timer:stop()
    timer:close()
    vim.schedule(function()
      C.duckdb_v2_result_destroy(result)
      callback(query_result, query_err)
    end)
  end

  -- Reported in whole percents, and only upward: DuckDB's estimate can dip
  -- between pipelines, and a progress display that goes backwards misleads.
  local percent = ffi.new("double[1]")
  local rows_done, rows_total = ffi.new("uint64_t[1]"), ffi.new("uint64_t[1]")
  local reported = -1
  local function poll_progress()
    local code = C.duckdb_v2_connection_progress_get(connection.conn[0], percent, rows_done, rows_total, nil)
    if tonumber(code) ~= 0 then
      return
    end
    local whole = math.floor(percent[0])
    if whole > reported then
      reported = whole
      vim.schedule(function()
        on_progress(whole)
      end)
    end
  end

  local chunk = ffi.new("duckdb_v2_data_chunk_handle[1]")
  local status = ffi.new("DUCKDB_V2_RESULT_STEP_STATUS[1]")
  timer:start(FIRST_STEP_DELAY_MS, interval, function()
    if settled then
      return
    end
    if on_progress then
      poll_progress()
    end
    local deadline = uv.hrtime() + STEP_BUDGET_NS
    while true do
      local step_started = uv.hrtime()
      local step_err = take_error(C.duckdb_v2_result_step(result[0], chunk, status, err), err)
      if step_err then
        return settle(nil, step_err)
      end
      local s = tonumber(status[0])
      if s == S.CHUNK then
        local ok, chunk_err = add_chunk(collector, chunk[0])
        C.duckdb_v2_data_chunk_destroy(chunk)
        if not ok then
          return settle(nil, chunk_err)
        end
      elseif s == S.FINISHED then
        return settle(finish_collector(collector), nil)
      elseif s == S.CANCELLED then
        return settle(nil, query_module().CANCELLED)
      elseif uv.hrtime() - step_started < STEP_WORKED_NS then
        return -- WAITING: the work runs on DuckDB's threads; tick again later.
      end
      -- Otherwise WAITING after running work here. This thread then holds the
      -- query's task, and DuckDB's threads cannot take it over: ending the tick
      -- after one step left a range() scan at one slice per tick, which ran
      -- 70x slower than synchronous and timed out the async specs on Linux CI.
      if uv.hrtime() >= deadline then
        return
      end
    end
  end)
  return true
end

---Execute a query without blocking the Neovim event loop, stepping its result
---from a timer. Cancellable through the returned function or M.interrupt; a
---cancelled query calls back with `(nil, query.CANCELLED)`, not an error.
---While it runs, any other query on the connection fails "connection busy".
---@param connection DuckDBConnection
---@param query string One SQL statement
---@param callback fun(result: QueryResult?, err: string?) Invoked on completion
---@param opts? { interval_ms?: integer, on_progress?: fun(percent: integer) } interval_ms: timer period
---(default 5). on_progress: called on the main loop with each new whole percent,
---never decreasing, while DuckDB can estimate progress.
---@return fun()|nil cancel Interrupts the in-flight query, or nil if setup failed
function M.execute_query_async(connection, query, callback, opts)
  local conn_err = check_connection(connection)
  if conn_err then
    callback(nil, conn_err)
    return nil
  end
  local statement, parse_err = parse_single(connection, query)
  if not statement then
    callback(nil, parse_err)
    return nil
  end
  -- The statement is copied on execute, so it can go as soon as that returns.
  local started = drive_async(connection, statement, nil, 0, callback, opts)
  duckdb_ffi.C.duckdb_v2_sql_statement_destroy(statement)
  if not started then
    return nil
  end
  return function()
    M.interrupt(connection)
  end
end

---Execute a parameterized query without blocking the Neovim event loop.
---`values` bind positionally ($1..$N or ?) as VARCHAR, which DuckDB casts to
---each parameter's type; nil or the NULL sentinel binds SQL NULL. The number
---of values must match the statement's parameter count.
---@param connection DuckDBConnection
---@param query string One SQL statement containing parameters
---@param values table<any> Positional parameter values (1-based)
---@param callback fun(result: QueryResult?, err: string?) Invoked on completion
---@param opts? { interval_ms?: integer, on_progress?: fun(percent: integer) } As execute_query_async
---@return fun()|nil cancel Interrupts the in-flight query, or nil on setup failure
function M.execute_query_with_params_async(connection, query, values, callback, opts)
  local C = duckdb_ffi.C
  local conn_err = check_connection(connection)
  if conn_err then
    callback(nil, conn_err)
    return nil
  end
  local statement, parse_err = parse_single(connection, query)
  if not statement then
    callback(nil, parse_err)
    return nil
  end

  local out = ffi.new("idx_t[1]")
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local msg = take_error(C.duckdb_v2_sql_statement_get_parameter_count(statement[0], out, err), err)
  local nparams = tonumber(out[0])
  if not msg and nparams ~= #values then
    msg = string.format("Query has %d parameter(s) but %d value(s) supplied", nparams, #values)
  end
  local handles
  if not msg then
    handles, msg = make_values(connection, values, nparams)
  end
  if msg then
    C.duckdb_v2_sql_statement_destroy(statement)
    callback(nil, msg)
    return nil
  end

  -- Values and statement are copied in on execute, so both go once it returns.
  local started = drive_async(connection, statement, nparams > 0 and handles or nil, nparams, callback, opts)
  destroy_values(handles, nparams)
  C.duckdb_v2_sql_statement_destroy(statement)
  if not started then
    return nil
  end
  return function()
    M.interrupt(connection)
  end
end

---Parse `script` into all of its statements up front, so a syntax error in any
---of them stops the script before the first runs, as v1's
---duckdb_extract_statements does.
---@param connection DuckDBConnection
---@param script string
---@return ffi.cdata*[]? statements duckdb_v2_sql_statement_handle[1] each, owned by the caller
---@return string? error
local function parse_all(connection, script)
  local C = duckdb_ffi.C
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local iterator = ffi.new("duckdb_v2_statement_iterator_handle[1]")
  local msg = take_error(C.duckdb_v2_parse_sql(connection.conn[0], script, true, iterator, err), err)
  if msg then
    return nil, msg
  end
  local statements = {}
  while true do
    local stmt = ffi.new("duckdb_v2_sql_statement_handle[1]")
    msg = take_error(C.duckdb_v2_statement_iterator_next(iterator[0], stmt, err), err)
    if msg or stmt[0] == nil then
      break
    end
    statements[#statements + 1] = stmt
  end
  C.duckdb_v2_statement_iterator_destroy(iterator)
  if msg then
    for _, stmt in ipairs(statements) do
      C.duckdb_v2_sql_statement_destroy(stmt)
    end
    return nil, msg
  end
  return statements
end

---Execute a multi-statement SQL script without blocking the Neovim event loop.
---Statements run in order, each starting once the previous one finishes, so
---earlier DDL and DML are visible to later statements. The callback receives
---the last statement's result; the first failure stops the script. A
---cancelled statement stops it too, calling back with `query.CANCELLED`.
---@param connection DuckDBConnection
---@param script string One or more `;`-separated SQL statements
---@param callback fun(result: QueryResult?, err: string?, info: { statement_count: integer, executed: integer }?)
---@param opts? { interval_ms?: integer, on_progress?: fun(percent: integer) } As execute_query_async; progress
---restarts at each statement.
---@return fun()|nil cancel Interrupts the in-flight statement, or nil on setup failure
function M.execute_script_async(connection, script, callback, opts)
  local C = duckdb_ffi.C
  local conn_err = check_connection(connection)
  if conn_err then
    callback(nil, conn_err)
    return nil
  end
  local statements, parse_err = parse_all(connection, script)
  if not statements then
    callback(nil, parse_err)
    return nil
  end
  local count = #statements
  if count == 0 then
    callback(nil, "[INVALID_INPUT] No statement to prepare!")
    return nil
  end

  local function destroy_from(index)
    for i = index, count do
      C.duckdb_v2_sql_statement_destroy(statements[i])
    end
  end

  local function run_statement(index)
    -- drive_async may call back before it returns (an error at execute), so the
    -- callback frees only the statements after this one; this one is freed
    -- once drive_async returns, the statement having been copied on execute.
    drive_async(connection, statements[index], nil, 0, function(result, err)
      if err then
        destroy_from(index + 1)
        callback(nil, err, { statement_count = count, executed = index - 1 })
      elseif index < count then
        run_statement(index + 1)
      else
        callback(result, nil, { statement_count = count, executed = count })
      end
    end, opts)
    C.duckdb_v2_sql_statement_destroy(statements[index])
  end

  run_statement(1)
  return function()
    M.interrupt(connection)
  end
end

-- ============================================================================
-- Bulk insert
-- ============================================================================

-- Rows written per chunk: DuckDB's standard vector size.
local APPEND_CHUNK_ROWS = 2048

-- The name the INSERT reads the bound collection by.
local APPEND_SOURCE = "__duckdb_append_rows"

---Whether `s` is well-formed UTF-8: no overlong forms, surrogates, or code
---points above U+10FFFF. vim.iconv cannot check this; from UTF-8 to UTF-8 it
---returns nil for valid input too.
---@param s string
---@return boolean
local function valid_utf8(s)
  local i, n = 1, #s
  while i <= n do
    local c = s:byte(i)
    local len
    local lo, hi = 0x80, 0xBF
    if c < 0x80 then
      len = 1
    elseif c >= 0xC2 and c <= 0xDF then
      len = 2
    elseif c >= 0xE0 and c <= 0xEF then
      len = 3
      lo = c == 0xE0 and 0xA0 or 0x80
      hi = c == 0xED and 0x9F or 0xBF
    elseif c >= 0xF0 and c <= 0xF4 then
      len = 4
      lo = c == 0xF0 and 0x90 or 0x80
      hi = c == 0xF4 and 0x8F or 0xBF
    else
      return false
    end
    if i + len - 1 > n then
      return false
    end
    for j = i + 1, i + len - 1 do
      local b = s:byte(j)
      -- Only the second byte has a narrowed range.
      local min, max = 0x80, 0xBF
      if j == i + 1 then
        min, max = lo, hi
      end
      if b < min or b > max then
        return false
      end
    end
    i = i + len
  end
  return true
end

---Write `rows[first .. first + n - 1]` into a new all-VARCHAR chunk and append
---it to the collection. Strings of 12 bytes or fewer are inlined in the
---duckdb_v2_bytes slot; longer ones are copied into the vector's arena.
---@return string? error
local function append_chunk(factory, types, width, collection, state, rows, first, n)
  local C = duckdb_ffi.C
  local NULL = query_module().NULL
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local chunk = ffi.new("duckdb_v2_data_chunk_handle[1]")
  local msg = take_error(C.duckdb_v2_data_chunk_create(factory, types, width, chunk, err), err)
  if msg then
    return msg
  end

  local vector = ffi.new("duckdb_v2_vector_handle[1]")
  local data = ffi.new("void*[1]")
  local arena = ffi.new("duckdb_v2_arena_handle[1]")
  local bytes_ptr = ffi.new("uint8_t*[1]")
  for col = 0, width - 1 do
    msg = take_error(C.duckdb_v2_data_chunk_get_vector(chunk[0], col, vector, err), err)
      or take_error(C.duckdb_v2_vector_set_size(vector[0], n, err), err)
      or take_error(C.duckdb_v2_vector_get_data_mutable(vector[0], data, err), err)
      or take_error(C.duckdb_v2_vector_get_arena(vector[0], arena, err), err)
    if msg then
      break
    end
    local slots = ffi.cast("duckdb_v2_bytes *", data[0])
    for i = 0, n - 1 do
      local row = rows[first + i]
      local cell = row[col + 1]
      if cell == nil or cell == NULL then
        msg = take_error(C.duckdb_v2_vector_set_null(vector[0], i, err), err)
      else
        local s = tostring(cell)
        local len = #s
        -- The collection copies text without validating it; v1's appender
        -- rejected invalid UTF-8, so this does too.
        if s:find("[\128-\255]") and not valid_utf8(s) then
          msg = string.format("Invalid UTF-8 in row %d, column %d", first + i, col + 1)
        elseif len <= 12 then
          local slot = slots[i].value.inlined
          ffi.fill(slot.inlined, 12)
          slot.length = len
          ffi.copy(slot.inlined, s, len)
        else
          msg = take_error(C.duckdb_v2_arena_allocate(arena[0], len, bytes_ptr, err), err)
          if not msg then
            ffi.copy(bytes_ptr[0], s, len)
            local slot = slots[i].value.pointer
            slot.length = len
            ffi.copy(slot.prefix, s, 4)
            slot.ptr = ffi.cast("char *", bytes_ptr[0])
          end
        end
      end
      if msg then
        break
      end
    end
    if msg then
      break
    end
  end

  if not msg then
    msg = take_error(C.duckdb_v2_column_data_collection_append(collection, state, chunk[0], err), err)
  end
  C.duckdb_v2_data_chunk_destroy(chunk)
  return msg
end

---Bulk-insert rows into an existing table. v2 has no appender: the rows are
---written into a column data collection of VARCHAR columns, which an
---`INSERT INTO table SELECT * FROM <collection>` reads, DuckDB casting each
---column to the table's type. A nil or the NULL sentinel inserts SQL NULL.
---Every row must have as many cells as the table has columns.
---@param connection DuckDBConnection
---@param table_name string Existing target table, unqualified
---@param rows table<table> Array of rows; each row an array of cell values
---@return integer? appended Number of rows appended, or nil on error
---@return string? error
function M.append_rows(connection, table_name, rows)
  local C = duckdb_ffi.C
  local conn_err = check_connection(connection)
  if conn_err then
    return nil, conn_err
  end
  local target = '"' .. table_name:gsub('"', '""') .. '"'
  local width = rows[1] and #rows[1] or 0
  if #rows == 0 then
    -- No collection can have zero columns. Probe instead, so a missing table
    -- still fails as it does through v1's appender.
    local _, probe_err = run_sql(connection, "SELECT * FROM " .. target .. " LIMIT 0")
    if probe_err then
      return nil, probe_err
    end
    return 0
  end
  for i, row in ipairs(rows) do
    if #row ~= width or width == 0 then
      return nil, string.format("Row %d has %d values; row 1 has %d", i, #row, width)
    end
  end

  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local factory = ffi.new("duckdb_v2_factory_handle[1]")
  local varchar = ffi.new("duckdb_v2_logical_type_handle[1]")
  local collection = ffi.new("duckdb_v2_column_data_collection_handle[1]")
  local state = ffi.new("duckdb_v2_column_data_collection_append_state_handle[1]")
  local types = ffi.new("duckdb_v2_logical_type_handle[?]", width)
  local msg = take_error(C.duckdb_v2_connection_get_factory(connection.conn[0], factory, err), err)
    or take_error(C.duckdb_v2_factory_create_type_from_id(factory[0], V2_VARCHAR, nil, nil, 0, varchar, err), err)
  if not msg then
    for i = 0, width - 1 do
      types[i] = varchar[0]
    end
    msg = take_error(C.duckdb_v2_column_data_collection_create(factory[0], types, width, collection, err), err)
      or take_error(C.duckdb_v2_column_data_collection_append_state_create(collection[0], state, err), err)
  end

  local first = 1
  while not msg and first <= #rows do
    local n = math.min(APPEND_CHUNK_ROWS, #rows - first + 1)
    msg = append_chunk(factory[0], types, width, collection[0], state[0], rows, first, n)
    first = first + n
  end

  if not msg then
    local statement
    statement, msg = parse_single(connection, "INSERT INTO " .. target .. " SELECT * FROM " .. APPEND_SOURCE)
    if statement then
      local name = ffi.new("duckdb_v2_identifier_t[1]", { { APPEND_SOURCE, #APPEND_SOURCE } })
      msg = take_error(C.duckdb_v2_statement_add_collection(statement[0], name, collection[0], nil, 0, err), err)
      if not msg then
        local result = ffi.new("duckdb_v2_result_handle[1]")
        msg = execute_statement(connection.conn[0], statement, nil, 0, result)
        if not msg then
          local changed = ffi.new("idx_t[1]")
          msg = take_error(C.duckdb_v2_result_drain(result[0], changed, err), err)
          C.duckdb_v2_result_destroy(result)
        end
      end
      C.duckdb_v2_sql_statement_destroy(statement)
    end
  end

  -- The statement borrowed the collection, so the collection goes last.
  C.duckdb_v2_column_data_collection_append_state_destroy(state)
  C.duckdb_v2_column_data_collection_destroy(collection)
  C.duckdb_v2_logical_type_destroy(varchar)
  if msg then
    return nil, msg
  end
  return #rows, nil
end

return M
