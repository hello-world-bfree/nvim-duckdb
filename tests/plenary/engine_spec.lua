-- Engine selection through setup({ engine = ... }) and the fallback to v1 when
-- the loaded libduckdb has no C API v2.

local helpers = require('helpers')

describe('engine selection', function()
  local duckdb_ffi = require('duckdb.ffi')
  local query = require('duckdb.query')
  local real_notify = vim.notify
  local notes

  -- A fresh `duckdb` module, so its once-per-session warning flag starts unset.
  local function fresh_duckdb()
    package.loaded['duckdb'] = nil
    return require('duckdb')
  end

  local function run_select()
    local conn = assert(query.create_connection())
    local result, err = query.execute_query(conn, 'SELECT 42 AS answer')
    query.close_connection(conn)
    assert.is_nil(err)
    return result.rows[1][1]
  end

  before_each(function()
    notes = {}
    vim.notify = function(msg, level)
      table.insert(notes, { msg = msg, level = level })
    end
  end)

  after_each(function()
    vim.notify = real_notify
    query.use_engine('v1')
  end)

  it('uses the v1 engine by default', function()
    if not duckdb_ffi.lib then
      return pending('DuckDB library not available')
    end
    fresh_duckdb().setup({})
    assert.equals('v1', query.engine)
    assert.equals('42', tostring(run_select()))
    assert.same({}, notes)
  end)

  it('rejects an unknown engine with an error naming "v1" and "v2"', function()
    local duckdb = fresh_duckdb()
    duckdb.setup({ engine = 'v3' })
    assert.equals(1, #notes)
    assert.equals(vim.log.levels.ERROR, notes[1].level)
    assert.truthy(notes[1].msg:find('"v1"', 1, true))
    assert.truthy(notes[1].msg:find('"v2"', 1, true))
    assert.equals('v1', duckdb.config.engine)
    assert.equals('v1', query.engine)
  end)

  it('rejects an unknown engine in query.use_engine', function()
    assert.has_error(function()
      query.use_engine('v3')
    end)
    assert.equals('v1', query.engine)
  end)

  helpers.it_without_v2('falls back to v1 with exactly one warning when C API v2 is missing', function()
    if not duckdb_ffi.lib then
      return pending('DuckDB library not available')
    end
    local duckdb = fresh_duckdb()
    duckdb.setup({ engine = 'v2' })
    duckdb.setup({ engine = 'v2' })
    assert.equals('v1', query.engine)
    assert.equals('42', tostring(run_select()))
    assert.equals('42', tostring(run_select()))

    assert.equals(1, #notes)
    assert.equals(vim.log.levels.WARN, notes[1].level)
    assert.truthy(notes[1].msg:find('"v2" engine', 1, true))
    assert.truthy(notes[1].msg:find('"v1" engine', 1, true))
  end)

  helpers.it_v2('installs the v2 engine and restores v1 on request', function()
    local v1_execute = query.execute_query
    local duckdb = fresh_duckdb()
    duckdb.setup({ engine = 'v2' })
    assert.equals('v2', query.engine)
    assert.equals('42', tostring(run_select()))
    assert.same({}, notes)

    duckdb.setup({ engine = 'v1' })
    assert.equals('v1', query.engine)
    assert.equals(v1_execute, query.execute_query)
  end)
end)
