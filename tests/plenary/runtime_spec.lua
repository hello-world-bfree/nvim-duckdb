-- Behaviour that differs between DuckDB 1.5 and 2.0: column types added in 2.0,
-- timestamp units, and session recovery after an aborted transaction.

local helpers = require('helpers')

describe('DuckDB runtime compatibility', function()
  local duckdb_ffi = require('duckdb.ffi')
  local query = require('duckdb.query')

  local function first_row(sql)
    local conn = assert(query.create_connection())
    local result, err = query.execute_query(conn, sql)
    query.close_connection(conn)
    assert.is_nil(err)
    return result.rows[1]
  end

  describe('timestamp rendering', function()
    it('renders second, millisecond and nanosecond timestamps in their own units', function()
      if not duckdb_ffi.lib then
        return pending('DuckDB library not available')
      end
      local row = first_row([[
        SELECT TIMESTAMP_S '2026-01-02 03:04:05' AS s,
               TIMESTAMP_MS '2026-01-02 03:04:05.123' AS ms,
               TIMESTAMP_NS '2026-01-02 03:04:05.123456789' AS ns,
               TIMESTAMP_NS '1969-12-31 23:59:59.5' AS before_epoch
      ]])
      assert.equals('2026-01-02 03:04:05', row[1])
      assert.equals('2026-01-02 03:04:05.123', row[2])
      assert.equals('2026-01-02 03:04:05.123456789', row[3])
      assert.equals('1969-12-31 23:59:59.500000000', row[4])
    end)

    helpers.it_v2('renders TIMESTAMP_TZ_NS with nine fractional digits', function()
      local row = first_row([[SELECT '2026-01-02 03:04:05.123456789+00'::TIMESTAMPTZ_NS AS t]])
      assert.equals('2026-01-02 03:04:05.123456789', row[1])
    end)

    helpers.it_v2('renders an untyped NULL column as NULL', function()
      local row = first_row('SELECT NULL AS n')
      assert.is_true(query.is_null(row[1]))
    end)
  end)

  describe('session recovery', function()
    local duckdb
    local notifications
    local original_notify
    local session_path

    before_each(function()
      package.loaded['duckdb'] = nil
      duckdb = require('duckdb')
      session_path = vim.fn.tempname() .. '.db'
      duckdb.config.session_path = session_path
      notifications = {}
      original_notify = vim.notify
      vim.notify = function(msg, level)
        table.insert(notifications, { msg = msg, level = level })
      end
    end)

    after_each(function()
      vim.notify = original_notify
      duckdb.close_session()
      os.remove(session_path)
      os.remove(session_path .. '.wal')
    end)

    local function rollback_notices()
      local n = 0
      for _, note in ipairs(notifications) do
        if note.msg:find('rolled back', 1, true) then
          n = n + 1
        end
      end
      return n
    end

    it('rolls back a transaction the error aborted and lets the next query run', function()
      if not duckdb_ffi.lib then
        return pending('DuckDB library not available')
      end
      local conn = assert(duckdb.session_connection())
      assert.is_nil(select(2, query.execute_query(conn, 'CREATE TABLE t (i INTEGER PRIMARY KEY)')))
      assert.is_nil(select(2, query.execute_query(conn, 'BEGIN')))
      -- A constraint violation aborts the transaction on both 1.5 and 2.0.
      local _, err = query.execute_query(conn, 'INSERT INTO t VALUES (1), (1)')
      assert.is_not_nil(err)

      duckdb.recover_session(conn)

      assert.equals(1, rollback_notices())
      local result, next_err = query.execute_query(conn, 'SELECT 42')
      assert.is_nil(next_err)
      assert.equals(42, result.rows[1][1])
    end)

    it('shows no rollback notice for an error outside a transaction', function()
      if not duckdb_ffi.lib then
        return pending('DuckDB library not available')
      end
      local conn = assert(duckdb.session_connection())
      local _, err = query.execute_query(conn, 'SELECT * FROM no_such_table')
      assert.is_not_nil(err)

      duckdb.recover_session(conn)

      assert.equals(0, rollback_notices())
    end)
  end)
end)
