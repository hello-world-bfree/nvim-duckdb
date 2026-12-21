-- Tests for FFI resource lifecycle management
-- These tests verify the fixes for memory management and cleanup issues

local ffi = require('ffi')

describe('DuckDB FFI Cleanup', function()
  local query_module
  local duckdb_ffi

  before_each(function()
    -- Reload query module for fresh state, but keep FFI module
    -- (FFI C definitions can only be loaded once per process)
    package.loaded['duckdb.query'] = nil
    package.loaded['duckdb.buffer'] = nil
    query_module = require('duckdb.query')
    duckdb_ffi = require('duckdb.ffi')
  end)

  describe('Connection Lifecycle', function()
    it('should create connection with _closed flag set to false', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)
      assert.is_not_nil(conn)
      assert.is_false(conn._closed)

      query_module.close_connection(conn)
    end)

    it('should have required fields after creation', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)
      assert.is_not_nil(conn.db)
      assert.is_not_nil(conn.conn)
      assert.is_false(conn._closed)

      query_module.close_connection(conn)
    end)

    it('should set _closed flag to true after close', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      query_module.close_connection(conn)
      assert.is_true(conn._closed)
    end)

    it('should clear connection pointers after close', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      query_module.close_connection(conn)
      assert.is_nil(conn.db)
      assert.is_nil(conn.conn)
    end)

    it('should handle double-close without crashing', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      -- First close
      query_module.close_connection(conn)
      assert.is_true(conn._closed)

      -- Second close should be safe (no-op)
      assert.has_no.errors(function()
        query_module.close_connection(conn)
      end)

      -- Still closed
      assert.is_true(conn._closed)
    end)

    it('should set connection pointers to nil after close', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)
      assert.is_not_nil(conn.conn)
      assert.is_not_nil(conn.db)

      query_module.close_connection(conn)
      assert.is_nil(conn.conn)
      assert.is_nil(conn.db)
    end)
  end)

  describe('Query Execution Safety', function()
    it('should reject queries on closed connection', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      query_module.close_connection(conn)

      local result, query_err = query_module.execute_query(conn, 'SELECT 1')
      assert.is_nil(result)
      assert.is_not_nil(query_err)
      assert.matches('closed', query_err)
    end)

    it('should cleanup result even on successful query', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      -- Execute multiple queries to ensure no memory buildup
      for i = 1, 10 do
        local result, query_err = query_module.execute_query(conn, 'SELECT ' .. i .. ' as num')
        assert.is_nil(query_err)
        assert.is_not_nil(result)
        assert.equals(1, result.row_count)
      end

      query_module.close_connection(conn)
    end)

    it('should handle query errors gracefully', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      -- Invalid SQL should return error, not crash
      local result, query_err = query_module.execute_query(conn, 'INVALID SQL SYNTAX HERE')
      assert.is_nil(result)
      assert.is_not_nil(query_err)

      -- Connection should still be usable after error
      local result2, err2 = query_module.execute_query(conn, 'SELECT 1 as test')
      assert.is_nil(err2)
      assert.is_not_nil(result2)

      query_module.close_connection(conn)
    end)

    it('should extract column names safely', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      local result, query_err = query_module.execute_query(conn, 'SELECT 1 as col1, 2 as col2, 3 as col3')
      assert.is_nil(query_err)
      assert.is_not_nil(result)
      assert.equals(3, result.column_count)
      assert.equals('col1', result.columns[1])
      assert.equals('col2', result.columns[2])
      assert.equals('col3', result.columns[3])

      query_module.close_connection(conn)
    end)

    it('should handle various data types without memory issues', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      -- Use explicit casts to ensure predictable types
      -- (DuckDB infers 3.14 as DECIMAL, not FLOAT/DOUBLE)
      local sql = [[
        SELECT
          true as bool_val,
          42::INTEGER as int_val,
          3.14::DOUBLE as float_val,
          'hello world' as str_val,
          NULL as null_val
      ]]

      local result, query_err = query_module.execute_query(conn, sql)
      assert.is_nil(query_err)
      assert.is_not_nil(result)
      assert.equals(1, result.row_count)
      assert.equals(5, result.column_count)

      -- Verify values are extracted correctly
      local row = result.rows[1]
      assert.is_not_nil(row)
      assert.equals(true, row[1])  -- bool
      assert.equals(42, row[2])    -- int
      assert.is_number(row[3])     -- double
      assert.is_true(math.abs(row[3] - 3.14) < 0.001)  -- float
      assert.equals('hello world', row[4])  -- string
      assert.is_true(query_module.is_null(row[5]))  -- null

      query_module.close_connection(conn)
    end)
  end)

  describe('Resource Leak Prevention', function()
    it('should not leak connections when created and closed repeatedly', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      -- Create and close many connections
      for i = 1, 50 do
        local conn, err = query_module.create_connection()
        assert.is_nil(err, 'Failed to create connection #' .. i)
        assert.is_not_nil(conn)

        -- Execute a query
        local result, query_err = query_module.execute_query(conn, 'SELECT ' .. i)
        assert.is_nil(query_err)
        assert.is_not_nil(result)

        query_module.close_connection(conn)
      end

      -- Force garbage collection to ensure no finalizers cause issues
      collectgarbage('collect')
      collectgarbage('collect')

      -- If we got here without crashing, the test passes
      assert.is_true(true)
    end)

    it('should handle rapid connection cycling', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local connections = {}

      -- Create multiple connections
      for i = 1, 10 do
        local conn, err = query_module.create_connection()
        assert.is_nil(err)
        table.insert(connections, conn)
      end

      -- Close them in reverse order
      for i = #connections, 1, -1 do
        query_module.close_connection(connections[i])
      end

      collectgarbage('collect')
      assert.is_true(true)
    end)
  end)

  describe('Garbage Collection Safety', function()
    it('should survive garbage collection after explicit close', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      local conn, err = query_module.create_connection()
      assert.is_nil(err)

      query_module.close_connection(conn)

      -- Multiple GC cycles should not cause issues
      for _ = 1, 5 do
        collectgarbage('collect')
      end

      assert.is_true(conn._closed)
    end)

    it('should handle connection table becoming garbage', function()
      if not duckdb_ffi.lib then
        pending('DuckDB library not available')
      end

      -- Create and close connection, then let it be garbage collected
      local function create_and_close()
        local conn, err = query_module.create_connection()
        if err then return end
        query_module.execute_query(conn, 'SELECT 1')
        query_module.close_connection(conn)
      end

      create_and_close()
      collectgarbage('collect')

      -- Should be able to create new connection after GC
      local conn2, err2 = query_module.create_connection()
      assert.is_nil(err2)
      query_module.close_connection(conn2)
    end)
  end)

  describe('Error Path Safety', function()
    it('should not crash when library is not loaded', function()
      -- Temporarily disable library
      local original_lib = duckdb_ffi.lib
      duckdb_ffi.lib = nil

      local conn, err = query_module.create_connection()
      assert.is_nil(conn)
      assert.is_not_nil(err)
      assert.matches('not loaded', err)

      -- Restore
      duckdb_ffi.lib = original_lib
    end)

    it('should handle nil connection gracefully', function()
      -- This should not crash
      assert.has_no.errors(function()
        query_module.close_connection({ _closed = false, conn = nil, db = nil })
      end)
    end)

    it('should handle connection with missing fields', function()
      -- Edge case: connection object missing some fields
      assert.has_no.errors(function()
        query_module.close_connection({ _closed = false })
      end)
    end)
  end)
end)

describe('DuckDB C API v2 detection', function()
  local helpers = require('helpers')
  local duckdb_ffi = require('duckdb.ffi')

  it('reports has_v2 only for libduckdb 2.0 and later', function()
    local major = helpers.duckdb_version()
    if not major then
      assert.is_false(duckdb_ffi.has_v2)
      return
    end
    assert.equals(major >= 2, duckdb_ffi.has_v2)
  end)

  helpers.it_v2('resolves the v2 tokenizer entry point', function()
    assert.is_not_nil(duckdb_ffi.C.duckdb_v2_tokenize_sql)
  end)
end)
