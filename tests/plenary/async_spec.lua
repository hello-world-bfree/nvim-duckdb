-- Asynchronous execution on whichever engine DUCKDB_TEST_ENGINE selects
-- (query-engine spec, D6). Error texts are matched without their "[CATEGORY]"
-- prefix and statement types are not compared: v1's pending-prepared path
-- reports EXECUTE and leaves some errors unprefixed, where v2 does neither.

-- Long enough on a laptop that the main loop must turn many times before it
-- ends; the responsiveness test asserts the duration so it cannot pass vacuously.
local LONG_QUERY = 'SELECT count(*) FROM range(2000000000) t(i) WHERE i % 7 = 3'

describe('async execution', function()
  local query_module
  local conn

  local function run_async(fn, ...)
    local done, result, err = false, nil, nil
    local args = { ... }
    args[#args + 1] = function(r, e)
      done, result, err = true, r, e
    end
    local cancel = fn(conn, unpack(args))
    return function(timeout)
      vim.wait(timeout or 20000, function()
        return done
      end, 5)
      return done, result, err
    end, cancel
  end

  before_each(function()
    package.loaded['duckdb.query'] = nil
    query_module = require('duckdb.query')
    conn = assert(query_module.create_connection())
  end)

  after_each(function()
    query_module.close_connection(conn)
  end)

  it('returns the same rows as the synchronous path', function()
    local sql = "SELECT i, i::VARCHAR || 'x' s, [i, NULL] l FROM range(5000) t(i)"
    local wait = run_async(query_module.execute_query_async, sql)
    local done, result, err = wait()
    assert.is_true(done)
    assert.is_nil(err)
    local sync = assert(query_module.execute_query(conn, sql))
    assert.same(sync.columns, result.columns)
    assert.same(sync.rows, result.rows)
    assert.equals(5000, result.row_count)
  end)

  it('keeps the editor responsive during a long query', function()
    local gaps, last = {}, vim.uv.hrtime()
    local ticker = vim.uv.new_timer()
    ticker:start(10, 10, vim.schedule_wrap(function()
      local now = vim.uv.hrtime()
      gaps[#gaps + 1] = (now - last) / 1e6
      last = now
    end))

    local started = vim.uv.hrtime()
    local wait = run_async(query_module.execute_query_async, LONG_QUERY)
    local done, result, err = wait(60000)
    local elapsed_ms = (vim.uv.hrtime() - started) / 1e6
    ticker:stop()
    ticker:close()

    assert.is_true(done)
    assert.is_nil(err)
    assert.equals(1, result.row_count)
    assert.is_true(elapsed_ms > 200, string.format('query too fast to measure: %.0f ms', elapsed_ms))
    assert.is_true(#gaps >= 10, string.format('main loop ran only %d ticks in %.0f ms', #gaps, elapsed_ms))
    table.sort(gaps)
    local worst = gaps[#gaps]
    assert.is_true(worst < 150, string.format('main loop stalled for %.0f ms', worst))
  end)

  it('reports an interrupted query through the callback, and the connection stays usable', function()
    local wait, cancel = run_async(query_module.execute_query_async, LONG_QUERY)
    assert.is_function(cancel)
    vim.wait(50)
    cancel()
    local done, result, err = wait()
    assert.is_true(done)
    assert.is_nil(result)
    if query_module.engine == 'v2' then
      assert.equals(query_module.CANCELLED, err)
    else
      assert.matches('Interrupted', err)
    end

    local after = assert(query_module.execute_query(conn, 'SELECT 5 AS x'))
    assert.same({ { 5 } }, after.rows)
  end)

  it('refuses a second query while one runs, and the first completes (v2)', function()
    if query_module.engine ~= 'v2' then
      return pending('v2 engine only')
    end
    local wait = run_async(query_module.execute_query_async, LONG_QUERY)
    vim.wait(30)

    local sync_result, sync_err = query_module.execute_query(conn, 'SELECT 1')
    assert.is_nil(sync_result)
    assert.matches('Connection busy', sync_err)
    local async_err
    local cancel = query_module.execute_query_async(conn, 'SELECT 2', function(_, e)
      async_err = e
    end)
    assert.is_nil(cancel)
    assert.matches('Connection busy', async_err)

    local done, result, err = wait(60000)
    assert.is_true(done)
    assert.is_nil(err)
    assert.equals(1, result.row_count)
  end)

  it('reports progress that never decreases during a long scan (v2)', function()
    if query_module.engine ~= 'v2' then
      return pending('v2 engine only')
    end
    local seen = {}
    local done, err = false, nil
    query_module.execute_query_async(conn, LONG_QUERY, function(_, e)
      done, err = true, e
    end, { on_progress = function(p)
      seen[#seen + 1] = p
    end })
    vim.wait(60000, function()
      return done
    end, 5)
    assert.is_true(done)
    assert.is_nil(err)
    assert.is_true(#seen >= 3, 'progress reported ' .. #seen .. ' time(s)')
    for i, p in ipairs(seen) do
      assert.is_true(p >= 0 and p <= 100, 'out of range: ' .. p)
      if i > 1 then
        assert.is_true(p > seen[i - 1], string.format('progress went %d -> %d', seen[i - 1], p))
      end
    end
  end)

  it('reports execution errors through the callback', function()
    local wait = run_async(query_module.execute_query_async, "SELECT CAST('x' AS INTEGER)")
    local done, result, err = wait()
    assert.is_true(done)
    assert.is_nil(result)
    assert.matches('Conversion Error', err)
  end)

  it('reports prepare-time errors before returning', function()
    local done, err
    local cancel = query_module.execute_query_async(conn, 'SELECT * FROM nope', function(_, e)
      done, err = true, e
    end)
    assert.is_nil(cancel)
    assert.is_true(done)
    assert.matches('Catalog Error: Table with name nope does not exist', err)
  end)

  it('refuses more than one statement, and an empty one', function()
    local multi_err
    query_module.execute_query_async(conn, 'SELECT 1; SELECT 2', function(_, e)
      multi_err = e
    end)
    assert.matches('Cannot prepare multiple statements at once!', multi_err)
    local empty_err
    query_module.execute_query_async(conn, '', function(_, e)
      empty_err = e
    end)
    assert.matches('No statement to prepare!', empty_err)
  end)

  it('binds parameters as VARCHAR and the NULL sentinel as NULL', function()
    local wait = run_async(
      query_module.execute_query_with_params_async,
      'SELECT $1::INTEGER + 1 AS a, $2 AS b, $3 IS NULL AS c',
      { '41', 'hi', query_module.NULL }
    )
    local done, result, err = wait()
    assert.is_true(done)
    assert.is_nil(err)
    assert.same({ 'a', 'b', 'c' }, result.columns)
    assert.same({ { 42, 'hi', true } }, result.rows)
  end)

  it('refuses a parameter count mismatch', function()
    local err
    local cancel = query_module.execute_query_with_params_async(conn, 'SELECT $1, $2', { 'a' }, function(_, e)
      err = e
    end)
    assert.is_nil(cancel)
    assert.equals('Query has 2 parameter(s) but 1 value(s) supplied', err)
  end)
end)

describe('cancelling through the plugin (v2)', function()
  local duckdb, notify, messages, session_path

  before_each(function()
    package.loaded['duckdb'] = nil
    package.loaded['duckdb.query'] = nil
    duckdb = require('duckdb')
    session_path = vim.fn.tempname() .. '.db'
    duckdb.setup({ engine = 'v2', session_path = session_path })
    messages = {}
    notify = vim.notify
    vim.notify = function(msg, level)
      messages[#messages + 1] = { msg = msg, level = level }
    end
  end)

  after_each(function()
    vim.notify = notify
    duckdb.close_session()
    os.remove(session_path)
    os.remove(session_path .. '.wal')
    require('duckdb.query').use_engine('v1')
  end)

  it('shows a cancellation notice, not an error, and the session stays usable', function()
    if require('duckdb.query').engine ~= 'v2' then
      return pending('needs libduckdb >= 2.0')
    end
    duckdb.query_session_async(LONG_QUERY)
    assert.is_not_nil(duckdb._inflight)
    vim.wait(50)
    assert.is_true(duckdb.cancel())
    vim.wait(20000, function()
      return duckdb._inflight == nil
    end, 5)
    assert.is_nil(duckdb._inflight)

    local cancelled, errors = false, {}
    for _, m in ipairs(messages) do
      if m.msg == '[DuckDB] Query cancelled' and m.level == vim.log.levels.INFO then
        cancelled = true
      elseif m.level == vim.log.levels.ERROR then
        errors[#errors + 1] = m.msg
      end
    end
    assert.is_true(cancelled)
    assert.same({}, errors)

    local result = assert(require('duckdb.query').execute_query(duckdb.session_connection(), 'SELECT 7'))
    assert.same({ { 7 } }, result.rows)
  end)

  it('shows the progress percentage in the spinner', function()
    if require('duckdb.query').engine ~= 'v2' then
      return pending('needs libduckdb >= 2.0')
    end
    duckdb.query_session_async(LONG_QUERY, { display = 'none', skip_history = true })
    vim.wait(60000, function()
      return duckdb._inflight == nil
    end, 5)
    local with_percent = 0
    for _, m in ipairs(messages) do
      if m.msg:match('^%[DuckDB%] .* Running query… %d+%%$') then
        with_percent = with_percent + 1
      end
    end
    assert.is_true(with_percent > 0, 'no spinner message carried a percentage')
  end)
end)
