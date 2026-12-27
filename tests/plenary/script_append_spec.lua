-- Multi-statement scripts and bulk append on whichever engine DUCKDB_TEST_ENGINE
-- selects. Error texts differ between engines (v1's appender reports its own
-- wording, v2's INSERT reports binder and conversion errors), so failures are
-- asserted by outcome: an error, and no rows written.

describe('execute_script_async', function()
  local query_module
  local conn

  local function run_script(script)
    local done, result, err, info = false, nil, nil, nil
    query_module.execute_script_async(conn, script, function(r, e, i)
      done, result, err, info = true, r, e, i
    end)
    vim.wait(10000, function()
      return done
    end, 5)
    assert.is_true(done)
    return result, err, info
  end

  before_each(function()
    package.loaded['duckdb.query'] = nil
    query_module = require('duckdb.query')
    conn = assert(query_module.create_connection())
  end)

  after_each(function()
    query_module.close_connection(conn)
  end)

  it('runs statements in order and returns the last result', function()
    local result, err, info = run_script(
      'CREATE TABLE s (a INTEGER); INSERT INTO s VALUES (1), (2); SELECT count(*) AS n FROM s'
    )
    assert.is_nil(err)
    assert.are.equal('2', tostring(result.rows[1][1]))
    assert.are.same({ statement_count = 3, executed = 3 }, info)
  end)

  it('stops at the first failing statement and reports its position', function()
    local result, err, info = run_script(
      'CREATE TABLE s (a INTEGER); SELECT * FROM missing_table; INSERT INTO s VALUES (1)'
    )
    assert.is_nil(result)
    assert.matches('missing_table', err)
    assert.are.same({ statement_count = 3, executed = 1 }, info)
    local rows = assert(query_module.execute_query(conn, 'SELECT count(*) FROM s')).rows
    assert.are.equal('0', tostring(rows[1][1]))
  end)

  it('runs nothing when any statement fails to parse', function()
    local result, err = run_script('CREATE TABLE s (a INTEGER); SELEC 1')
    assert.is_nil(result)
    assert.is_string(err)
    assert.is_nil(query_module.execute_query(conn, 'SELECT * FROM s'))
  end)

  it('rejects an empty script', function()
    local result, err = run_script('')
    assert.is_nil(result)
    assert.is_string(err)
  end)
end)

describe('append_rows', function()
  local query_module
  local conn

  local function count(where)
    local sql = 'SELECT count(*) FROM t' .. (where and (' WHERE ' .. where) or '')
    return tostring(assert(query_module.execute_query(conn, sql)).rows[1][1])
  end

  before_each(function()
    package.loaded['duckdb.query'] = nil
    query_module = require('duckdb.query')
    conn = assert(query_module.create_connection())
    assert(query_module.execute_query(conn, 'CREATE TABLE t (i INTEGER, s VARCHAR, d DATE)'))
  end)

  after_each(function()
    query_module.close_connection(conn)
  end)

  it('casts text cells to column types and appends NULLs', function()
    local NULL = query_module.NULL
    local appended, err = query_module.append_rows(conn, 't', {
      { '1', 'short', '2024-03-01' },
      { 2, 'a string longer than twelve bytes', NULL },
      { 3, NULL, '2024-03-03' },
    })
    assert.is_nil(err)
    assert.are.equal(3, appended)
    local rows = assert(query_module.execute_query(conn, 'SELECT i, s, d::VARCHAR FROM t ORDER BY i')).rows
    assert.are.equal('short', rows[1][2])
    assert.are.equal('2024-03-01', rows[1][3])
    assert.are.equal('a string longer than twelve bytes', rows[2][2])
    assert.are.equal(NULL, rows[2][3])
    assert.are.equal(NULL, rows[3][2])
  end)

  it('appends more rows than fit in one chunk', function()
    local rows = {}
    for i = 1, 5000 do
      rows[i] = { i, 'row ' .. i, '2024-01-01' }
    end
    assert.are.equal(5000, (query_module.append_rows(conn, 't', rows)))
    assert.are.equal('5000', count())
    assert.are.equal('1', count("i = 4999 AND s = 'row 4999'"))
  end)

  it('keeps multibyte text intact', function()
    local text = 'caf\xc3\xa9 \xe2\x82\xac \xf0\x9f\x98\x80'
    assert.are.equal(1, (query_module.append_rows(conn, 't', { { 1, text, '2024-01-01' } })))
    assert.are.equal(text, assert(query_module.execute_query(conn, 'SELECT s FROM t')).rows[1][1])
  end)

  it('writes nothing when a row is short or holds invalid UTF-8', function()
    local cases = {
      { { 1, 'ok', '2024-01-01' }, { 2, 'too short' } },
      { { 1, 'ok', '2024-01-01' }, { 2, 'bad\xff', '2024-01-01' } },
    }
    for _, rows in ipairs(cases) do
      local appended, err = query_module.append_rows(conn, 't', rows)
      assert.is_nil(appended)
      assert.is_string(err)
      assert.are.equal('0', count())
    end
  end)

  it('writes nothing when a cell cannot be cast', function()
    local appended, err = query_module.append_rows(conn, 't', {
      { 1, 'ok', '2024-01-01' },
      { 'not a number', 'x', '2024-01-01' },
    })
    assert.is_nil(appended)
    assert.is_string(err)
    assert.are.equal('0', count())
  end)

  it('writes nothing when a row violates a constraint, and leaves no staging table', function()
    assert(query_module.execute_query(conn, 'CREATE TABLE k (i INTEGER PRIMARY KEY, s VARCHAR NOT NULL)'))
    local cases = {
      { { 1, 'a' }, { 2, query_module.NULL } },
      { { 1, 'a' }, { 1, 'b' } },
    }
    for _, rows in ipairs(cases) do
      local appended, err = query_module.append_rows(conn, 'k', rows)
      assert.is_nil(appended)
      assert.is_string(err)
      assert.are.equal('0', tostring(assert(query_module.execute_query(conn, 'SELECT count(*) FROM k')).rows[1][1]))
    end
    local tables = assert(query_module.execute_query(conn, "SELECT table_name FROM duckdb_tables() WHERE table_name LIKE '__duckdb%'"))
    assert.are.equal(0, tables.row_count)
  end)

  it('accepts no rows, but not a missing table', function()
    assert.are.equal(0, (query_module.append_rows(conn, 't', {})))
    local appended, err = query_module.append_rows(conn, 'no_such_table', {})
    assert.is_nil(appended)
    assert.is_string(err)
  end)
end)
