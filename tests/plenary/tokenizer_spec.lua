local helpers = require('helpers')

describe('duckdb.tokenizer', function()
  local tokenizer = require('duckdb.tokenizer')
  local T = tokenizer.type

  helpers.it_v2('reports token classes and byte offsets', function()
    local tokens = assert(tokenizer.tokenize("SELECT 'a;b'; -- c;"))
    assert.same({
      { type = T.KEYWORD, start = 0, len = 6 },
      { type = T.STRING_LITERAL, start = 7, len = 5 },
      { type = T.TERMINATOR, start = 12, len = 1 },
      { type = T.COMMENT, start = 14, len = 5 },
    }, tokens)
  end)

  helpers.it_v2('returns no tokens for empty input', function()
    assert.same({}, tokenizer.tokenize(''))
  end)

  helpers.it_v2('splits statements at terminators and blank lines, not inside tokens', function()
    local text = "SELECT 1; SELECT 'x;\n\ny';\n-- only a comment\n\nSELECT 3"
    local spans = assert(tokenizer.statements(text))
    local got = {}
    for _, span in ipairs(spans) do
      got[#got + 1] = text:sub(span.start + 1, span.stop)
    end
    assert.same({ 'SELECT 1', "SELECT 'x;\n\ny'", 'SELECT 3' }, got)
  end)

  it('reports itself unavailable without C API v2', function()
    assert.equals(require('duckdb.ffi').has_v2, tokenizer.available())
    if not tokenizer.available() then
      local tokens, err = tokenizer.tokenize('SELECT 1')
      assert.is_nil(tokens)
      assert.truthy(err:find('2.0', 1, true))
    end
  end)

  helpers.it_v2('leaves an open session transaction unchanged', function()
    local query = require('duckdb.query')
    local path = vim.fn.tempname() .. '.db'
    local conn = assert(query.create_connection(path))
    assert.is_nil(select(2, query.execute_query(conn, 'CREATE TABLE t (i INTEGER)')))
    assert.is_nil(select(2, query.execute_query(conn, 'BEGIN')))
    assert.is_nil(select(2, query.execute_query(conn, 'INSERT INTO t VALUES (1)')))

    assert(tokenizer.tokenize('SELECT * FROM t; ROLLBACK; DROP TABLE t;'))

    -- Still inside the same transaction: the uncommitted row is visible, and
    -- ROLLBACK succeeds (it would fail if the transaction had ended).
    local result = assert(query.execute_query(conn, 'SELECT count(*) FROM t'))
    assert.equals(1, result.rows[1][1])
    assert.is_nil(select(2, query.execute_query(conn, 'ROLLBACK')))
    result = assert(query.execute_query(conn, 'SELECT count(*) FROM t'))
    assert.equals(0, result.rows[1][1])

    query.close_connection(conn)
    os.remove(path)
    os.remove(path .. '.wal')
  end)
end)
