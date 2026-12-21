-- The v2 engine must return exactly what the v1 engine returns for the same SQL
-- (query-engine spec, "Engines return equivalent results"). Both engines run
-- against one libduckdb >= 2.0, which exposes both C APIs.

local CASES = {
  "SELECT 1::TINYINT a, 2::SMALLINT b, 3 c, 4::BIGINT d, 5::UTINYINT e, 6::USMALLINT f, 7::UINTEGER g, "
    .. "8::UBIGINT h, 1.5::FLOAT i, 2.25::DOUBLE j, true k, false l",
  "SELECT 'hi' s, 'a much longer string than twelve' t, ''::VARCHAR u, NULL::VARCHAR v, '\\x00\\xff'::BLOB w",
  "SELECT TIMESTAMP '2024-01-02 03:04:05.123456' a, TIMESTAMPTZ '2024-01-02 03:04:05+00' b, "
    .. "'2024-01-02 03:04:05'::TIMESTAMP_S c, '2024-01-02 03:04:05.123'::TIMESTAMP_MS d, "
    .. "'2024-01-02 03:04:05.123456789'::TIMESTAMP_NS e, DATE '1969-07-20' f, TIME '12:34:56.5' g, "
    .. "INTERVAL '1 month 2 days 03:04:05' h",
  "SELECT 170141183460469231731687303715884105727::HUGEINT a, (-5)::HUGEINT b, "
    .. "340282366920938463463374607431768211455::UHUGEINT c, uuid '550e8400-e29b-41d4-a716-446655440000' d",
  "SELECT 1.23::DECIMAL(3,2) a, 123456.789::DECIMAL(9,3) b, (-1234567890123.45)::DECIMAL(18,2) c, "
    .. "12345678901234567890.123::DECIMAL(38,3) d",
  "SELECT [1,2,NULL] a, [[1],[2,3]] b, {'x': 1, 'y': 'z'} c, MAP {'k': 1, 'j': NULL} d, "
    .. "[1,2,3]::INTEGER[3] e, NULL::INTEGER[] f, [{'a': [1]}] g",
  "CREATE TYPE mood AS ENUM ('sad','ok','happy')",
  "SELECT 'ok'::mood m, NULL::mood n",
  "SELECT 42 FROM range(3)",
  "SELECT count(*), sum(i) FROM (SELECT * FROM range(5000) t(i))",
  "SELECT i FROM range(5000) t(i)",
  "CREATE TABLE t(a INT)",
  "INSERT INTO t VALUES (1),(2),(3)",
  "UPDATE t SET a = a + 1",
  "DELETE FROM t WHERE a > 3",
  "DROP TABLE t",
  "SELECT * FROM nope",
  "SELEC 1",
  "SELECT 1/0::INT",
  "EXPLAIN SELECT 1",
  "BEGIN",
  "SELECT nope_fn()",
  "SELECT 1",
  "ROLLBACK",
  "",
  "SELECT 1; SELECT 2",
  "CREATE TABLE z(a INT); SELECT 1; SELECT 2",
  "CREATE TABLE w(a INT); INSERT INTO w VALUES (1)",
  "INSERT INTO w VALUES (5); SELECT 9",
  "SELECT 1; INSERT INTO w VALUES (6)",
  "SELECT count(*) FROM w",
  "SELECT 1; SELECT * FROM nope; SELECT 3",
  "SELECT '1 bit'::BIT b, union_value(k := 1) u",
}

describe('engine equivalence', function()
  local query_module
  local duckdb_ffi

  before_each(function()
    package.loaded['duckdb.query'] = nil
    query_module = require('duckdb.query')
    duckdb_ffi = require('duckdb.ffi')
  end)

  after_each(function()
    query_module.use_engine('v1')
  end)

  ---Run every case on one engine and connection; NULL becomes a string so
  ---results from two module loads compare equal.
  local function run(engine)
    query_module.use_engine(engine)
    local conn = assert(query_module.create_connection())
    local out = {}
    for i, sql in ipairs(CASES) do
      local result, err = query_module.execute_query(conn, sql)
      if result then
        for _, row in ipairs(result.rows) do
          for c, v in ipairs(row) do
            if query_module.is_null(v) then
              row[c] = '<NULL>'
            end
          end
        end
      end
      out[i] = { result = result, err = err }
    end
    query_module.close_connection(conn)
    return out
  end

  it('returns identical results, errors and counts on both engines', function()
    if not duckdb_ffi.has_v2 then
      pending('needs libduckdb >= 2.0')
      return
    end
    local v1, v2 = run('v1'), run('v2')
    for i, sql in ipairs(CASES) do
      assert.are.same(v1[i], v2[i], sql)
    end
  end)

  it('formats an INTERVAL with a time part', function()
    if not duckdb_ffi.lib then
      pending('DuckDB library not available')
      return
    end
    local conn = assert(query_module.create_connection())
    local result = assert(query_module.execute_query(conn, "SELECT INTERVAL '1 month 2 days 03:04:05'"))
    query_module.close_connection(conn)
    assert.are.equal('1 months 2 days 03:04:05', result.rows[1][1])
  end)
end)
