describe("duckdb.scratch", function()
  local scratch

  before_each(function()
    scratch = require("duckdb.scratch")
  end)

  describe("get_scratch_path", function()
    it("should return default path when no config", function()
      local path = scratch.get_scratch_path()
      assert.truthy(path:match("duckdb_scratch%.sql$"))
    end)

    it("should use custom path from config", function()
      local path = scratch.get_scratch_path({ scratch_path = "/tmp/custom.sql" })
      assert.equals("/tmp/custom.sql", path)
    end)
  end)

  describe("get_statement_at_cursor", function()
    it("should extract single line statement", function()
      local buf = vim.api.nvim_create_buf(false, true)
      vim.api.nvim_buf_set_lines(buf, 0, -1, false, {
        "SELECT * FROM test;",
      })
      vim.api.nvim_set_current_buf(buf)
      vim.api.nvim_win_set_cursor(0, { 1, 0 })

      local query = scratch.get_statement_at_cursor(buf)
      assert.equals("SELECT * FROM test", query)

      vim.api.nvim_buf_delete(buf, { force = true })
    end)

    it("should extract multi-line statement", function()
      local buf = vim.api.nvim_create_buf(false, true)
      vim.api.nvim_buf_set_lines(buf, 0, -1, false, {
        "SELECT *",
        "FROM test",
        "WHERE id = 1;",
      })
      vim.api.nvim_set_current_buf(buf)
      vim.api.nvim_win_set_cursor(0, { 2, 0 })

      local query = scratch.get_statement_at_cursor(buf)
      assert.truthy(query:match("SELECT"))
      assert.truthy(query:match("FROM"))
      assert.truthy(query:match("WHERE"))

      vim.api.nvim_buf_delete(buf, { force = true })
    end)

    it("should handle statements separated by blank lines", function()
      local buf = vim.api.nvim_create_buf(false, true)
      vim.api.nvim_buf_set_lines(buf, 0, -1, false, {
        "SELECT 1",
        "",
        "SELECT 2",
      })
      vim.api.nvim_set_current_buf(buf)
      vim.api.nvim_win_set_cursor(0, { 1, 0 })

      local query = scratch.get_statement_at_cursor(buf)
      assert.equals("SELECT 1", query)

      vim.api.nvim_win_set_cursor(0, { 3, 0 })
      query = scratch.get_statement_at_cursor(buf)
      assert.equals("SELECT 2", query)

      vim.api.nvim_buf_delete(buf, { force = true })
    end)

    it("should return nil for empty buffer", function()
      local buf = vim.api.nvim_create_buf(false, true)
      vim.api.nvim_buf_set_lines(buf, 0, -1, false, {})
      vim.api.nvim_set_current_buf(buf)

      local query = scratch.get_statement_at_cursor(buf)
      assert.is_nil(query)

      vim.api.nvim_buf_delete(buf, { force = true })
    end)

    it("should return nil for whitespace only", function()
      local buf = vim.api.nvim_create_buf(false, true)
      vim.api.nvim_buf_set_lines(buf, 0, -1, false, {
        "   ",
        "",
        "  ",
      })
      vim.api.nvim_set_current_buf(buf)
      vim.api.nvim_win_set_cursor(0, { 1, 0 })

      local query = scratch.get_statement_at_cursor(buf)
      assert.is_nil(query)

      vim.api.nvim_buf_delete(buf, { force = true })
    end)
  end)
end)

describe("duckdb.scratch statement detection", function()
  local helpers = require("helpers")
  local scratch = require("duckdb.scratch")

  local function statement_at(lines, row, col)
    local buf = vim.api.nvim_create_buf(false, true)
    vim.api.nvim_buf_set_lines(buf, 0, -1, false, lines)
    vim.api.nvim_set_current_buf(buf)
    vim.api.nvim_win_set_cursor(0, { row, col })
    local query = scratch.get_statement_at_cursor(buf)
    vim.api.nvim_buf_delete(buf, { force = true })
    return query
  end

  helpers.it_v2("does not end a statement at a semicolon inside a string literal", function()
    local lines = { "SELECT 'a;b' AS x;", "SELECT 2;" }
    assert.equals("SELECT 'a;b' AS x", statement_at(lines, 1, 0))
    assert.equals("SELECT 2", statement_at(lines, 2, 0))
  end)

  helpers.it_v2("does not end a statement at a semicolon inside a comment", function()
    local lines = { "SELECT a", "FROM t -- note;", "WHERE a > 1;" }
    assert.equals("SELECT a\nFROM t -- note;\nWHERE a > 1", statement_at(lines, 1, 0))
    assert.equals("SELECT a\nFROM t -- note;\nWHERE a > 1", statement_at(lines, 3, 0))
  end)

  helpers.it_v2("picks the statement under the cursor when a line holds several", function()
    local lines = { "SELECT 1; SELECT 2;" }
    assert.equals("SELECT 1", statement_at(lines, 1, 0))
    assert.equals("SELECT 2", statement_at(lines, 1, 10))
    assert.equals("SELECT 2", statement_at(lines, 1, 18))
  end)

  helpers.it_v2("keeps a blank line inside a string literal within the statement", function()
    local lines = { "SELECT 'one", "", "two' AS s;" }
    assert.equals("SELECT 'one\n\ntwo' AS s", statement_at(lines, 3, 0))
  end)

  helpers.it_without_v2("falls back to lines ending in a semicolon", function()
    -- The line scan cannot split one line into two statements.
    assert.equals("SELECT 1; SELECT 2", statement_at({ "SELECT 1; SELECT 2;" }, 1, 10))
  end)
end)
