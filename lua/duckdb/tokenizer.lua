---SQL tokenizing through DuckDB's C API v2, on a private in-memory instance.
---The instance holds no user data, so tokenizing never touches the session
---database or any database the user opened. Needs `duckdb.ffi`.has_v2.
---@class DuckDBTokenizer
local M = {}

local ffi = require("ffi")
local duckdb_ffi = require("duckdb.ffi")

---Token classes (DUCKDB_V2_TOKEN_TYPE, duckdb_v2.h v2.0.1)
M.type = {
  INVALID = 0,
  KEYWORD = 1,
  IDENTIFIER = 2,
  STRING_LITERAL = 3,
  NUMBER_LITERAL = 4,
  OPERATOR = 5,
  COMMENT = 6,
  TERMINATOR = 7,
  END_OF_INPUT = 8,
}

---@class DuckDBToken
---@field type integer one of M.type
---@field start integer 0-based byte offset into the input
---@field len integer byte length

local handles = nil

local function connection()
  if handles then
    return handles.conn[0]
  end
  local v2 = require("duckdb.v2")
  local opened, err = v2.open_memory()
  if not opened then
    return nil, err
  end
  handles = opened
  vim.api.nvim_create_autocmd("VimLeavePre", {
    once = true,
    callback = M.close,
  })
  return handles.conn[0]
end

---Close the private instance. The next tokenize call reopens it.
function M.close()
  if handles then
    require("duckdb.v2").close(handles)
    handles = nil
  end
end

---Whether tokenizing is available (libduckdb >= 2.0).
---@return boolean
function M.available()
  return duckdb_ffi.has_v2
end

---Split SQL text into tokens. Whitespace is not a token; malformed input is not
---an error (an unterminated string runs to the end of the input).
---@param text string
---@return DuckDBToken[]? tokens
---@return string? error
function M.tokenize(text)
  if not duckdb_ffi.has_v2 then
    return nil, "SQL tokenizing needs DuckDB 2.0 or later"
  end
  local conn, conn_err = connection()
  if not conn then
    return nil, conn_err
  end

  local v2 = require("duckdb.v2")
  local C = duckdb_ffi.C
  local sql = ffi.new("duckdb_v2_str[1]")
  sql[0].ptr = text
  sql[0].len = #text
  local iter = ffi.new("duckdb_v2_token_iterator_handle[1]")
  local err = ffi.new("duckdb_v2_error_info_handle[1]")
  local msg = v2.take_error(C.duckdb_v2_tokenize_sql(conn, sql, iter, err), err)
  if msg then
    return nil, msg
  end

  local tokens = {}
  local ttype = ffi.new("DUCKDB_V2_TOKEN_TYPE[1]")
  local start = ffi.new("idx_t[1]")
  local len = ffi.new("idx_t[1]")
  while true do
    msg = v2.take_error(C.duckdb_v2_token_iterator_next(iter[0], ttype, start, len, err), err)
    if msg then
      break
    end
    local t = tonumber(ttype[0])
    if t == M.type.END_OF_INPUT then
      break
    end
    tokens[#tokens + 1] = { type = t, start = tonumber(start[0]), len = tonumber(len[0]) }
  end
  C.duckdb_v2_token_iterator_destroy(iter)
  if msg then
    return nil, msg
  end
  return tokens
end

---@class DuckDBStatementSpan
---@field start integer 0-based byte offset of the first token
---@field stop integer 0-based byte offset just past the last token, excluding the terminator
---@field region_stop integer offset just past the terminator, or `stop` without one

---Split SQL text into statement spans. A statement ends at a `;` terminator
---token, or at a blank line that falls between tokens: a blank line inside a
---string literal or block comment does not split. Spans holding only comments
---are dropped.
---@param text string
---@return DuckDBStatementSpan[]? spans
---@return string? error
function M.statements(text)
  local tokens, err = M.tokenize(text)
  if not tokens then
    return nil, err
  end

  local spans = {}
  local first, last, has_code = nil, nil, false
  local function flush(region_stop)
    if first and has_code then
      spans[#spans + 1] = { start = first.start, stop = last.start + last.len, region_stop = region_stop }
    end
    first, last, has_code = nil, nil, false
  end

  local prev_end = 0
  for _, tok in ipairs(tokens) do
    -- A line comment token includes its closing newline, so the gap check
    -- starts one byte early to see it.
    if first and text:sub(math.max(prev_end, 1), tok.start):find("\n[ \t\r]*\n") then
      flush(last.start + last.len)
    end
    if tok.type == M.type.TERMINATOR then
      flush(tok.start + tok.len)
    else
      first = first or tok
      last = tok
      has_code = has_code or tok.type ~= M.type.COMMENT
    end
    prev_end = tok.start + tok.len
  end
  if first then
    flush(last.start + last.len)
  end
  return spans
end

return M
