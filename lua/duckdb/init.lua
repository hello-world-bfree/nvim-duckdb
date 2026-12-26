---@class DuckDB
---Main module for DuckDB Neovim integration
local M = {}

M.VERSION = "0.11.0"

local query_module = require("duckdb.query")
local ui_module = require("duckdb.ui")
local buffer_module = require("duckdb.buffer")
local ffi_module = require("duckdb.ffi")
local validate_module = require("duckdb.validate")

---@class DuckDBConfig
---@field max_rows number Maximum rows to display in results
---@field max_col_width number Maximum column width in display
---@field auto_close boolean Auto-close result window on selection
---@field default_format string Default export format (csv, json, table)
---@field history_limit number Maximum query history entries (default: 500)
---@field scratch_path string? Custom scratch buffer path (nil = stdpath('cache')/duckdb_scratch.sql)
---@field engine "v1"|"v2" Execution engine: "v1" (default) or "v2" (needs libduckdb >= 2.0; restart to change)
---@field inline_preview boolean Enable inline result previews
---@field inline_preview_debounce_ms number Debounce for inline previews (default: 500)
---@field hover_stats boolean Enable hover stats on K

---Plugin configuration
---@type DuckDBConfig
M.config = {
  max_rows = 1000,
  max_col_width = 50,
  auto_close = false,
  default_format = "table",
  history_limit = 500,
  scratch_path = nil,
  inline_preview = true,
  inline_preview_debounce_ms = 500,
  hover_stats = true,
  session_path = nil,
  engine = "v1",
}

-- The spec allows one "v2 unavailable" warning per Neovim session, however many
-- times setup() runs.
local v2_fallback_warned = false

-- The persistent on-disk session connection, opened lazily and reused across
-- calls so that imports / CREATE / scratch results survive between queries (and
-- across Neovim restarts). Ephemeral commands do NOT use this — they keep using
-- throwaway in-memory connections so transient buffer data never pollutes it.
---@type DuckDBConnection?
local session_conn = nil

---Resolve the on-disk path backing the session database.
---@return string
local function session_db_path()
  return M.config.session_path or (vim.fn.stdpath("data") .. "/duckdb_session.db")
end

---Open (once) and return the persistent session connection.
---@return DuckDBConnection? connection
---@return string? error
function M.session_connection()
  if session_conn and not session_conn._closed then
    return session_conn
  end

  local path = session_db_path()
  local dir = vim.fn.fnamemodify(path, ":h")
  if vim.fn.isdirectory(dir) == 0 then
    vim.fn.mkdir(dir, "p")
  end

  local conn, err = query_module.create_connection(path)
  if not conn then
    return nil, err
  end
  session_conn = conn
  return session_conn
end

---Call after a statement on the session connection fails. If the failure left an
---explicit transaction aborted, roll it back so later session queries work, and
---tell the user: the rollback discards the transaction's earlier statements.
---@param conn DuckDBConnection
function M.recover_session(conn)
  if query_module.recover_aborted_transaction(conn) then
    vim.notify("[DuckDB] The session transaction was aborted by the error and has been rolled back",
      vim.log.levels.WARN)
  end
end

---Close the session connection if open (called on VimLeave).
function M.close_session()
  if session_conn and not session_conn._closed then
    query_module.close_connection(session_conn)
  end
  session_conn = nil
end

---Setup plugin with user configuration
---@param opts DuckDBConfig?
function M.setup(opts)
  opts = opts or {}

  -- Validate max_rows
  if opts.max_rows ~= nil then
    if type(opts.max_rows) ~= "number" or opts.max_rows < 1 then
      vim.notify("[DuckDB] Invalid max_rows: must be a positive number", vim.log.levels.ERROR)
      return
    end
  end

  -- Validate max_col_width
  if opts.max_col_width ~= nil then
    if type(opts.max_col_width) ~= "number" or opts.max_col_width < 1 then
      vim.notify("[DuckDB] Invalid max_col_width: must be a positive number", vim.log.levels.ERROR)
      return
    end
  end

  -- Validate auto_close
  if opts.auto_close ~= nil and type(opts.auto_close) ~= "boolean" then
    vim.notify("[DuckDB] Invalid auto_close: must be a boolean", vim.log.levels.ERROR)
    return
  end

  -- Validate default_format
  if opts.default_format ~= nil then
    local valid_formats = { csv = true, json = true, table = true }
    if not valid_formats[opts.default_format] then
      vim.notify("[DuckDB] Invalid default_format: must be 'csv', 'json', or 'table'", vim.log.levels.ERROR)
      return
    end
  end

  if opts.engine ~= nil and opts.engine ~= "v1" and opts.engine ~= "v2" then
    vim.notify(string.format('[DuckDB] Invalid engine %s: must be "v1" or "v2"', vim.inspect(opts.engine)),
      vim.log.levels.ERROR)
    return
  end

  M.config = vim.tbl_deep_extend("force", M.config, opts)

  local engine = M.config.engine
  if engine == "v2" and not ffi_module.has_v2 then
    if not v2_fallback_warned then
      v2_fallback_warned = true
      vim.notify('[DuckDB] The "v2" engine needs DuckDB C API v2 (libduckdb >= 2.0), which is unavailable; '
        .. 'using the "v1" engine', vim.log.levels.WARN)
    end
    engine = "v1"
  end
  if engine ~= query_module.engine then
    -- A handle from one C API cannot serve the other, so the open session
    -- connection must be closed by the engine that opened it.
    M.close_session()
    query_module.use_engine(engine)
  end

  -- Check if DuckDB is available
  local available, err = ffi_module.is_available()
  if not available then
    vim.notify(string.format("[DuckDB] %s", err), vim.log.levels.WARN)
  end
end

---Execute a SQL query on buffer(s)
---@param query string SQL query to execute
---@param opts table? Options
---  - buffer: Buffer identifier (default: current buffer)
---  - display: Display mode ("float", "split", "none") (default: "float")
---  - export: Export path (optional)
---  - format: Export format (optional, default: config.default_format)
---  - skip_history: Don't add to history (default: false)
---@return QueryResult? result
---@return string? error
function M.query(query, opts)
  opts = opts or {}

  -- Check if DuckDB is available
  local available, err = ffi_module.is_available()
  if not available then
    vim.notify(string.format("[DuckDB] %s", err), vim.log.levels.ERROR)
    return nil, err
  end

  -- Track execution time
  local start_time = vim.uv and vim.uv.hrtime() or vim.loop.hrtime()

  -- Execute query
  local result, query_err = query_module.query_buffer(query, opts.buffer)

  local end_time = vim.uv and vim.uv.hrtime() or vim.loop.hrtime()
  local execution_time_ms = math.floor((end_time - start_time) / 1000000)

  if not result then
    vim.notify(string.format("[DuckDB] Query failed: %s", query_err), vim.log.levels.ERROR)
    return nil, query_err
  end

  -- Add to history
  if not opts.skip_history then
    local history = require("duckdb.history")
    local buffer_info = buffer_module.get_buffer_info(opts.buffer)
    history.add({
      query = query,
      timestamp = os.time(),
      row_count = result.row_count,
      execution_time_ms = execution_time_ms,
      buffer_name = buffer_info and buffer_info.name or nil,
    }, M.config.history_limit)
  end

  -- Display results
  local display_mode = opts.display or "float"

  if display_mode == "float" then
    ui_module.display_results(result, {
      max_rows = M.config.max_rows,
      max_col_width = M.config.max_col_width,
      title = opts.title,
      query = query,
      buffer_name = opts.buffer,
    })
  elseif display_mode == "split" then
    ui_module.results_to_buffer(result, {
      max_rows = M.config.max_rows,
      max_col_width = M.config.max_col_width,
    })
  end

  -- Export if requested
  if opts.export then
    local export_format = opts.format or M.config.default_format
    local success, export_err = ui_module.export_results(result, opts.export, export_format)

    if not success then
      vim.notify(string.format("[DuckDB] Export failed: %s", export_err), vim.log.levels.ERROR)
    else
      vim.notify(string.format("[DuckDB] Results exported to %s", opts.export), vim.log.levels.INFO)
    end
  end

  return result
end

-- Handle to the currently running async query, so it can be cancelled.
-- nil when no async query is in flight.
---@type { cancel: fun(), conn: DuckDBConnection, timer: any }?
M._inflight = nil

-- Spinner frames for the in-flight progress notification.
local SPINNER_FRAMES = { "⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏" }

---Cancel the currently running async query, if any.
---@return boolean cancelled True if a query was in flight and was interrupted
function M.cancel()
  if M._inflight then
    M._inflight.cancel()
    return true
  end
  return false
end

---Execute a query asynchronously without blocking the Neovim event loop.
---
---Shows a spinner with live progress while the query runs, and can be cancelled
---via M.cancel() (see :DuckDBCancel / <leader>dc). Only one async query runs at
---a time; starting a new one is rejected while another is in flight.
---
---Render a successful result: add to history and display per opts.
---@param result QueryResult
---@param query string The query/script text (for history + result title)
---@param execution_time_ms number
---@param opts table Options (display, export, format, title, buffer, skip_history)
local function display_result(result, query, execution_time_ms, opts)
  if not opts.skip_history then
    local history = require("duckdb.history")
    local buffer_info = buffer_module.get_buffer_info(opts.buffer)
    history.add({
      query = query,
      timestamp = os.time(),
      row_count = result.row_count,
      execution_time_ms = execution_time_ms,
      buffer_name = buffer_info and buffer_info.name or nil,
    }, M.config.history_limit)
  end

  local display_mode = opts.display or "float"
  if display_mode == "float" then
    ui_module.display_results(result, {
      max_rows = M.config.max_rows,
      max_col_width = M.config.max_col_width,
      title = opts.title,
      query = query,
      buffer_name = opts.buffer,
    })
  elseif display_mode == "split" then
    ui_module.results_to_buffer(result, {
      max_rows = M.config.max_rows,
      max_col_width = M.config.max_col_width,
    })
  end

  if opts.export then
    local export_format = opts.format or M.config.default_format
    local success, export_err = ui_module.export_results(result, opts.export, export_format)
    if not success then
      vim.notify(string.format("[DuckDB] Export failed: %s", export_err), vim.log.levels.ERROR)
    else
      vim.notify(string.format("[DuckDB] Results exported to %s", opts.export), vim.log.levels.INFO)
    end
  end
end

---Run an async operation behind the progress spinner and single-flight guard.
---
---`start_fn(on_complete)` kicks off the work and must return the live
---DuckDBConnection (or nil on synchronous setup failure). It calls `on_complete`
---exactly once with (result, err) when done; the connection is expected to be
---closed by `start_fn`'s own machinery right after `on_complete` runs.
---
---`on_result(result, err, execution_time_ms)` handles the resolved outcome.
---
---A cancelled query (`query.CANCELLED`, v2 engine) gets a cancellation notice
---instead of `on_result`, then `on_cancel` if given.
---
---`start_fn` receives an `on_progress(percent)` to pass on as
---`opts.on_progress`; the spinner shows the latest percent it reports.
---
---@param start_fn fun(on_complete: fun(r: QueryResult?, e: string?), on_progress: fun(p: integer)): DuckDBConnection?
---@param on_result fun(result: QueryResult?, err: string?, execution_time_ms: number)
---@param on_cancel fun()? Runs after a cancellation, e.g. to recover a session
local function run_async(start_fn, on_result, on_cancel)
  local start_time = vim.uv and vim.uv.hrtime() or vim.loop.hrtime()

  -- Liveness flag for the spinner. Flipped synchronously the instant the work
  -- resolves, BEFORE the connection is closed, so no scheduled spinner tick can
  -- run against a torn-down query.
  --
  -- NOTE: v1 must not call duckdb_query_progress here. That entry point is
  -- unsafe to poll while execution is driven through the pending-result
  -- interface (it reads executor state that the task loop is mutating) and
  -- segfaults. Only the v2 engine reports progress, through on_progress.
  local completed = false
  local percent = nil

  local frame = 1
  local spinner = vim.loop.new_timer()
  spinner:start(
    0,
    100,
    vim.schedule_wrap(function()
      if completed then
        return
      end
      local suffix = percent and string.format(" %d%%", percent) or ""
      vim.notify(
        string.format("[DuckDB] %s Running query…%s", SPINNER_FRAMES[frame], suffix),
        vim.log.levels.INFO
      )
      frame = (frame % #SPINNER_FRAMES) + 1
    end)
  )

  local function stop_spinner()
    if not spinner:is_closing() then
      spinner:stop()
      spinner:close()
    end
  end

  local conn = start_fn(function(result, err)
    completed = true
    stop_spinner()
    M._inflight = nil

    if err == query_module.CANCELLED then
      vim.notify("[DuckDB] Query cancelled", vim.log.levels.INFO)
      if on_cancel then
        on_cancel()
      end
      return
    end

    local end_time = vim.uv and vim.uv.hrtime() or vim.loop.hrtime()
    on_result(result, err, math.floor((end_time - start_time) / 1000000))
  end, function(p)
    percent = p
  end)

  -- Setup failed synchronously: on_complete already fired, so just stop spinner.
  if not conn then
    stop_spinner()
    return
  end

  M._inflight = {
    cancel = function()
      query_module.interrupt(conn)
    end,
    conn = conn,
    timer = spinner,
  }
end

---Guard shared by all async entry points: library available + nothing running.
---@return boolean ok
local function async_preflight()
  local available, err = ffi_module.is_available()
  if not available then
    vim.notify(string.format("[DuckDB] %s", err), vim.log.levels.ERROR)
    return false
  end
  if M._inflight then
    vim.notify("[DuckDB] A query is already running (use :DuckDBCancel)", vim.log.levels.WARN)
    return false
  end
  return true
end

---Execute a query asynchronously without blocking the Neovim event loop.
---Mirrors M.query for history + display, but returns nothing — results are
---delivered through the spinner-driven completion path.
---@param query string SQL query
---@param opts table? Options (same as M.query)
function M.query_async(query, opts)
  opts = opts or {}
  if not async_preflight() then
    return
  end

  run_async(function(on_complete, on_progress)
    return query_module.query_buffer_async(query, opts.buffer, on_complete, {
      interval_ms = opts.interval_ms,
      on_progress = on_progress,
    })
  end, function(result, query_err, execution_time_ms)
    if not result then
      vim.notify(string.format("[DuckDB] Query failed: %s", query_err), vim.log.levels.ERROR)
      return
    end
    display_result(result, query, execution_time_ms, opts)
  end)
end

---Execute a multi-statement SQL script asynchronously. Each `;`-separated
---statement runs in order on a shared connection; the LAST statement's result
---is displayed. Intended for the scratch buffer / running a whole SQL file.
---
---When opts.target == "session", the script runs on the persistent on-disk
---session connection, so CREATE/INSERT side effects survive between queries.
---Otherwise a throwaway in-memory connection is used and discarded.
---@param script string One or more SQL statements
---@param opts table? Options (same as M.query) plus optional `target = "session"`
function M.query_script_async(script, opts)
  opts = opts or {}
  if not async_preflight() then
    return
  end

  -- Pick the connection. The session connection is long-lived and must NOT be
  -- closed after the script; a fresh ephemeral one is closed on completion.
  local use_session = opts.target == "session"
  local conn, conn_err
  if use_session then
    conn, conn_err = M.session_connection()
  else
    conn, conn_err = query_module.create_connection()
  end
  if not conn then
    vim.notify(string.format("[DuckDB] Failed to open connection: %s", conn_err or "unknown"), vim.log.levels.ERROR)
    return
  end

  run_async(function(on_complete, on_progress)
    query_module.execute_script_async(conn, script, function(result, err, info)
      if not use_session then
        query_module.close_connection(conn)
      end
      -- Stash statement info on opts so on_result can surface it.
      opts._script_info = info
      on_complete(result, err)
    end, { interval_ms = opts.interval_ms, on_progress = on_progress })
    return conn
  end, function(result, query_err, execution_time_ms)
    local info = opts._script_info
    if not result then
      local where = info and string.format(" (statement %d)", info.executed + 1) or ""
      vim.notify(string.format("[DuckDB] Script failed%s: %s", where, query_err), vim.log.levels.ERROR)
      if use_session then
        M.recover_session(conn)
      end
      return
    end
    if info and info.statement_count > 1 then
      vim.notify(
        string.format("[DuckDB] Ran %d statements", info.statement_count),
        vim.log.levels.INFO
      )
    end
    display_result(result, script, execution_time_ms, opts)
  end, use_session and function()
    M.recover_session(conn)
  end or nil)
end

---Execute a parameterized query asynchronously. `values` are bound positionally
---to the query's $1..$N / ? parameters (as VARCHAR; DuckDB casts to the target
---type). Buffer references in the query are loaded as usual.
---@param query string SQL query with parameters
---@param values table<any> Positional parameter values
---@param opts table? Options (same as M.query)
function M.query_params_async(query, values, opts)
  opts = opts or {}
  if not async_preflight() then
    return
  end

  run_async(function(on_complete, on_progress)
    return query_module.query_buffer_with_params_async(
      query,
      values,
      opts.buffer,
      on_complete,
      { interval_ms = opts.interval_ms, on_progress = on_progress }
    )
  end, function(result, query_err, execution_time_ms)
    if not result then
      vim.notify(string.format("[DuckDB] Query failed: %s", query_err), vim.log.levels.ERROR)
      return
    end
    display_result(result, query, execution_time_ms, opts)
  end)
end

---Bulk-insert rows into an existing table via the appender (fast path).
---Thin wrapper over query.append_rows for programmatic use; the caller owns the
---connection (so the target table persists for the append).
---@param connection DuckDBConnection
---@param table_name string
---@param rows table<table>
---@return integer? appended
---@return string? error
function M.append_rows(connection, table_name, rows)
  return query_module.append_rows(connection, table_name, rows)
end

---Import delimited lines into a table and display it.
---
---The first line is treated as a header (column names); the remaining lines are
---data rows. All columns are created as VARCHAR and bulk-loaded via the appender
---— much faster than per-row INSERTs. Use this to pull a visual selection or a
---raw delimited buffer into DuckDB for ad-hoc querying.
---
---By default the import lands in the persistent session database, so you can
---query it later (and across Neovim restarts). Pass opts.target = "ephemeral"
---to import into a throwaway in-memory connection instead.
---
---@param lines table<string> Delimited text lines (first = header)
---@param opts table? { delimiter?: string, table_name?: string, target?: string } + display options
function M.import_lines_async(lines, opts)
  opts = opts or {}
  local delimiter = opts.delimiter or ","
  local table_name = opts.table_name or "imported"

  local available, err = ffi_module.is_available()
  if not available then
    vim.notify(string.format("[DuckDB] %s", err), vim.log.levels.ERROR)
    return
  end

  -- Drop blank trailing lines; need at least a header + one data row.
  local rows = {}
  for _, line in ipairs(lines) do
    if not line:match("^%s*$") then
      table.insert(rows, vim.split(line, delimiter, { plain = true }))
    end
  end
  if #rows < 2 then
    vim.notify("[DuckDB] Need a header line plus at least one data row", vim.log.levels.WARN)
    return
  end

  local header = table.remove(rows, 1)

  -- Import persists in the session DB unless explicitly told to be ephemeral.
  local use_session = opts.target ~= "ephemeral"
  local conn, conn_err
  if use_session then
    conn, conn_err = M.session_connection()
  else
    conn, conn_err = query_module.create_connection()
  end
  if not conn then
    vim.notify(string.format("[DuckDB] %s", conn_err), vim.log.levels.ERROR)
    return
  end
  local function release()
    if not use_session then
      query_module.close_connection(conn)
    end
  end
  local function release_after_error()
    if use_session then
      M.recover_session(conn)
    end
    release()
  end

  -- Build CREATE OR REPLACE TABLE with one VARCHAR column per header field.
  -- OR REPLACE lets a re-import overwrite an existing session table cleanly.
  local quoted_table = '"' .. table_name:gsub('"', '""') .. '"'
  local cols = {}
  for _, name in ipairs(header) do
    cols[#cols + 1] = '"' .. name:gsub('"', '""') .. '" VARCHAR'
  end
  local create_sql = string.format("CREATE OR REPLACE TABLE %s (%s)", quoted_table, table.concat(cols, ", "))

  local _, create_err = query_module.execute_query(conn, create_sql)
  if create_err then
    vim.notify(string.format("[DuckDB] Failed to create table: %s", create_err), vim.log.levels.ERROR)
    release_after_error()
    return
  end

  local appended, append_err = query_module.append_rows(conn, table_name, rows)
  if not appended then
    vim.notify(string.format("[DuckDB] Import failed: %s", append_err), vim.log.levels.ERROR)
    release_after_error()
    return
  end

  -- Display the imported table.
  local result, query_err = query_module.execute_query(conn, "SELECT * FROM " .. quoted_table)
  release()
  if not result then
    vim.notify(string.format("[DuckDB] %s", query_err), vim.log.levels.ERROR)
    return
  end

  vim.notify(
    string.format(
      "[DuckDB] Imported %d rows into %s%s",
      appended,
      table_name,
      use_session and " (session)" or ""
    ),
    vim.log.levels.INFO
  )
  ui_module.display_results(result, {
    max_rows = M.config.max_rows,
    max_col_width = M.config.max_col_width,
    title = string.format(" Imported: %s ", table_name),
  })
end

---Run a query against the persistent session database (where imports / CREATE
---results live). No buffer() substitution — this queries the session DB's own
---tables. The session connection stays open afterwards.
---@param query string SQL query
---@param opts table? Options (same as M.query)
function M.query_session_async(query, opts)
  opts = opts or {}
  if not async_preflight() then
    return
  end

  local conn, conn_err = M.session_connection()
  if not conn then
    vim.notify(string.format("[DuckDB] %s", conn_err or "Failed to open session"), vim.log.levels.ERROR)
    return
  end

  run_async(function(on_complete, on_progress)
    -- Session connection is long-lived: do NOT close it in the callback.
    -- run_async needs the connection back, not execute_query_async's cancel function.
    local async_opts = { interval_ms = opts.interval_ms, on_progress = on_progress }
    if not query_module.execute_query_async(conn, query, on_complete, async_opts) then
      return nil
    end
    return conn
  end, function(result, query_err, execution_time_ms)
    if not result then
      vim.notify(string.format("[DuckDB] Query failed: %s", query_err), vim.log.levels.ERROR)
      M.recover_session(conn)
      return
    end
    display_result(result, query, execution_time_ms, opts)
  end, function()
    M.recover_session(conn)
  end)
end

---Reset the session database: close the connection and delete the on-disk file,
---so the next session call starts from an empty database.
function M.session_reset()
  M.close_session()
  local path = session_db_path()
  for _, p in ipairs({ path, path .. ".wal" }) do
    if vim.fn.filereadable(p) == 1 then
      local ok = pcall(os.remove, p)
      if not ok then
        vim.notify(string.format("[DuckDB] Could not remove %s", p), vim.log.levels.WARN)
      end
    end
  end
  vim.notify("[DuckDB] Session database reset", vim.log.levels.INFO)
end

---Show the session database path and the tables it currently holds.
function M.session_info()
  local conn, err = M.session_connection()
  if not conn then
    vim.notify(string.format("[DuckDB] %s", err or "Failed to open session"), vim.log.levels.ERROR)
    return
  end
  local result = query_module.execute_query(conn, "SELECT table_name FROM duckdb_tables() ORDER BY table_name")
  local lines = { "Session database: " .. session_db_path(), "" }
  if result and result.row_count > 0 then
    table.insert(lines, "Tables:")
    for _, row in ipairs(result.rows) do
      table.insert(lines, "  " .. tostring(row[1]))
    end
  else
    table.insert(lines, "No tables yet.")
  end
  vim.notify(table.concat(lines, "\n"), vim.log.levels.INFO)
end

---Query current buffer
---@param query string SQL query
---@param opts table? Options
---@return QueryResult? result
---@return string? error
function M.query_current_buffer(query, opts)
  opts = opts or {}
  opts.buffer = vim.api.nvim_get_current_buf()
  return M.query(query, opts)
end

---Interactive query prompt
---@param opts table? Options
function M.query_prompt(opts)
  opts = opts or {}

  vim.ui.input({
    prompt = "DuckDB Query: ",
    default = "SELECT * FROM buffer LIMIT 10",
  }, function(input)
    if input and input ~= "" then
      M.query_async(input, opts)
    end
  end)
end

---Query from visual selection
---@param opts table? Options
function M.query_visual(opts)
  opts = opts or {}

  -- Exit visual mode to set '< and '> marks
  local esc = vim.api.nvim_replace_termcodes("<Esc>", true, false, true)
  vim.api.nvim_feedkeys(esc, "nx", false)

  -- Get visual selection marks
  local start_pos = vim.fn.getpos("'<")
  local end_pos = vim.fn.getpos("'>")
  local mode = vim.fn.visualmode()

  local lines
  if mode == "V" then
    -- Line-wise: get full lines
    lines = vim.fn.getline(start_pos[2], end_pos[2])
  else
    -- Character-wise or block-wise: use nvim_buf_get_text for accurate extraction
    -- nvim_buf_get_text uses 0-indexed positions
    lines = vim.api.nvim_buf_get_text(
      0,
      start_pos[2] - 1,
      start_pos[3] - 1,
      end_pos[2] - 1,
      end_pos[3],
      {}
    )
  end

  if #lines == 0 then
    vim.notify("[DuckDB] No text selected", vim.log.levels.WARN)
    return
  end

  local query = table.concat(lines, "\n")
  M.query_async(query, opts)
end

---Get buffer schema information
---@param identifier string|number|nil Buffer identifier
---@return table? schema
---@return string? error
function M.get_schema(identifier)
  local buffer_info, err = buffer_module.get_buffer_info(identifier)
  if not buffer_info then
    return nil, err
  end

  -- Execute query to get schema
  local query = "DESCRIBE buffer"
  local result, query_err = M.query(query, {
    buffer = identifier,
    display = "float",
    title = string.format(" Schema: %s ", buffer_info.name),
  })

  return result, query_err
end

---List all available buffers with data
---@return table buffers
function M.list_queryable_buffers()
  local buffers = {}

  for _, bufnr in ipairs(vim.api.nvim_list_bufs()) do
    if vim.api.nvim_buf_is_loaded(bufnr) then
      local name = vim.api.nvim_buf_get_name(bufnr)
      local filetype = vim.api.nvim_buf_get_option(bufnr, "filetype")

      -- Check if buffer is a queryable type
      if
        filetype == "csv"
        or filetype == "json"
        or filetype == "jsonl"
        or filetype == "text"
        or name:match("%.csv$")
        or name:match("%.json$")
        or name:match("%.jsonl$")
        or name:match("%.txt$")
      then
        table.insert(buffers, {
          bufnr = bufnr,
          name = name,
          filetype = filetype,
        })
      end
    end
  end

  return buffers
end

---Execute a query and return results as Lua table
---@param query string SQL query
---@param buffer_id string|number|nil Buffer identifier
---@return table? rows Array of row objects (tables with column name keys)
---@return string? error
function M.query_as_table(query, buffer_id)
  local result, err = query_module.query_buffer(query, buffer_id)
  if not result then
    return nil, err
  end

  local rows = {}
  for _, row in ipairs(result.rows) do
    local obj = {}
    for i, col in ipairs(result.columns) do
      -- Expose SQL NULL as Lua nil in the returned table API.
      local value = row[i]
      if not query_module.is_null(value) then
        obj[col] = value
      end
    end
    table.insert(rows, obj)
  end

  return rows
end

---List the tables a query references (via DuckDB's parser). Understands CTEs,
---subqueries, and joins; CTE aliases are not reported as tables.
---@param query string SQL query to inspect
---@param qualified boolean? Return schema-qualified names (default false)
---@return table<string>? tables Referenced table names, or nil on error
---@return string? error
function M.get_referenced_tables(query, qualified)
  local available, err = ffi_module.is_available()
  if not available then
    return nil, err
  end

  local conn, conn_err = query_module.create_connection()
  if not conn then
    return nil, conn_err
  end

  local tables, tables_err = query_module.get_referenced_tables(conn, query, qualified)
  query_module.close_connection(conn)
  return tables, tables_err
end

---Create a command handler for :DuckDB
---@param args table Command arguments
function M.command_handler(args)
  local query = args.args

  if not query or query == "" then
    M.query_prompt()
    return
  end

  -- Parse options from range/mods
  local opts = {}

  -- Check if visual mode
  if args.range > 0 then
    -- Get visual selection
    local lines = vim.fn.getline(args.line1, args.line2)
    query = table.concat(lines, "\n")
  end

  M.query_async(query, opts)
end

---Setup SQL completion
---@return table completions
function M.get_sql_completions()
  local keywords = {
    "SELECT",
    "FROM",
    "WHERE",
    "GROUP BY",
    "ORDER BY",
    "LIMIT",
    "JOIN",
    "LEFT JOIN",
    "RIGHT JOIN",
    "INNER JOIN",
    "OUTER JOIN",
    "ON",
    "AS",
    "AND",
    "OR",
    "NOT",
    "IN",
    "LIKE",
    "BETWEEN",
    "COUNT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "DISTINCT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "CREATE",
    "DROP",
    "ALTER",
    "HAVING",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "NULL",
    "IS NULL",
    "IS NOT NULL",
    "ASC",
    "DESC",
    "SHOW",
    "buffer", -- Special function
  }

  return keywords
end

---Validate buffer content using DuckDB's parser
---@param identifier string|number|nil Buffer identifier
---@param opts table? Options
---  - show_diagnostics: Show inline diagnostics (default: true)
---  - show_float: Show floating window with results (default: true)
---@return ValidationResult? result
---@return string? error
function M.validate(identifier, opts)
  opts = opts or {}
  local show_diagnostics = opts.show_diagnostics ~= false
  local show_float = opts.show_float ~= false

  -- Check if DuckDB is available
  local available, err = ffi_module.is_available()
  if not available then
    vim.notify(string.format("[DuckDB] %s", err), vim.log.levels.ERROR)
    return nil, err
  end

  -- Validate buffer
  local result, validate_err = validate_module.validate_buffer(identifier)

  if not result then
    vim.notify(string.format("[DuckDB] Validation failed: %s", validate_err), vim.log.levels.ERROR)
    return nil, validate_err
  end

  -- Get buffer info for display
  local buffer_info, _ = buffer_module.get_buffer_info(identifier)
  local bufnr = buffer_info and buffer_info.bufnr or vim.api.nvim_get_current_buf()
  local buffer_name = buffer_info and buffer_info.name or "current buffer"

  -- Set diagnostics if requested
  if show_diagnostics then
    validate_module.set_diagnostics(bufnr, result)
  end

  -- Show floating window if requested
  if show_float then
    validate_module.display_validation_results(result, buffer_name)
  end

  -- Notify user
  if result.valid and #result.errors == 0 and #result.warnings == 0 then
    vim.notify("[DuckDB] Validation passed! ✓", vim.log.levels.INFO)
  elseif #result.errors > 0 then
    vim.notify(string.format("[DuckDB] Validation failed with %d error(s)", #result.errors), vim.log.levels.ERROR)
  else
    vim.notify(
      string.format("[DuckDB] Validation passed with %d warning(s)", #result.warnings),
      vim.log.levels.WARN
    )
  end

  return result
end

---Validate current buffer
---@param opts table? Options
---@return ValidationResult? result
---@return string? error
function M.validate_current_buffer(opts)
  return M.validate(nil, opts)
end

---Clear validation diagnostics for a buffer
---@param identifier string|number|nil Buffer identifier
function M.clear_validation(identifier)
  local buffer_info, _ = buffer_module.get_buffer_info(identifier)
  local bufnr = buffer_info and buffer_info.bufnr or vim.api.nvim_get_current_buf()
  validate_module.clear_diagnostics(bufnr)
  vim.notify("[DuckDB] Cleared validation diagnostics", vim.log.levels.INFO)
end

-- ============================================================================
-- File Format Conversion
-- ============================================================================

-- ============================================================================
-- Query History
-- ============================================================================

---Show query history picker
function M.history()
  local history = require("duckdb.history")
  history.show_picker()
end

---Clear query history
function M.clear_history()
  local history = require("duckdb.history")
  history.clear()
  vim.notify("[DuckDB] History cleared", vim.log.levels.INFO)
end

-- ============================================================================
-- Scratch Buffer
-- ============================================================================

---Open the SQL scratch buffer
function M.scratch()
  local scratch = require("duckdb.scratch")
  scratch.open(M.config)
end

-- ============================================================================
-- Schema Statistics
-- ============================================================================

---Show SUMMARIZE statistics for buffer
---@param identifier string|number|nil Buffer identifier
function M.summary(identifier)
  local available, err = ffi_module.is_available()
  if not available then
    vim.notify(string.format("[DuckDB] %s", err), vim.log.levels.ERROR)
    return
  end

  local buffer_info, buf_err = buffer_module.get_buffer_info(identifier)
  if not buffer_info then
    vim.notify(string.format("[DuckDB] %s", buf_err), vim.log.levels.ERROR)
    return
  end

  M.query("SUMMARIZE SELECT * FROM buffer", {
    buffer = identifier,
    title = string.format(" Summary: %s ", vim.fn.fnamemodify(buffer_info.name, ":t")),
  })
end

---Show column stats hover popup
---@param identifier string|number|nil Buffer identifier
---@param column_name string? Column name (auto-detect from cursor if nil)
function M.hover(identifier, column_name)
  local stats = require("duckdb.stats")
  stats.show_hover(identifier, column_name)
end

-- ============================================================================
-- HTTP Integration
-- ============================================================================

---POST query results to a URL
---@param url string Target URL
function M.post(url)
  local http = require("duckdb.http")

  local bufnr = vim.api.nvim_get_current_buf()
  local metadata = vim.b[bufnr].duckdb_metadata

  if metadata and metadata.result then
    http.interactive_post(url, bufnr)
  else
    vim.notify("[DuckDB] No query result in current buffer. Run a query first.", vim.log.levels.WARN)
  end
end

-- ============================================================================
-- Data Transform with Diff
-- ============================================================================

---Transform data with diff preview
---@param query string SQL query for transformation
---@param opts table? Options
function M.transform(query, opts)
  opts = opts or {}

  local available, err = ffi_module.is_available()
  if not available then
    vim.notify(string.format("[DuckDB] %s", err), vim.log.levels.ERROR)
    return
  end

  local result, query_err = query_module.query_buffer(query, opts.buffer)
  if not result then
    vim.notify(string.format("[DuckDB] Query failed: %s", query_err), vim.log.levels.ERROR)
    return
  end

  local original_buf = vim.api.nvim_get_current_buf()
  local original_name = vim.api.nvim_buf_get_name(original_buf)

  local csv_lines = ui_module.format_as_csv(result)
  local content = table.concat(csv_lines, "\n")

  local temp_buf = vim.api.nvim_create_buf(false, true)
  vim.api.nvim_buf_set_lines(temp_buf, 0, -1, false, csv_lines)
  vim.api.nvim_set_option_value("filetype", "csv", { buf = temp_buf })
  vim.api.nvim_buf_set_name(temp_buf, "DuckDB Transform Preview")

  vim.cmd("vsplit")
  vim.api.nvim_win_set_buf(0, temp_buf)
  vim.cmd("diffthis")

  vim.cmd("wincmd p")
  vim.cmd("diffthis")

  vim.ui.select({ "Apply changes", "Cancel" }, {
    prompt = "Transform result:",
  }, function(choice)
    vim.cmd("diffoff!")

    if choice == "Apply changes" then
      if original_name ~= "" and original_name:match("%.csv$") then
        vim.api.nvim_buf_set_lines(original_buf, 0, -1, false, csv_lines)
        vim.notify("[DuckDB] Transform applied", vim.log.levels.INFO)
      else
        vim.ui.input({
          prompt = "Save transformed data to: ",
          default = vim.fn.getcwd() .. "/transformed.csv",
          completion = "file",
        }, function(path)
          if path and path ~= "" then
            local file = io.open(path, "w")
            if file then
              file:write(content)
              file:close()
              vim.cmd("edit " .. vim.fn.fnameescape(path))
              vim.notify("[DuckDB] Saved to " .. path, vim.log.levels.INFO)
            end
          end
        end)
      end
    end

    local wins = vim.fn.win_findbuf(temp_buf)
    for _, win in ipairs(wins) do
      vim.api.nvim_win_close(win, true)
    end
  end)
end

-- ============================================================================
-- Buffer Name Completion Helper
-- ============================================================================

---Get buffer names for completion
---@return string[]
function M.get_buffer_names()
  local names = {}
  for _, bufnr in ipairs(vim.api.nvim_list_bufs()) do
    if vim.api.nvim_buf_is_loaded(bufnr) then
      local name = vim.api.nvim_buf_get_name(bufnr)
      if name ~= "" then
        local basename = vim.fn.fnamemodify(name, ":t")
        if basename:match("%.csv$") or basename:match("%.json$") or basename:match("%.jsonl$") then
          table.insert(names, basename)
        end
      end
    end
  end
  return names
end

-- ============================================================================
-- File Format Conversion
-- ============================================================================

---Format options for conversion
local format_options = {
  csv = { ext = ".csv", opts = "FORMAT CSV, HEADER" },
  json = { ext = ".json", opts = "FORMAT JSON, ARRAY true" },
  jsonl = { ext = ".jsonl", opts = "FORMAT JSON, ARRAY false" },
  parquet = { ext = ".parquet", opts = "FORMAT PARQUET" },
}

---Internal function to perform the actual conversion
---@param input_path string Source file path
---@param output_path string Destination file path
---@param opts string DuckDB COPY options
function M._do_convert(input_path, output_path, opts)
  -- Detect input format from extension
  local input_ext = vim.fn.fnamemodify(input_path, ":e"):lower()
  local read_fn = ({
    csv = "read_csv",
    json = "read_json",
    jsonl = "read_json",
    parquet = "read_parquet",
  })[input_ext] or "read_csv"

  -- Build COPY TO query
  local query = string.format(
    "COPY (SELECT * FROM %s('%s')) TO '%s' (%s)",
    read_fn,
    input_path:gsub("'", "''"),
    output_path:gsub("'", "''"),
    opts
  )

  local conn, err = query_module.create_connection()
  if not conn then
    vim.notify("[DuckDB] " .. err, vim.log.levels.ERROR)
    return
  end

  local _, query_err = query_module.execute_query(conn, query)
  query_module.close_connection(conn)

  if query_err then
    vim.notify("[DuckDB] Conversion failed: " .. query_err, vim.log.levels.ERROR)
  else
    vim.notify("[DuckDB] Converted to " .. output_path, vim.log.levels.INFO)
    vim.cmd("edit " .. vim.fn.fnameescape(output_path))
  end
end

---Convert current buffer file to another format
---@param format string Target format (csv, json, jsonl, parquet)
---@param output_path string? Optional output path (auto-generated if nil)
function M.convert(format, output_path)
  -- Get current buffer file path
  local input_path = vim.api.nvim_buf_get_name(0)
  if input_path == "" then
    vim.notify("[DuckDB] Buffer has no file path", vim.log.levels.ERROR)
    return
  end

  -- Validate format
  local fmt = format_options[format]
  if not fmt then
    local valid = vim.tbl_keys(format_options)
    table.sort(valid)
    vim.notify(
      "[DuckDB] Unsupported format: " .. format .. ". Valid: " .. table.concat(valid, ", "),
      vim.log.levels.ERROR
    )
    return
  end

  -- Determine output path (auto-name or user-specified)
  if not output_path or output_path == "" then
    local base = vim.fn.fnamemodify(input_path, ":r")
    output_path = base .. fmt.ext
  end

  -- Check if output exists, prompt if so
  if vim.fn.filereadable(output_path) == 1 then
    vim.ui.select({ "Yes", "No" }, {
      prompt = "Overwrite " .. output_path .. "?",
    }, function(choice)
      if choice == "Yes" then
        M._do_convert(input_path, output_path, fmt.opts)
      end
    end)
  else
    M._do_convert(input_path, output_path, fmt.opts)
  end
end

return M
