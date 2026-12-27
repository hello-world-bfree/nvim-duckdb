-- Compare two plenary run logs, one per engine, from the same libduckdb >= 2.0:
--   nvim -l tests/compare_engine_runs.lua <v1.log> <v2.log>
-- Exits non-zero unless both runs are clean and pass the same tests. Tests the
-- v1 run reports as pending "(v2 engine only)" (helpers.it_v2_engine) are the one
-- allowed difference.
--
-- A spec file that plenary kills on its timeout prints no summary, and its
-- remaining tests vanish from the log rather than fail, so every "Testing:"
-- header must be matched by a "Success:" summary.

local ENGINE_ONLY = ' (v2 engine only)'

local function read_run(path)
  local file = assert(io.open(path, 'r'), 'cannot open ' .. path)
  local run = { passed = {}, engine_only = {}, failed = {}, files = 0, summaries = 0, errors = 0 }
  for line in file:lines() do
    line = line:gsub('\27%[[%d;]*m', '')
    local status, desc = line:match('^(%a+)%s*||%s*(.-)%s*$')
    if status == 'Success' then
      run.passed[desc] = true
    elseif status == 'Pending' and desc:sub(-#ENGINE_ONLY) == ENGINE_ONLY then
      run.engine_only[desc:sub(1, -#ENGINE_ONLY - 1)] = true
    elseif status == 'Fail' or status == 'Errors' then
      run.failed[#run.failed + 1] = desc
    elseif line:match('^Testing:') then
      run.files = run.files + 1
    elseif line:match('^Success:') then
      run.summaries = run.summaries + 1
    else
      local count = tonumber(line:match('^Errors%s*:%s*(%d+)') or line:match('^Failed%s*:%s*(%d+)'))
      if count then
        run.errors = run.errors + count
      end
    end
  end
  file:close()
  return run
end

local problems = {}
local function problem(fmt, ...)
  problems[#problems + 1] = string.format(fmt, ...)
end

local runs = { v1 = read_run(assert(arg[1], 'usage: <v1.log> <v2.log>')), v2 = read_run(assert(arg[2])) }
for name, run in pairs(runs) do
  if run.files == 0 then
    problem('%s: no spec files ran', name)
  end
  if run.summaries ~= run.files then
    problem('%s: %d spec files started but %d finished (killed by timeout?)', name, run.files, run.summaries)
  end
  if run.errors > 0 or #run.failed > 0 then
    problem('%s: %d failures/errors: %s', name, math.max(run.errors, #run.failed), table.concat(run.failed, '; '))
  end
end

for desc in pairs(runs.v1.passed) do
  if not runs.v2.passed[desc] then
    problem('passes on v1 only: %s', desc)
  end
end
for desc in pairs(runs.v2.passed) do
  if not runs.v1.passed[desc] and not runs.v1.engine_only[desc] then
    problem('passes on v2 only: %s', desc)
  end
end

if #problems > 0 then
  io.stderr:write(table.concat(problems, '\n') .. '\n')
  os.exit(1)
end
local count = 0
for _ in pairs(runs.v2.passed) do
  count = count + 1
end
print(string.format('Engines pass the same %d tests (%d v2-engine-only).', count, vim.tbl_count(runs.v1.engine_only)))
