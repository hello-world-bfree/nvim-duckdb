-- Minimal init.lua for running tests
-- This sets up the runtime path to include the plugin and test dependencies

local plenary_dir = os.getenv('PLENARY_DIR') or '/tmp/plenary.nvim'
local plugin_dir = vim.fn.fnamemodify(vim.fn.resolve(vim.fn.expand('<sfile>:p')), ':h:h')

-- Add plugin to runtimepath
vim.opt.runtimepath:append(plugin_dir)
vim.opt.runtimepath:append(plenary_dir)
package.path = plugin_dir .. '/tests/?.lua;' .. package.path

-- Load plenary if available (for advanced tests)
local ok, _ = pcall(require, 'plenary')
if not ok then
  vim.notify('Plenary not found, some tests may be limited', vim.log.levels.WARN)
end

-- DUCKDB_TEST_ENGINE=v2 runs specs on the v2 engine. Specs reload duckdb.query
-- by clearing package.loaded, so the switch hooks every load of the module
-- instead of calling use_engine once here.
local test_engine = os.getenv('DUCKDB_TEST_ENGINE')
if test_engine and test_engine ~= '' and test_engine ~= 'v1' then
  table.insert(package.loaders, 1, function(name)
    if name ~= 'duckdb.query' then
      return nil
    end
    for i = 2, #package.loaders do
      local loader = package.loaders[i](name)
      if type(loader) == 'function' then
        return function(...)
          local mod = loader(...)
          mod.use_engine(test_engine)
          return mod
        end
      end
    end
    return nil
  end)
end

-- Set up basic vim options for testing
vim.o.swapfile = false
vim.o.backup = false
vim.o.writebackup = false

-- Enable loading plugin
vim.cmd([[runtime plugin/duckdb.lua]])
