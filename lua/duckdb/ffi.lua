---@class DuckDBFFI
---@field C table FFI C namespace
local M = {}

local ffi = require('ffi')

-- Guard against multiple ffi.cdef calls (LuaJIT doesn't allow redefining types)
-- This is necessary for test environments that reload modules
if not pcall(ffi.typeof, 'duckdb_database') then
  -- DuckDB C API declarations (Modern API - v1.5.4)
  -- Source: https://github.com/duckdb/duckdb/blob/main/src/include/duckdb.h
  ffi.cdef[[
    // Basic type definitions
    typedef uint64_t idx_t;

    // Type enumeration (complete as of v1.5.4)
    typedef enum {
      DUCKDB_TYPE_INVALID = 0,
      DUCKDB_TYPE_BOOLEAN = 1,
      DUCKDB_TYPE_TINYINT = 2,
      DUCKDB_TYPE_SMALLINT = 3,
      DUCKDB_TYPE_INTEGER = 4,
      DUCKDB_TYPE_BIGINT = 5,
      DUCKDB_TYPE_UTINYINT = 6,
      DUCKDB_TYPE_USMALLINT = 7,
      DUCKDB_TYPE_UINTEGER = 8,
      DUCKDB_TYPE_UBIGINT = 9,
      DUCKDB_TYPE_FLOAT = 10,
      DUCKDB_TYPE_DOUBLE = 11,
      DUCKDB_TYPE_TIMESTAMP = 12,
      DUCKDB_TYPE_DATE = 13,
      DUCKDB_TYPE_TIME = 14,
      DUCKDB_TYPE_INTERVAL = 15,
      DUCKDB_TYPE_HUGEINT = 16,
      DUCKDB_TYPE_VARCHAR = 17,
      DUCKDB_TYPE_BLOB = 18,
      DUCKDB_TYPE_DECIMAL = 19,
      DUCKDB_TYPE_TIMESTAMP_S = 20,
      DUCKDB_TYPE_TIMESTAMP_MS = 21,
      DUCKDB_TYPE_TIMESTAMP_NS = 22,
      DUCKDB_TYPE_ENUM = 23,
      DUCKDB_TYPE_LIST = 24,
      DUCKDB_TYPE_STRUCT = 25,
      DUCKDB_TYPE_MAP = 26,
      DUCKDB_TYPE_UUID = 27,
      DUCKDB_TYPE_UNION = 28,
      DUCKDB_TYPE_BIT = 29,
      DUCKDB_TYPE_TIME_TZ = 30,
      DUCKDB_TYPE_TIMESTAMP_TZ = 31,
      DUCKDB_TYPE_UHUGEINT = 32,
      DUCKDB_TYPE_ARRAY = 33,
      DUCKDB_TYPE_ANY = 34,
      DUCKDB_TYPE_BIGNUM = 35,
      DUCKDB_TYPE_SQLNULL = 36,
      DUCKDB_TYPE_STRING_LITERAL = 37,
      DUCKDB_TYPE_INTEGER_LITERAL = 38,
      DUCKDB_TYPE_TIME_NS = 39,
      DUCKDB_TYPE_GEOMETRY = 40,
      DUCKDB_TYPE_VARIANT = 41,
      DUCKDB_TYPE_TIMESTAMP_TZ_NS = 42,
    } duckdb_type;

    typedef enum {
      DuckDBSuccess = 0,
      DuckDBError = 1
    } duckdb_state;

    // Statement type (kind of SQL statement that produced a result)
    typedef enum {
      DUCKDB_STATEMENT_TYPE_INVALID = 0,
      DUCKDB_STATEMENT_TYPE_SELECT = 1,
      DUCKDB_STATEMENT_TYPE_INSERT = 2,
      DUCKDB_STATEMENT_TYPE_UPDATE = 3,
      DUCKDB_STATEMENT_TYPE_EXPLAIN = 4,
      DUCKDB_STATEMENT_TYPE_DELETE = 5,
      DUCKDB_STATEMENT_TYPE_PREPARE = 6,
      DUCKDB_STATEMENT_TYPE_CREATE = 7,
      DUCKDB_STATEMENT_TYPE_EXECUTE = 8,
      DUCKDB_STATEMENT_TYPE_ALTER = 9,
      DUCKDB_STATEMENT_TYPE_TRANSACTION = 10,
      DUCKDB_STATEMENT_TYPE_COPY = 11,
      DUCKDB_STATEMENT_TYPE_ANALYZE = 12,
      DUCKDB_STATEMENT_TYPE_VARIABLE_SET = 13,
      DUCKDB_STATEMENT_TYPE_CREATE_FUNC = 14,
      DUCKDB_STATEMENT_TYPE_DROP = 15,
      DUCKDB_STATEMENT_TYPE_EXPORT = 16,
      DUCKDB_STATEMENT_TYPE_PRAGMA = 17,
      DUCKDB_STATEMENT_TYPE_VACUUM = 18,
      DUCKDB_STATEMENT_TYPE_CALL = 19,
      DUCKDB_STATEMENT_TYPE_SET = 20,
      DUCKDB_STATEMENT_TYPE_LOAD = 21,
      DUCKDB_STATEMENT_TYPE_RELATION = 22,
      DUCKDB_STATEMENT_TYPE_EXTENSION = 23,
      DUCKDB_STATEMENT_TYPE_LOGICAL_PLAN = 24,
      DUCKDB_STATEMENT_TYPE_ATTACH = 25,
      DUCKDB_STATEMENT_TYPE_DETACH = 26,
      DUCKDB_STATEMENT_TYPE_MULTI = 27,
      DUCKDB_STATEMENT_TYPE_COPY_DATABASE = 28,
      DUCKDB_STATEMENT_TYPE_UPDATE_EXTENSIONS = 29,
      DUCKDB_STATEMENT_TYPE_MERGE_INTO = 30,
    } duckdb_statement_type;

    // Error category enumeration (as of v1.5.4)
    typedef enum duckdb_error_type {
      DUCKDB_ERROR_INVALID = 0,
      DUCKDB_ERROR_OUT_OF_RANGE = 1,
      DUCKDB_ERROR_CONVERSION = 2,
      DUCKDB_ERROR_UNKNOWN_TYPE = 3,
      DUCKDB_ERROR_DECIMAL = 4,
      DUCKDB_ERROR_MISMATCH_TYPE = 5,
      DUCKDB_ERROR_DIVIDE_BY_ZERO = 6,
      DUCKDB_ERROR_OBJECT_SIZE = 7,
      DUCKDB_ERROR_INVALID_TYPE = 8,
      DUCKDB_ERROR_SERIALIZATION = 9,
      DUCKDB_ERROR_TRANSACTION = 10,
      DUCKDB_ERROR_NOT_IMPLEMENTED = 11,
      DUCKDB_ERROR_EXPRESSION = 12,
      DUCKDB_ERROR_CATALOG = 13,
      DUCKDB_ERROR_PARSER = 14,
      DUCKDB_ERROR_PLANNER = 15,
      DUCKDB_ERROR_SCHEDULER = 16,
      DUCKDB_ERROR_EXECUTOR = 17,
      DUCKDB_ERROR_CONSTRAINT = 18,
      DUCKDB_ERROR_INDEX = 19,
      DUCKDB_ERROR_STAT = 20,
      DUCKDB_ERROR_CONNECTION = 21,
      DUCKDB_ERROR_SYNTAX = 22,
      DUCKDB_ERROR_SETTINGS = 23,
      DUCKDB_ERROR_BINDER = 24,
      DUCKDB_ERROR_NETWORK = 25,
      DUCKDB_ERROR_OPTIMIZER = 26,
      DUCKDB_ERROR_NULL_POINTER = 27,
      DUCKDB_ERROR_IO = 28,
      DUCKDB_ERROR_INTERRUPT = 29,
      DUCKDB_ERROR_FATAL = 30,
      DUCKDB_ERROR_INTERNAL = 31,
      DUCKDB_ERROR_INVALID_INPUT = 32,
      DUCKDB_ERROR_OUT_OF_MEMORY = 33,
      DUCKDB_ERROR_PERMISSION = 34,
      DUCKDB_ERROR_PARAMETER_NOT_RESOLVED = 35,
      DUCKDB_ERROR_PARAMETER_NOT_ALLOWED = 36,
      DUCKDB_ERROR_DEPENDENCY = 37,
      DUCKDB_ERROR_HTTP = 38,
      DUCKDB_ERROR_MISSING_EXTENSION = 39,
      DUCKDB_ERROR_AUTOLOAD = 40,
      DUCKDB_ERROR_SEQUENCE = 41,
      DUCKDB_INVALID_CONFIGURATION = 42,
      DUCKDB_ERROR_DATA_CORRUPTION = 43,
      DUCKDB_ERROR_RESOURCE_IN_USE = 44
    } duckdb_error_type;

    // Opaque handle types (modern API uses void*)
    typedef void *duckdb_database;
    typedef void *duckdb_connection;
    typedef void *duckdb_data_chunk;
    typedef void *duckdb_vector;
    typedef void *duckdb_logical_type;
    typedef void *duckdb_prepared_statement;
    typedef void *duckdb_extracted_statements;
    typedef void *duckdb_pending_result;
    typedef void *duckdb_appender;
    typedef void *duckdb_value;

    // Pending execution state (drives task-by-task execution)
    typedef enum {
      DUCKDB_PENDING_RESULT_READY = 0,
      DUCKDB_PENDING_RESULT_NOT_READY = 1,
      DUCKDB_PENDING_ERROR = 2,
      DUCKDB_PENDING_NO_TASKS_AVAILABLE = 3
    } duckdb_pending_state;

    // LIST metadata entry (offset + length into the child vector)
    typedef struct { uint64_t offset; uint64_t length; } duckdb_list_entry;

    // String structure with inline optimization
    // Strings <= 12 bytes are stored inline, larger ones use pointer
    typedef struct {
      union {
        struct {
          uint32_t length;
          char prefix[4];
          char *ptr;
        } pointer;
        struct {
          uint32_t length;
          char inlined[12];
        } inlined;
      } value;
    } duckdb_string_t;

    // Date/time structures
    typedef struct { int32_t days; } duckdb_date;
    typedef struct { int64_t micros; } duckdb_time;
    typedef struct { int64_t micros; } duckdb_timestamp;
    typedef struct { int32_t months; int32_t days; int64_t micros; } duckdb_interval;
    typedef struct { uint64_t lower; int64_t upper; } duckdb_hugeint;
    typedef struct { uint64_t lower; uint64_t upper; } duckdb_uhugeint;

    // Result struct - use accessor functions, not direct field access
    typedef struct {
      idx_t deprecated_column_count;
      idx_t deprecated_row_count;
      idx_t deprecated_rows_changed;
      void *deprecated_columns;
      char *deprecated_error_message;
      void *internal_data;
    } duckdb_result;

    // Database operations
    duckdb_state duckdb_open(const char* path, duckdb_database* out_database);
    duckdb_state duckdb_open_ext(const char* path, duckdb_database* out_database, void* config, char** out_error);
    void duckdb_close(duckdb_database* database);

    // Connection operations
    duckdb_state duckdb_connect(duckdb_database database, duckdb_connection* out_connection);
    void duckdb_disconnect(duckdb_connection* connection);

    // Query operations
    duckdb_state duckdb_query(duckdb_connection connection, const char* query, duckdb_result* out_result);
    void duckdb_destroy_result(duckdb_result* result);

    // Result error handling
    const char* duckdb_result_error(duckdb_result* result);
    duckdb_error_type duckdb_result_error_type(duckdb_result* result);

    // Statement kind that produced this result (SELECT vs DDL/DML etc.)
    duckdb_statement_type duckdb_result_statement_type(duckdb_result result);

    // Result metadata accessors
    const char* duckdb_column_name(duckdb_result* result, idx_t col);
    duckdb_type duckdb_column_type(duckdb_result* result, idx_t col);
    duckdb_logical_type duckdb_column_logical_type(duckdb_result* result, idx_t col);
    idx_t duckdb_column_count(duckdb_result* result);
    idx_t duckdb_row_count(duckdb_result* result);
    idx_t duckdb_rows_changed(duckdb_result* result);

    // Data Chunk API (modern approach for reading results)
    duckdb_data_chunk duckdb_fetch_chunk(duckdb_result result);
    idx_t duckdb_data_chunk_get_size(duckdb_data_chunk chunk);
    idx_t duckdb_data_chunk_get_column_count(duckdb_data_chunk chunk);
    duckdb_vector duckdb_data_chunk_get_vector(duckdb_data_chunk chunk, idx_t col_idx);
    void duckdb_destroy_data_chunk(duckdb_data_chunk *chunk);

    // Vector API (column data access)
    void *duckdb_vector_get_data(duckdb_vector vector);
    uint64_t *duckdb_vector_get_validity(duckdb_vector vector);
    duckdb_logical_type duckdb_vector_get_column_type(duckdb_vector vector);

    // Validity mask operations
    bool duckdb_validity_row_is_valid(uint64_t *validity, idx_t row);

    // Logical type operations
    duckdb_type duckdb_get_type_id(duckdb_logical_type type);
    void duckdb_destroy_logical_type(duckdb_logical_type *type);

    // Nested logical type accessors (LIST / ARRAY / STRUCT / MAP / ENUM)
    duckdb_logical_type duckdb_list_type_child_type(duckdb_logical_type type);
    duckdb_logical_type duckdb_array_type_child_type(duckdb_logical_type type);
    idx_t duckdb_array_type_array_size(duckdb_logical_type type);
    idx_t duckdb_struct_type_child_count(duckdb_logical_type type);
    char *duckdb_struct_type_child_name(duckdb_logical_type type, idx_t index);
    duckdb_logical_type duckdb_struct_type_child_type(duckdb_logical_type type, idx_t index);
    duckdb_logical_type duckdb_map_type_key_type(duckdb_logical_type type);
    duckdb_logical_type duckdb_map_type_value_type(duckdb_logical_type type);
    duckdb_type duckdb_enum_internal_type(duckdb_logical_type type);
    char *duckdb_enum_dictionary_value(duckdb_logical_type type, idx_t index);

    // Nested vector accessors (descend into child vectors)
    duckdb_vector duckdb_list_vector_get_child(duckdb_vector vector);
    duckdb_vector duckdb_array_vector_get_child(duckdb_vector vector);
    duckdb_vector duckdb_struct_vector_get_child(duckdb_vector vector, idx_t index);

    // Decimal logical type accessors (width/scale/internal storage type)
    uint8_t duckdb_decimal_width(duckdb_logical_type type);
    uint8_t duckdb_decimal_scale(duckdb_logical_type type);
    duckdb_type duckdb_decimal_internal_type(duckdb_logical_type type);

    // Library version
    const char *duckdb_library_version();

    // Table-name introspection: which tables a query references.
    // Returns a duckdb_value holding a LIST of VARCHAR.
    duckdb_value duckdb_get_table_names(duckdb_connection connection, const char* query, bool qualified);

    // duckdb_value accessors (for reading the LIST returned above)
    void duckdb_destroy_value(duckdb_value* value);
    idx_t duckdb_get_list_size(duckdb_value value);
    duckdb_value duckdb_get_list_child(duckdb_value value, idx_t index);
    char *duckdb_get_varchar(duckdb_value value);

    // Prepared statements
    duckdb_state duckdb_prepare(duckdb_connection connection, const char* query, duckdb_prepared_statement* out_prepared_statement);
    void duckdb_destroy_prepare(duckdb_prepared_statement* prepared_statement);
    const char* duckdb_prepare_error(duckdb_prepared_statement prepared_statement);
    duckdb_state duckdb_bind_boolean(duckdb_prepared_statement prepared_statement, idx_t param_idx, bool val);
    duckdb_state duckdb_bind_int8(duckdb_prepared_statement prepared_statement, idx_t param_idx, int8_t val);
    duckdb_state duckdb_bind_int16(duckdb_prepared_statement prepared_statement, idx_t param_idx, int16_t val);
    duckdb_state duckdb_bind_int32(duckdb_prepared_statement prepared_statement, idx_t param_idx, int32_t val);
    duckdb_state duckdb_bind_int64(duckdb_prepared_statement prepared_statement, idx_t param_idx, int64_t val);
    duckdb_state duckdb_bind_uint8(duckdb_prepared_statement prepared_statement, idx_t param_idx, uint8_t val);
    duckdb_state duckdb_bind_uint16(duckdb_prepared_statement prepared_statement, idx_t param_idx, uint16_t val);
    duckdb_state duckdb_bind_uint32(duckdb_prepared_statement prepared_statement, idx_t param_idx, uint32_t val);
    duckdb_state duckdb_bind_uint64(duckdb_prepared_statement prepared_statement, idx_t param_idx, uint64_t val);
    duckdb_state duckdb_bind_float(duckdb_prepared_statement prepared_statement, idx_t param_idx, float val);
    duckdb_state duckdb_bind_double(duckdb_prepared_statement prepared_statement, idx_t param_idx, double val);
    duckdb_state duckdb_bind_varchar(duckdb_prepared_statement prepared_statement, idx_t param_idx, const char* val);
    duckdb_state duckdb_bind_null(duckdb_prepared_statement prepared_statement, idx_t param_idx);
    duckdb_state duckdb_execute_prepared(duckdb_prepared_statement prepared_statement, duckdb_result* out_result);

    // Parameter introspection / binding helpers
    idx_t duckdb_nparams(duckdb_prepared_statement prepared_statement);
    const char* duckdb_parameter_name(duckdb_prepared_statement prepared_statement, idx_t index);
    duckdb_state duckdb_clear_bindings(duckdb_prepared_statement prepared_statement);

    // Extract statements (split a multi-statement script into prepared statements)
    idx_t duckdb_extract_statements(duckdb_connection connection, const char* query, duckdb_extracted_statements* out_extracted_statements);
    duckdb_state duckdb_prepare_extracted_statement(duckdb_connection connection, duckdb_extracted_statements extracted_statements, idx_t index, duckdb_prepared_statement* out_prepared_statement);
    const char* duckdb_extract_statements_error(duckdb_extracted_statements extracted_statements);
    void duckdb_destroy_extracted(duckdb_extracted_statements* extracted_statements);

    // Interrupt a running query (cancel from another point in the event loop)
    void duckdb_interrupt(duckdb_connection connection);

    // Pending result interface (task-by-task, non-blocking execution)
    duckdb_state duckdb_pending_prepared(duckdb_prepared_statement prepared_statement, duckdb_pending_result* out_result);
    void duckdb_destroy_pending(duckdb_pending_result* pending_result);
    const char* duckdb_pending_error(duckdb_pending_result pending_result);
    duckdb_pending_state duckdb_pending_execute_task(duckdb_pending_result pending_result);
    duckdb_pending_state duckdb_pending_execute_check_state(duckdb_pending_result pending_result);
    duckdb_state duckdb_execute_pending(duckdb_pending_result pending_result, duckdb_result* out_result);
    bool duckdb_pending_execution_is_finished(duckdb_pending_state pending_state);

    // Appender (fast bulk insert into an existing table)
    duckdb_state duckdb_appender_create(duckdb_connection connection, const char* schema, const char* table, duckdb_appender* out_appender);
    const char* duckdb_appender_error(duckdb_appender appender);
    duckdb_state duckdb_appender_flush(duckdb_appender appender);
    duckdb_state duckdb_appender_close(duckdb_appender appender);
    duckdb_state duckdb_appender_destroy(duckdb_appender* appender);
    duckdb_state duckdb_appender_end_row(duckdb_appender appender);
    duckdb_state duckdb_append_varchar(duckdb_appender appender, const char* val);
    duckdb_state duckdb_append_null(duckdb_appender appender);

    // Memory management
    void duckdb_free(void* ptr);
    void* duckdb_malloc(size_t size);
  ]]
end

-- C API v2 declarations, copied from duckdb_v2.h at v2.0.1. Declaring them is
-- harmless against a 1.5 library: LuaJIT resolves a symbol only when it is
-- first indexed, so nothing here is looked up until `M.has_v2` says it exists.
-- Only the functions the plugin calls are declared. The header marks them
-- "unstable" (they may change shape in 2.1); recheck these signatures against
-- the header before raising the supported 2.x version.
if not pcall(ffi.typeof, 'duckdb_v2_connection_handle') then
  ffi.cdef[[
    // DUCKDB_V2_ERROR is an enum padded to 32 bits by its 0x7FFFFFFF member.
    // Values the plugin compares against are in M.v2_error.
    typedef int32_t DUCKDB_V2_ERROR;

    typedef enum DUCKDB_V2_TOKEN_TYPE {
      DUCKDB_V2_TOKEN_TYPE_INVALID = 0,
      DUCKDB_V2_TOKEN_TYPE_KEYWORD = 1,
      DUCKDB_V2_TOKEN_TYPE_IDENTIFIER = 2,
      DUCKDB_V2_TOKEN_TYPE_STRING_LITERAL = 3,
      DUCKDB_V2_TOKEN_TYPE_NUMBER_LITERAL = 4,
      DUCKDB_V2_TOKEN_TYPE_OPERATOR = 5,
      DUCKDB_V2_TOKEN_TYPE_COMMENT = 6,
      DUCKDB_V2_TOKEN_TYPE_TERMINATOR = 7,
      DUCKDB_V2_TOKEN_TYPE_END_OF_INPUT = 8,
      DUCKDB_V2_TOKEN_TYPE_MAX_ENUM = 0x7FFFFFFF,
    } DUCKDB_V2_TOKEN_TYPE;

    typedef struct duckdb_v2_str {
      const char *ptr;
      idx_t len;
    } duckdb_v2_str;

    typedef struct _duckdb_v2_environment { void *internal_ptr; } * duckdb_v2_environment_handle;
    typedef struct _duckdb_v2_instance { void *internal_ptr; } * duckdb_v2_instance_handle;
    typedef struct _duckdb_v2_connection { void *internal_ptr; } * duckdb_v2_connection_handle;
    typedef struct _duckdb_v2_error_info { void *internal_ptr; } * duckdb_v2_error_info_handle;
    typedef struct _duckdb_v2_token_iterator { void *internal_ptr; } * duckdb_v2_token_iterator_handle;

    // errors
    DUCKDB_V2_ERROR duckdb_v2_error_info_get_code(duckdb_v2_error_info_handle info, DUCKDB_V2_ERROR *out_code);
    DUCKDB_V2_ERROR duckdb_v2_error_info_get_text(duckdb_v2_error_info_handle info, duckdb_v2_str *out_text);
    DUCKDB_V2_ERROR duckdb_v2_error_info_destroy(duckdb_v2_error_info_handle *info);

    // environment / instance / connection
    DUCKDB_V2_ERROR duckdb_v2_environment_create(duckdb_v2_environment_handle *out_env,
                                                 duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_environment_destroy(duckdb_v2_environment_handle *env);
    DUCKDB_V2_ERROR duckdb_v2_instance_create(duckdb_v2_environment_handle env,
                                              duckdb_v2_instance_handle *out_instance,
                                              duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_instance_destroy(duckdb_v2_instance_handle *instance);
    DUCKDB_V2_ERROR duckdb_v2_connection_create(duckdb_v2_instance_handle instance,
                                                duckdb_v2_connection_handle *out_conn,
                                                duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_connection_destroy(duckdb_v2_connection_handle *conn);

    // tokenizer
    DUCKDB_V2_ERROR duckdb_v2_tokenize_sql(duckdb_v2_connection_handle conn, const duckdb_v2_str *sql,
                                           duckdb_v2_token_iterator_handle *out_iterator,
                                           duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_token_iterator_next(duckdb_v2_token_iterator_handle iterator,
                                                  DUCKDB_V2_TOKEN_TYPE *out_type, idx_t *out_start,
                                                  idx_t *out_length, duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_token_iterator_destroy(duckdb_v2_token_iterator_handle *iterator);

    // Execution engine (query_v2.lua). Enums padded to 32 bits by a 0x7FFFFFFF
    // member are declared as int32_t, like DUCKDB_V2_ERROR.
    typedef int32_t DUCKDB_V2_LOGICAL_TYPE_ID;
    typedef int32_t DUCKDB_V2_STATEMENT_TYPE;
    typedef int32_t DUCKDB_V2_RESULT_TYPE;
    typedef int32_t DUCKDB_V2_RESULT_STEP_STATUS;
    typedef uint32_t duckdb_v2_sel_t;
    typedef duckdb_v2_str duckdb_v2_identifier_t;

    typedef struct _duckdb_v2_logical_type { void *internal_ptr; } * duckdb_v2_logical_type_handle;
    typedef struct _duckdb_v2_value { void *internal_ptr; } * duckdb_v2_value_handle;
    typedef struct _duckdb_v2_result { void *internal_ptr; } * duckdb_v2_result_handle;
    typedef struct _duckdb_v2_data_chunk { void *internal_ptr; } * duckdb_v2_data_chunk_handle;
    typedef struct _duckdb_v2_vector { void *internal_ptr; } * duckdb_v2_vector_handle;
    typedef struct _duckdb_v2_attach_options { void *internal_ptr; } * duckdb_v2_attach_options_handle;
    typedef struct _duckdb_v2_schema { void *internal_ptr; } * duckdb_v2_schema_handle;
    typedef struct _duckdb_v2_sql_statement { void *internal_ptr; } * duckdb_v2_sql_statement_handle;
    typedef struct _duckdb_v2_statement_iterator { void *internal_ptr; } * duckdb_v2_statement_iterator_handle;

    typedef struct duckdb_v2_bytes {
      union {
        struct {
          uint32_t length;
          char prefix[4];
          char *ptr;
        } pointer;
        struct {
          uint32_t length;
          char inlined[12];
        } inlined;
      } value;
    } duckdb_v2_bytes;

    typedef struct duckdb_v2_vector_view {
      const void *data;
      const uint64_t *validity;
      const duckdb_v2_sel_t *sel;
      idx_t count;
    } duckdb_v2_vector_view;

    typedef struct duckdb_v2_list_entry {
      idx_t offset;
      idx_t length;
    } duckdb_v2_list_entry;

    typedef struct duckdb_v2_hugeint_t {
      uint64_t lower;
      int64_t upper;
    } duckdb_v2_hugeint_t;

    typedef struct duckdb_v2_uhugeint_t {
      uint64_t lower;
      uint64_t upper;
    } duckdb_v2_uhugeint_t;

    typedef struct duckdb_v2_interval_t {
      int32_t months;
      int32_t days;
      int64_t micros;
    } duckdb_v2_interval_t;

    // instance
    DUCKDB_V2_ERROR duckdb_v2_instance_attach(duckdb_v2_instance_handle instance,
                                              const duckdb_v2_identifier_t *name, const duckdb_v2_str *path,
                                              duckdb_v2_attach_options_handle options, bool make_default,
                                              duckdb_v2_error_info_handle *err);

    // statements
    DUCKDB_V2_ERROR duckdb_v2_parse_sql(duckdb_v2_connection_handle conn, const char *sql,
                                        bool apply_invalidation_policy,
                                        duckdb_v2_statement_iterator_handle *out_iterator,
                                        duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_statement_iterator_next(duckdb_v2_statement_iterator_handle iterator,
                                                      duckdb_v2_sql_statement_handle *out_statement,
                                                      duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_statement_iterator_destroy(duckdb_v2_statement_iterator_handle *iterator);
    DUCKDB_V2_ERROR duckdb_v2_sql_statement_destroy(duckdb_v2_sql_statement_handle *statement);
    DUCKDB_V2_ERROR duckdb_v2_statement_execute(duckdb_v2_connection_handle conn,
                                                duckdb_v2_sql_statement_handle statement,
                                                const duckdb_v2_identifier_t *parameter_names,
                                                const duckdb_v2_value_handle *parameter_values,
                                                idx_t parameter_count, duckdb_v2_result_handle *out_result,
                                                duckdb_v2_error_info_handle *err);

    // results
    DUCKDB_V2_ERROR duckdb_v2_result_destroy(duckdb_v2_result_handle *result);
    DUCKDB_V2_ERROR duckdb_v2_result_step(duckdb_v2_result_handle result,
                                          duckdb_v2_data_chunk_handle *out_chunk,
                                          DUCKDB_V2_RESULT_STEP_STATUS *out_status,
                                          duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_result_fetch_chunk(duckdb_v2_result_handle result,
                                                 duckdb_v2_data_chunk_handle *out_chunk,
                                                 duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_result_drain(duckdb_v2_result_handle result, idx_t *out_rows_changed,
                                           duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_result_get_result_type(duckdb_v2_result_handle result,
                                                     DUCKDB_V2_RESULT_TYPE *out_type,
                                                     duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_result_get_statement_type(duckdb_v2_result_handle result,
                                                        DUCKDB_V2_STATEMENT_TYPE *out_type,
                                                        duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_result_get_schema(duckdb_v2_result_handle result,
                                                duckdb_v2_schema_handle *out_schema,
                                                duckdb_v2_error_info_handle *err);

    // schema
    DUCKDB_V2_ERROR duckdb_v2_schema_get_count(duckdb_v2_schema_handle schema, idx_t *out_count,
                                               duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_schema_get_field(duckdb_v2_schema_handle schema, idx_t index,
                                               duckdb_v2_identifier_t *out_name,
                                               duckdb_v2_logical_type_handle *out_type,
                                               duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_schema_destroy(duckdb_v2_schema_handle *schema);

    // data chunks and vectors
    DUCKDB_V2_ERROR duckdb_v2_data_chunk_destroy(duckdb_v2_data_chunk_handle *chunk);
    DUCKDB_V2_ERROR duckdb_v2_data_chunk_get_size(duckdb_v2_data_chunk_handle chunk, idx_t *out_size,
                                                  duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_data_chunk_get_vector(duckdb_v2_data_chunk_handle chunk, idx_t index,
                                                    duckdb_v2_vector_handle *out_vector,
                                                    duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_vector_get_view(duckdb_v2_vector_handle vector, duckdb_v2_vector_view *out_view,
                                              duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_vector_flatten(duckdb_v2_vector_handle vector, duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_vector_get_child(duckdb_v2_vector_handle vector, idx_t index,
                                               duckdb_v2_vector_handle *out_child,
                                               duckdb_v2_error_info_handle *err);

    // logical types and values
    DUCKDB_V2_ERROR duckdb_v2_logical_type_destroy(duckdb_v2_logical_type_handle *type);
    DUCKDB_V2_ERROR duckdb_v2_logical_type_get_id(duckdb_v2_logical_type_handle type,
                                                  DUCKDB_V2_LOGICAL_TYPE_ID *out_id,
                                                  duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_logical_type_get_param_count(duckdb_v2_logical_type_handle type,
                                                           idx_t *out_count, duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_logical_type_get_param(duckdb_v2_logical_type_handle type, idx_t index,
                                                     duckdb_v2_identifier_t *out_name,
                                                     duckdb_v2_value_handle *out_value,
                                                     duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_value_destroy(duckdb_v2_value_handle *value);
    DUCKDB_V2_ERROR duckdb_v2_value_get_type(duckdb_v2_value_handle value,
                                             duckdb_v2_logical_type_handle *out_type,
                                             duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_value_get_varchar(duckdb_v2_value_handle value, duckdb_v2_str *out,
                                                duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_value_get_utinyint(duckdb_v2_value_handle value, uint8_t *out,
                                                 duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_value_get_bigint(duckdb_v2_value_handle value, int64_t *out,
                                               duckdb_v2_error_info_handle *err);

    // async execution: parameters, values and interruption
    typedef struct _duckdb_v2_factory { void *internal_ptr; } * duckdb_v2_factory_handle;
    DUCKDB_V2_ERROR duckdb_v2_connection_get_factory(duckdb_v2_connection_handle conn,
                                                     duckdb_v2_factory_handle *out_factory,
                                                     duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_connection_interrupt(duckdb_v2_connection_handle conn,
                                                   duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_connection_progress_get(duckdb_v2_connection_handle conn, double *out_percentage,
                                                      uint64_t *out_rows_processed,
                                                      uint64_t *out_total_rows_to_process,
                                                      duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_sql_statement_get_parameter_count(duckdb_v2_sql_statement_handle statement,
                                                                idx_t *out_count,
                                                                duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_factory_create_type_from_id(
        duckdb_v2_factory_handle factory, DUCKDB_V2_LOGICAL_TYPE_ID type_id,
        const duckdb_v2_identifier_t *param_names, const duckdb_v2_value_handle *param_values,
        idx_t param_count, duckdb_v2_logical_type_handle *out_type, duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_value_create_null(duckdb_v2_factory_handle factory,
                                                duckdb_v2_logical_type_handle type,
                                                duckdb_v2_value_handle *out_value,
                                                duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_value_create_varchar(duckdb_v2_factory_handle factory,
                                                   const duckdb_v2_str *in_value,
                                                   duckdb_v2_value_handle *out_value,
                                                   duckdb_v2_error_info_handle *err);

    // append_rows: rows written into a column data collection, bound to an INSERT
    typedef struct _duckdb_v2_arena { void *internal_ptr; } * duckdb_v2_arena_handle;
    typedef struct _duckdb_v2_column_data_collection { void *internal_ptr; } * duckdb_v2_column_data_collection_handle;
    typedef struct _duckdb_v2_column_data_collection_append_state {
      void *internal_ptr;
    } * duckdb_v2_column_data_collection_append_state_handle;
    DUCKDB_V2_ERROR duckdb_v2_data_chunk_create(duckdb_v2_factory_handle factory,
                                                const duckdb_v2_logical_type_handle *types, idx_t column_count,
                                                duckdb_v2_data_chunk_handle *out_chunk,
                                                duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_vector_set_size(duckdb_v2_vector_handle vector, idx_t size,
                                              duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_vector_set_null(duckdb_v2_vector_handle vector, idx_t row,
                                              duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_vector_get_data_mutable(duckdb_v2_vector_handle vector, void **out_data,
                                                      duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_vector_get_arena(duckdb_v2_vector_handle vector, duckdb_v2_arena_handle *out_arena,
                                               duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_arena_allocate(duckdb_v2_arena_handle arena, idx_t byte_len, uint8_t **out_ptr,
                                             duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_column_data_collection_create(
        duckdb_v2_factory_handle factory, const duckdb_v2_logical_type_handle *types_array, idx_t types_count,
        duckdb_v2_column_data_collection_handle *out_collection, duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_column_data_collection_destroy(duckdb_v2_column_data_collection_handle *collection);
    DUCKDB_V2_ERROR duckdb_v2_column_data_collection_append_state_create(
        duckdb_v2_column_data_collection_handle collection,
        duckdb_v2_column_data_collection_append_state_handle *out_state, duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_column_data_collection_append_state_destroy(
        duckdb_v2_column_data_collection_append_state_handle *state);
    DUCKDB_V2_ERROR duckdb_v2_column_data_collection_append(
        duckdb_v2_column_data_collection_handle collection,
        duckdb_v2_column_data_collection_append_state_handle state, duckdb_v2_data_chunk_handle chunk,
        duckdb_v2_error_info_handle *err);
    DUCKDB_V2_ERROR duckdb_v2_statement_add_collection(duckdb_v2_sql_statement_handle statement,
                                                       const duckdb_v2_identifier_t *name,
                                                       duckdb_v2_column_data_collection_handle collection,
                                                       const duckdb_v2_identifier_t *column_names,
                                                       idx_t column_count, duckdb_v2_error_info_handle *err);
  ]]
end

-- Try to load DuckDB library
local function try_load_library()
  local lib_names = {
    'libduckdb.so',      -- Linux
    'libduckdb.dylib',   -- macOS
    'duckdb.dll',        -- Windows
    'duckdb',            -- Generic
    -- dlopen of a bare name skips these on some macOS setups (and DYLD_* is
    -- stripped whenever a SIP-protected shell sits between the user and nvim),
    -- so name the usual install locations explicitly.
    '/opt/homebrew/lib/libduckdb.dylib',
    '/usr/local/lib/libduckdb.dylib',
  }

  for _, name in ipairs(lib_names) do
    local ok, lib = pcall(ffi.load, name)
    if ok then
      return lib
    end
  end

  return nil
end

M.lib = try_load_library()
M.C = M.lib

-- C API v2 ships as one unit in libduckdb >= 2.0, so one sentinel symbol stands
-- for all of it. Probing by symbol rather than by version string keeps working
-- for dev builds whose version strings carry suffixes.
M.has_v2 = M.lib ~= nil and pcall(function()
  return M.lib.duckdb_v2_tokenize_sql
end)

---DUCKDB_V2_ERROR values the plugin compares against (duckdb_v2.h, v2.0.1)
M.v2_error = {
  NONE = 0,
  API = 1,
  INPUT_INVALID = 2001,
  RESOURCE_IN_USE = 3001,
  DATABASE_TRANSACTION = 6002,
  RUNTIME_INTERRUPT = 8003,
}

---v1 `error_type_names` category for each DUCKDB_V2_ERROR code, so both engines
---prefix error messages with the same "[CATEGORY]". A code absent here gets no
---prefix, as v1 does for INVALID.
M.v2_error_category = {
  [1001] = "IO", [1002] = "IO", [1003] = "IO", [1004] = "IO",
  [1005] = "NETWORK", [1006] = "HTTP",
  [2001] = "INVALID_INPUT", [2002] = "INVALID_INPUT", [2003] = "OUT_OF_RANGE", [2004] = "OBJECT_SIZE",
  [3001] = "RESOURCE_IN_USE", [3002] = "OUT_OF_MEMORY", [3003] = "CONNECTION", [3004] = "DEPENDENCY",
  [3005] = "MISSING_EXTENSION", [3006] = "AUTOLOAD",
  [4001] = "CONVERSION", [4002] = "UNKNOWN_TYPE", [4003] = "INVALID_TYPE", [4004] = "MISMATCH_TYPE",
  [4005] = "DECIMAL", [4006] = "DIVIDE_BY_ZERO",
  [5001] = "PARSER", [5002] = "SYNTAX", [5003] = "BINDER", [5004] = "PLANNER", [5005] = "OPTIMIZER",
  [5006] = "EXPRESSION", [5007] = "EXECUTOR", [5008] = "SCHEDULER", [5009] = "NOT_IMPLEMENTED",
  [5010] = "PARAMETER_NOT_RESOLVED", [5011] = "PARAMETER_NOT_ALLOWED",
  [6001] = "CATALOG", [6002] = "TRANSACTION", [6003] = "CONSTRAINT", [6004] = "INDEX",
  [6005] = "SEQUENCE", [6006] = "STAT", [6007] = "SERIALIZATION",
  [7001] = "SETTINGS", [7002] = "INVALID_CONFIGURATION", [7003] = "PERMISSION",
  [8001] = "INTERNAL", [8002] = "FATAL", [8003] = "INTERRUPT", [8004] = "NULL_POINTER",
}

---v1 `types` id for each DUCKDB_V2_LOGICAL_TYPE_ID, so v2 results report the
---column type ids v1 does. Ids missing here (UNION, BIT, BIGNUM, GEOMETRY, ...)
---render as a type-name placeholder in both engines.
M.v2_type_to_v1 = {
  [1] = 36, -- SQLNULL
  [10] = 1, [11] = 2, [12] = 3, [13] = 4, [14] = 5, -- BOOLEAN .. BIGINT
  [15] = 13, [16] = 14, -- DATE, TIME
  [17] = 20, [18] = 21, [19] = 12, [20] = 22, -- TIMESTAMP_S, _MS, TIMESTAMP, _NS
  [21] = 19, [22] = 10, [23] = 11, -- DECIMAL, FLOAT, DOUBLE
  [25] = 17, [26] = 18, [27] = 15, -- VARCHAR, BLOB, INTERVAL
  [28] = 6, [29] = 7, [30] = 8, [31] = 9, -- UTINYINT .. UBIGINT
  [32] = 31, [33] = 42, [34] = 30, [35] = 39, -- TIMESTAMP_TZ, TIMESTAMP_TZ_NS, TIME_TZ, TIME_NS
  [36] = 29, [39] = 35, [49] = 32, [50] = 16, [54] = 27, [60] = 40, -- BIT, BIGNUM, UHUGEINT, HUGEINT, UUID, GEOMETRY
  [100] = 25, [101] = 24, [102] = 26, [104] = 23, [107] = 28, [108] = 33, -- STRUCT, LIST, MAP, ENUM, UNION, ARRAY
}

---DUCKDB_V2_RESULT_TYPE values (duckdb_v2.h, v2.0.1)
M.v2_result_type = { QUERY_RESULT = 0, CHANGED_ROWS = 1, NOTHING = 2 }

---DUCKDB_V2_RESULT_STEP_STATUS values (duckdb_v2.h, v2.0.1)
M.v2_step_status = { WAITING = 0, CHUNK = 1, FINISHED = 2, CANCELLED = 3 }

---v1 `duckdb_statement_type` for each DUCKDB_V2_STATEMENT_TYPE that differs.
---The two enums agree from DROP (15) through MERGE_INTO (30) and on 0-3 and 5-6;
---v2 moved CREATE, EXPLAIN and everything from EXECUTE to CREATE_FUNC.
M.v2_statement_type_to_v1 = {
  [4] = 7, -- CREATE
  [7] = 8, [8] = 9, [9] = 10, [10] = 11, [11] = 12, [12] = 13, [13] = 14, -- EXECUTE .. CREATE_FUNC
  [14] = 4, -- EXPLAIN
}

---Check if DuckDB library is available
---@return boolean available
---@return string? error
function M.is_available()
  if M.lib then
    return true
  end
  return false, "DuckDB library not found. Please install libduckdb."
end

---Type name mapping (complete as of v1.5.4)
M.type_names = {
  [0] = "INVALID",
  [1] = "BOOLEAN",
  [2] = "TINYINT",
  [3] = "SMALLINT",
  [4] = "INTEGER",
  [5] = "BIGINT",
  [6] = "UTINYINT",
  [7] = "USMALLINT",
  [8] = "UINTEGER",
  [9] = "UBIGINT",
  [10] = "FLOAT",
  [11] = "DOUBLE",
  [12] = "TIMESTAMP",
  [13] = "DATE",
  [14] = "TIME",
  [15] = "INTERVAL",
  [16] = "HUGEINT",
  [17] = "VARCHAR",
  [18] = "BLOB",
  [19] = "DECIMAL",
  [20] = "TIMESTAMP_S",
  [21] = "TIMESTAMP_MS",
  [22] = "TIMESTAMP_NS",
  [23] = "ENUM",
  [24] = "LIST",
  [25] = "STRUCT",
  [26] = "MAP",
  [27] = "UUID",
  [28] = "UNION",
  [29] = "BIT",
  [30] = "TIME_TZ",
  [31] = "TIMESTAMP_TZ",
  [32] = "UHUGEINT",
  [33] = "ARRAY",
  [34] = "ANY",
  [35] = "BIGNUM",
  [36] = "SQLNULL",
  [37] = "STRING_LITERAL",
  [38] = "INTEGER_LITERAL",
  [39] = "TIME_NS",
  [40] = "GEOMETRY",
  [41] = "VARIANT",
  [42] = "TIMESTAMP_TZ_NS",
}

---Type constants for cleaner code
M.types = {
  INVALID = 0,
  BOOLEAN = 1,
  TINYINT = 2,
  SMALLINT = 3,
  INTEGER = 4,
  BIGINT = 5,
  UTINYINT = 6,
  USMALLINT = 7,
  UINTEGER = 8,
  UBIGINT = 9,
  FLOAT = 10,
  DOUBLE = 11,
  TIMESTAMP = 12,
  DATE = 13,
  TIME = 14,
  INTERVAL = 15,
  HUGEINT = 16,
  VARCHAR = 17,
  BLOB = 18,
  DECIMAL = 19,
  TIMESTAMP_S = 20,
  TIMESTAMP_MS = 21,
  TIMESTAMP_NS = 22,
  ENUM = 23,
  LIST = 24,
  STRUCT = 25,
  MAP = 26,
  UUID = 27,
  UNION = 28,
  BIT = 29,
  TIME_TZ = 30,
  TIMESTAMP_TZ = 31,
  UHUGEINT = 32,
  ARRAY = 33,
  ANY = 34,
  BIGNUM = 35,
  SQLNULL = 36,
  STRING_LITERAL = 37,
  INTEGER_LITERAL = 38,
  TIME_NS = 39,
  GEOMETRY = 40,
  VARIANT = 41,
  TIMESTAMP_TZ_NS = 42,
}

---Error category names indexed by duckdb_error_type enum value (as of v1.5.4)
M.error_type_names = {
  [0] = "INVALID",
  [1] = "OUT_OF_RANGE",
  [2] = "CONVERSION",
  [3] = "UNKNOWN_TYPE",
  [4] = "DECIMAL",
  [5] = "MISMATCH_TYPE",
  [6] = "DIVIDE_BY_ZERO",
  [7] = "OBJECT_SIZE",
  [8] = "INVALID_TYPE",
  [9] = "SERIALIZATION",
  [10] = "TRANSACTION",
  [11] = "NOT_IMPLEMENTED",
  [12] = "EXPRESSION",
  [13] = "CATALOG",
  [14] = "PARSER",
  [15] = "PLANNER",
  [16] = "SCHEDULER",
  [17] = "EXECUTOR",
  [18] = "CONSTRAINT",
  [19] = "INDEX",
  [20] = "STAT",
  [21] = "CONNECTION",
  [22] = "SYNTAX",
  [23] = "SETTINGS",
  [24] = "BINDER",
  [25] = "NETWORK",
  [26] = "OPTIMIZER",
  [27] = "NULL_POINTER",
  [28] = "IO",
  [29] = "INTERRUPT",
  [30] = "FATAL",
  [31] = "INTERNAL",
  [32] = "INVALID_INPUT",
  [33] = "OUT_OF_MEMORY",
  [34] = "PERMISSION",
  [35] = "PARAMETER_NOT_RESOLVED",
  [36] = "PARAMETER_NOT_ALLOWED",
  [37] = "DEPENDENCY",
  [38] = "HTTP",
  [39] = "MISSING_EXTENSION",
  [40] = "AUTOLOAD",
  [41] = "SEQUENCE",
  [42] = "INVALID_CONFIGURATION",
  [43] = "DATA_CORRUPTION",
  [44] = "RESOURCE_IN_USE",
}

---Statement type enum values (subset commonly surfaced in results)
M.statement_type = {
  INVALID = 0,
  SELECT = 1,
  INSERT = 2,
  UPDATE = 3,
  EXPLAIN = 4,
  DELETE = 5,
  CREATE = 7,
  ALTER = 9,
  COPY = 11,
  DROP = 15,
  PRAGMA = 17,
  ATTACH = 25,
  DETACH = 26,
}

---Human verb for a statement type, for "Query OK" messages. nil = no special verb.
M.statement_verb = {
  [2] = "inserted",
  [3] = "updated",
  [5] = "deleted",
  [11] = "copied",
}

---Pending execution states (returned by duckdb_pending_execute_check_state)
M.pending_state = {
  READY = 0,
  NOT_READY = 1,
  ERROR = 2,
  NO_TASKS_AVAILABLE = 3,
}

---Extract string from duckdb_string_t structure
---Handles both inline (<=12 bytes) and pointer-based storage
---@param str_ptr ffi.cdata* Pointer to duckdb_string_t
---@return string
function M.extract_string(str_ptr)
  local len = str_ptr.value.inlined.length
  if len <= 12 then
    -- Inline string (not null-terminated, use explicit length)
    return ffi.string(str_ptr.value.inlined.inlined, len)
  else
    -- Pointer-based string
    return ffi.string(str_ptr.value.pointer.ptr, str_ptr.value.pointer.length)
  end
end

return M
