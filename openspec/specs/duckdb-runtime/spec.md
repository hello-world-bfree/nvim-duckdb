# duckdb-runtime Specification

## Purpose

Defines which DuckDB library versions the plugin runs on, how it detects optional C API features in the loaded library, and how it stays usable when version behaviour differs.

## Requirements

### Requirement: Supported DuckDB versions
The plugin SHALL load and run all existing features against DuckDB 1.5.x and 2.0.x shared libraries. Versions below 1.5.0 SHALL be reported as unsupported.

#### Scenario: Plugin runs on DuckDB 1.5
- **GIVEN** the loaded `libduckdb` is version 1.5.x
- **WHEN** the user runs a query, an import, or `:DuckDBTables`
- **THEN** the command succeeds as it did before this change

#### Scenario: Plugin runs on DuckDB 2.0
- **GIVEN** the loaded `libduckdb` is version 2.0.x
- **WHEN** the user runs a query, an import, or `:DuckDBTables`
- **THEN** the command succeeds with the same output as on 1.5 for the same data, except where DuckDB 2.0 itself changed SQL semantics

### Requirement: Optional C API feature detection
The plugin SHALL determine at load time whether the library exports C API v2, without raising an error when it does not. Features that need C API v2 SHALL be unavailable when it is absent, and every other feature SHALL keep working.

#### Scenario: C API v2 absent
- **GIVEN** the loaded library is DuckDB 1.5.x
- **WHEN** the plugin loads
- **THEN** no error is raised, and C API v2 is reported as unavailable

#### Scenario: C API v2 present
- **GIVEN** the loaded library is DuckDB 2.0.x
- **WHEN** the plugin loads
- **THEN** C API v2 is reported as available

### Requirement: Column types introduced in 2.0 are rendered
Result rendering SHALL display values of type `TIMESTAMP_TZ_NS` as timestamps with nanosecond precision, and columns of type `SQLNULL` as NULL in every row.

#### Scenario: Nanosecond timestamp with time zone
- **GIVEN** DuckDB 2.0 is loaded
- **WHEN** the user runs `SELECT '2026-01-02 03:04:05.123456789+00'::TIMESTAMPTZ_NS AS t`
- **THEN** the result shows the timestamp with all nine fractional digits, not an "unsupported type" placeholder

#### Scenario: Untyped NULL column
- **GIVEN** DuckDB 2.0 is loaded
- **WHEN** the user runs `SELECT NULL AS n`
- **THEN** the result shows one row whose `n` cell renders as NULL

### Requirement: Session connection recovers from an aborted transaction
When a statement on the persistent session connection fails and leaves an explicit transaction aborted, the plugin SHALL roll the transaction back and tell the user it did so. The next query on the session connection SHALL then run normally.

#### Scenario: Error inside an explicit transaction
- **GIVEN** the user ran `BEGIN` on the session connection
- **WHEN** a later statement in that transaction fails
- **THEN** the user sees the statement's error and a notice that the transaction was rolled back
- **AND** the next query on the session connection succeeds without the user running `ROLLBACK`

#### Scenario: Error outside a transaction
- **GIVEN** no explicit transaction is open on the session connection
- **WHEN** a statement fails
- **THEN** the user sees only the statement's error, with no rollback notice

### Requirement: Health check reports runtime capabilities
`:checkhealth duckdb` SHALL report the loaded DuckDB version, whether it meets the 1.5.0 minimum, and whether C API v2 is available. When C API v2 is unavailable, it SHALL list the features that are off as a result.

#### Scenario: Health check on 1.5
- **GIVEN** the loaded library is DuckDB 1.5.x
- **WHEN** the user runs `:checkhealth duckdb`
- **THEN** the report shows the version as supported, and a warning that C API v2 is unavailable, naming the tokenizer-based statement detection and the `v2` engine

#### Scenario: Health check on 2.0
- **GIVEN** the loaded library is DuckDB 2.0.x
- **WHEN** the user runs `:checkhealth duckdb`
- **THEN** the report shows the version as supported and C API v2 as available
