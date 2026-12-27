# query-engine Specification

## Purpose

Defines how the plugin executes queries without blocking the editor, which execution engine it uses, and how cancellation and progress are reported to the user.

## Requirements

### Requirement: Engine selection
The plugin SHALL accept an `engine` setup option with values `"v1"` and `"v2"`, defaulting to `"v1"`. Any other value SHALL be rejected at setup with an error naming the allowed values.

#### Scenario: Default engine
- **WHEN** the user calls `setup({})`
- **THEN** queries run on the `v1` engine

#### Scenario: Invalid engine value
- **WHEN** the user calls `setup({ engine = "v3" })`
- **THEN** setup reports an error naming `"v1"` and `"v2"` as the allowed values

### Requirement: Fallback when v2 is unavailable
When `engine = "v2"` is configured and C API v2 is unavailable, the plugin SHALL use the `v1` engine and show one warning per Neovim session.

#### Scenario: v2 configured on DuckDB 1.5
- **GIVEN** the loaded library is DuckDB 1.5.x
- **AND** the user configured `engine = "v2"`
- **WHEN** the user runs two queries
- **THEN** both queries return results
- **AND** exactly one warning says the `v2` engine is unavailable and `v1` is in use

### Requirement: Engines return equivalent results
For the same query and data, the `v2` engine SHALL return the same column names, column types, row values, and error messages as the `v1` engine, apart from differences DuckDB itself introduces between its C APIs.

#### Scenario: Same query on both engines
- **GIVEN** DuckDB 2.0 is loaded
- **WHEN** the same query over the same buffer data runs once with `engine = "v1"` and once with `engine = "v2"`
- **THEN** the rendered results are identical

### Requirement: Queries do not block the editor
On either engine, an asynchronous query SHALL leave Neovim responsive to input while the query runs.

#### Scenario: Long query on the v2 engine
- **GIVEN** `engine = "v2"` is active
- **WHEN** the user starts a query that runs for several seconds
- **THEN** the user can move the cursor and edit buffers before the result arrives

### Requirement: Cancellation is reported as cancelled
On the `v2` engine, cancelling a running query SHALL end it with a cancelled outcome that is distinct from a query error. The user SHALL see a cancellation notice, not an error message.

#### Scenario: User cancels a running query
- **GIVEN** `engine = "v2"` is active and a query is running
- **WHEN** the user cancels it
- **THEN** the query stops, the user sees that it was cancelled, and no error is reported

### Requirement: Query progress is visible
On the `v2` engine, the plugin SHALL show the progress of a running query as a percentage while DuckDB can estimate it. It SHALL show no percentage while DuckDB cannot estimate progress.

#### Scenario: Progress during a long scan
- **GIVEN** `engine = "v2"` is active
- **WHEN** a query that scans a large table runs for longer than one second
- **THEN** the plugin shows a progress percentage that does not decrease over the run

### Requirement: One running statement per connection
On either engine, starting a query on a connection that already has a running statement SHALL fail at once with an error that says the connection is busy, SHALL NOT wait for the running statement, and SHALL NOT affect the running statement.

#### Scenario: Second query while one is running
- **GIVEN** either engine is active and a query is running on the session connection
- **WHEN** the user starts another query on the session connection
- **THEN** the second query fails at once with a "connection busy" error
- **AND** the first query completes normally
