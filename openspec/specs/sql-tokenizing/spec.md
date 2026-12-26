# sql-tokenizing Specification

## Purpose

Defines how the plugin finds statement boundaries in buffer text, so that running "the statement under the cursor" selects the statement the user means.

## Requirements

### Requirement: Statement under cursor respects SQL lexing
When C API v2 is available, running the statement under the cursor in the scratch buffer SHALL determine statement boundaries from SQL tokens. A `;` inside a string literal, a quoted identifier, or a comment SHALL NOT end a statement.

#### Scenario: Semicolon inside a string literal
- **GIVEN** C API v2 is available
- **AND** the scratch buffer contains `SELECT 'a;b' AS x;` on line 1 and `SELECT 2;` on line 2
- **WHEN** the user runs the statement under the cursor with the cursor on line 1
- **THEN** the plugin runs `SELECT 'a;b' AS x` and the result shows `a;b`

#### Scenario: Semicolon inside a comment
- **GIVEN** C API v2 is available
- **AND** the scratch buffer contains a multi-line statement whose middle line ends in `-- note;`
- **WHEN** the user runs the statement under the cursor
- **THEN** the plugin runs the whole multi-line statement

#### Scenario: Multiple statements on one line
- **GIVEN** C API v2 is available
- **AND** a line contains `SELECT 1; SELECT 2;`
- **WHEN** the user runs the statement under the cursor with the cursor on `SELECT 2`
- **THEN** the plugin runs `SELECT 2`

### Requirement: Line-based fallback without C API v2
When C API v2 is unavailable, statement-under-cursor detection SHALL behave as it did before this change.

#### Scenario: DuckDB 1.5 loaded
- **GIVEN** the loaded library is DuckDB 1.5.x
- **WHEN** the user runs the statement under the cursor
- **THEN** statement boundaries are found by lines ending in `;`, as before this change

### Requirement: Tokenizing does not touch user databases
Tokenizing SHALL NOT read or modify the session database or any user-opened database.

#### Scenario: Tokenizing with a session open
- **GIVEN** the session database has an open explicit transaction
- **WHEN** the plugin tokenizes scratch buffer text
- **THEN** the session transaction state is unchanged
