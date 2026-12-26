# Spec Delta

## MODIFIED Requirements

### Requirement: One running statement per connection
On either engine, starting a query on a connection that already has a running statement SHALL fail at once with an error that says the connection is busy, SHALL NOT wait for the running statement, and SHALL NOT affect the running statement.

#### Scenario: Second query while one is running
- **GIVEN** either engine is active and a query is running on the session connection
- **WHEN** the user starts another query on the session connection
- **THEN** the second query fails at once with a "connection busy" error
- **AND** the first query completes normally
