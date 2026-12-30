# Notes: fdb-relational-server/src/test/java/com/apple/foundationdb/relational/server/jdbc/v1/JDBCServiceTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-relational-server/src/main/java/com/apple/foundationdb/relational/server/jdbc/v1/JDBCService.java
- fdb-relational-server/src/main/java/com/apple/foundationdb/relational/server/jdbc/v1/TransactionRequestHandler.java
- fdb-relational-server/src/main/java/com/apple/foundationdb/relational/server/FRL.java
- fdb-relational-server/src/main/java/com/apple/foundationdb/relational/server/TransactionalToken.java
## Explored
- JDBCService.scan: CANDIDATE BUG. FRL.scan closes the embedded connection before returning the live RecordLayerResultSet; JDBCService.scan reads all rows, calls onNext + onCompleted, then the try-with-resources close() of the result set throws "Connection is closed!" (RecordLayerResultSet.close -> connection.canCommit -> checkOpen) and onError is called after onCompleted. Rows themselves are returned correctly (30 rows).
- JDBCService.execute query row count: equals number of returned rows (pass).
- TransactionRequestHandler commit -> new insert -> rollback on the same stream: only the committed row survives (pass).
- TransactionRequestHandler commit/rollback before any statement: SQLException returned as error payload, stream stays usable afterwards (pass; see Rejected).
## Rejected
- Commit/rollback right after entering autoCommit=off (no token yet) should succeed: the embedded EmbeddedRelationalConnection.commit/rollback also throw "No transaction to commit" when no transaction is active, so the error is consistent with intended semantics.
## Untried
- JDBCService.get: FRL.get also returns the result set after closing the connection (IteratorResultSet, likely harmless) - verify close() does not raise onError after onCompleted.
- Transactional stream reuses the first request's database/schema token for later requests targeting a different database/schema.
- Transactional execute ignores request options after the token is created (MAX_ROWS etc. from later requests).
- TransactionRequestHandler.onNext with a RuntimeException (e.g. unknown request type) throws instead of calling onError; check what the gRPC client sees.
- Transactional insertRequest with empty data / missing table name (no validation like checkInsertRequest).
- execute with Parameters containing named + positional parameters; array parameters with unknown element type.
