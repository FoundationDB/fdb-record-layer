# Notes: fdb-relational-jdbc/src/test/java/com/apple/foundationdb/relational/jdbc/JDBCRelationalConnectionTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-relational-jdbc/src/main/java/com/apple/foundationdb/relational/jdbc/JDBCRelationalConnection.java
- fdb-relational-jdbc/src/main/java/com/apple/foundationdb/relational/jdbc/JDBCArrayImpl.java
- fdb-relational-grpc/src/main/java/com/apple/foundationdb/relational/jdbc/TypeConversion.java (toColumn, fromArray)
- fdb-relational-api/src/main/java/com/apple/foundationdb/relational/api/SqlTypeNamesSupport.java
## Explored
- createStatement after close(): returns a statement, no SQLException (CANDIDATE_BUG; embedded driver calls checkOpen())
- unwrap(Runnable.class): ClassCastException instead of SQLException (CANDIDATE_BUG; embedded driver and RelationalConnection default have the same iface.cast pattern)
- createArrayOf("NO_SUCH_TYPE", ...): IllegalStateException from SqlTypeNamesSupport.getSqlTypeCode instead of SQLException (CANDIDATE_BUG)
- createArrayOf("BIGINT", ...) round trip of base type, base type name and elements: PASS
## Rejected
## Untried
- Other methods on a closed connection: prepareStatement, setAutoCommit(false), commit/rollback, getMetaData (likely raw StatusRuntimeException from the shut-down channel), setTransactionIsolation; all lack a closed check
- createArrayOf with a null element (toColumn mismatch -> WRONG_OBJECT_TYPE), and with a null typeName (switch on null -> NPE, JDBC requires SQLException)
- createArrayOf("STRING"/"BINARY"/"BOOLEAN"/"FLOAT"/"DOUBLE") round trips; createArrayOf("ARRAY"/"STRUCT"/"NULL")
- setAutoCommit(true) while a transaction is open must commit pending work (JDBC setAutoCommit javadoc); setAutoCommit(false) then close() leaks or commits?
- commit()/rollback() in auto-commit mode throw SQLException without an error code / SQLState (embedded uses CANNOT_COMMIT_ROLLBACK_WITH_AUTOCOMMIT)
- setSchema/getSchema with URI ?schema= and setOption being forwarded to execute()
- createStruct returns null (TODO #4064, likely not reportable)
