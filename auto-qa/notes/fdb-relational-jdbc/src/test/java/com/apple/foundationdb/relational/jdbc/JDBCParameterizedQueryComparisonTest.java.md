# Notes: fdb-relational-jdbc/src/test/java/com/apple/foundationdb/relational/jdbc/JDBCParameterizedQueryComparisonTest.java
## Visits
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
## Production code
- fdb-relational-jdbc/src/main/java/com/apple/foundationdb/relational/jdbc/JDBCRelationalPreparedStatement.java
- fdb-relational-jdbc/src/main/java/com/apple/foundationdb/relational/jdbc/ParameterHelper.java
- fdb-relational-jdbc/src/main/java/com/apple/foundationdb/relational/jdbc/JDBCRelationalStatement.java
- fdb-relational-jdbc/src/main/java/com/apple/foundationdb/relational/jdbc/JDBCRelationalConnection.java
- fdb-relational-server/src/main/java/com/apple/foundationdb/relational/server/FRL.java (executeInternal, toParameterValue)
- fdb-relational-server/src/main/java/com/apple/foundationdb/relational/server/jdbc/v1/TransactionRequestHandler.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/EmbeddedRelationalPreparedStatement.java
## Explored
- setString(name, null): embedded inserts NULL; JDBC throws NullPointerException from Column.Builder.setString (ParameterHelper.ofString). CANDIDATE BUG. Same code path for positional setString(int, null) and setBytes(..., null) (ByteString.copyFrom(null)).
- setObject(name, null) over JDBC: works (ofObject NULL branch -> ofNull).
- Mixed unnamed (?) and named (?name) markers in one INSERT and SELECT: same on both drivers.
- Same named parameter used twice in one statement, statement re-executed after rebinding: works on both.
- Named parameters with auto-commit off (TransactionRequestHandler path), insert + select in txn then commit: works on both.
## Rejected
- (none)
## Untried
- Gaps in positional indexes over JDBC: client sends TreeMap values as a list, server re-numbers them 1..n, so setLong(2, x) without index 1 binds x to marker 1 (pre-existing, not named-specific). Compare error with embedded.
- Named vector parameter (setObject(name, HalfRealVector)) over JDBC into a vector column.
- Empty array / array with null elements bound to a named parameter over JDBC.
- Named parameter with a continuation (setMaxRows + EXECUTE CONTINUATION) over JDBC.
- Unbound named parameter: compare error code between JDBC and embedded.
- Case sensitivity of named parameter names (?Val vs setLong("val")) on both drivers.
