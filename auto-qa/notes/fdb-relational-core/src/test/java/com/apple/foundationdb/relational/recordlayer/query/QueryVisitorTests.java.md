# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/query/QueryVisitorTests.java
## Visits
- 2026-12-21 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/QueryVisitor.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/ExpressionVisitor.java (visitUpdatedElement)
- fdb-relational-core/src/main/antlr/RelationalParser.g4 (updatedElement, updateStatement, deleteStatement, tableSourceItem)
- docs/sphinx/source/reference/sql_commands/DML/UPDATE.rst, DELETE.rst
## Explored
- TEST_FILE only checks visitFullDescribeStatement throws; joins (visitOuterJoin, USING, collapse) are covered by
  auto-qa/notes/yaml-tests/src/test/resources/join-tests-outer.yamsql.md, not repeated here.
- UPDATE SET with the same column twice (also `T.name` + `name`): CANDIDATE BUG, Guava IllegalArgumentException
  "Multiple entries with same key" from ImmutableMap.Builder.build (QueryVisitor ~980-982), SQLState XXXXX.
- UPDATE SET col = DEFAULT (grammar line 496 accepts it): CANDIDATE BUG, NullPointerException in
  ExpressionVisitor.visitUpdatedElement (ctx.expression() is null), SQLState XXXXX.
- INSERT ... VALUES (DEFAULT, ...): syntax error 42601 (grammar does not accept it there), fine.
- No-FROM SELECT: COUNT(*) = 1, SUM(2)/MAX(3) correct, also inside a derived table: correct.
- Inline VALUES type promotion (with and without AS v(x)), NULL rows, plan cache with INT vs DOUBLE rows: correct.
- Inline VALUES with mismatched arity / incompatible types: proper 42F20 / 22000 errors.
- CTE named like a table reads the base table in its own definition; chained CTEs; CTE self-join; non-recursive
  WITH RECURSIVE; CTE alias count mismatch (42F10): correct.
- UNION ALL INT with DOUBLE promotes; arity mismatch 42F64; UNION ALL in derived table with outer WHERE: correct.
- INSERT with column reordering; INSERT INTO T SELECT ... FROM T (no Halloween loop, 4 rows): correct.
- DELETE ... RETURNING id, name: correct. DELETE/SELECT ... LIMIT: 0AF00 unsupported, fine.
## Rejected
- UPDATE ... RETURNING name (unqualified): 42703; the convention is RETURNING "new".name. Not a bug.
- UPDATE T AS x ... WHERE x.id = 1: grammar accepts the alias but visitUpdateStatement ignores ctx.uid() (42703).
  Alias is not in the documented UPDATE syntax (UPDATE.diagram), so no spec to cite.
- UPDATE T SET id = id + 1 (primary-key change): RecordDoesNotExistException (XXXXX), by design the update plan
  saves with ERROR_IF_NOT_EXISTS_OR_RECORD_TYPE_CHANGED (RecordQueryUpdatePlan ~104). Only the error code is poor;
  not reported.
- SELECT 1 AS a ORDER BY a (no FROM): UnableToPlanException 0AF02; Cascades has no in-memory sort, known limitation.
- SELECT (SELECT COUNT(*) FROM T) without FROM: syntax error (grammar), not a visitor issue.
## Untried
- DELETE ... ORDER BY (grammar accepts it, visitor silently ignores it); harmless without LIMIT.
- UPDATE/DELETE ... RETURNING never pop the plan fragment (visitUpdateStatement/visitDeleteStatement); look for a
  nested context (e.g. a stored/temporary function body or a prepared re-execution) where the leaked fragment matters.
- UPDATE of a nested struct field (SET stats.school_name = ...) together with SET stats = ... (overlapping paths,
  not equal keys, so the ImmutableMap check does not catch it).
- Recursive CTE with TRAVERSAL ORDER and column aliases; recursive CTE referenced twice in the main query.
- hasAggregations probe: select-list scalar subquery that contains an aggregate (should not make the outer query grouped).
