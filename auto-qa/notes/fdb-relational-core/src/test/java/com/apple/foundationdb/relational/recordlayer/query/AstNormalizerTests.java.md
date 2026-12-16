# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/query/AstNormalizerTests.java
## Visits
- 2026-11-16 65f9c37bc
- 2026-11-18 56547041b (revisit after 1ee946b42 "Remove parameter names from the canonical query string")
- 2026-11-27 915aa0e3f (revisit after b48e84264 positional binding of `?` #4945 and 71f2cd9f3 LIKE pattern/escape expressions #4942)
- 2026-12-16 e93b2a893 (AstNormalizer unchanged since 915aa0e3f; only final-class / Type.maximumType / synthetic table changes nearby)
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/AstNormalizer.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/PreparedParams.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/MutablePlanGenerationContext.java (value-free constraints, literal dedup)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/Literals.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/metadata/RecordLayerSchemaTemplate.java (temp routines now sorted by normalized description)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/PlanValidator.java (binding hash check for continuations)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/ParseHelpers.java (unnamedParameterIndexes: rank of each QUESTION token)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/ExpressionVisitor.java (visitLikePredicate, escape now an expression)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/DdlVisitor.java (temp function: description substring, lazy body compile in the CREATE's context)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/PatternForLikeValue.java (runtime validation of pattern/escape)
## Explored
- Value-free (declared, unbound) named param in an all-constant IN list: cache key equals the bound one (PASS).
- Value-free named param used as the whole IN list (`in ?p`, declared BIGINT ARRAY): cache key equals the bound array one (PASS).
- Value-free STRING param: plan constraint equals the bound one (PASS).
- Value-free named param referenced twice (`id >= ?p and id <= ?p`): warmed constraint lacks the literal-equality member a bound plan has (rejected earlier, see Rejected).
- 2026-11-18, after names were dropped from the canonical string:
  - Stored query `id >= p and id <= p` (PREPARE FOR p IS NOT NULL), client sends `?lo`/`?hi` with different values: hits the warmed plan (tertiary hit) and returns the right rows (PASS). Value-free literals get one COV per token, no name-based dedup, so the old "missing equality" concern is harmless here.
  - Same stored query, client sends two plain `?`: hit and right rows (PASS).
  - `id > ? and id < ?hi` then `id > ?lo and id < ?` on one connection: second run is a cache hit and binds by position (PASS).
  - Temp function body `id > ?a and id < ?b` then `id > ?b and id < ?a` (swapped names, new values) in a later transaction: right rows (PASS).
  - Parameter hash keeps the names (`Objects.hash("?name", value)`), canonical string does not. Only used by PlanValidator/EmbeddedRelationalStatement continuation checks; a continuation from `?a` replayed with `?b` is rejected on purpose (comment in visitPreparedStatementParameter). Not tested as a bug.
  - Dedup paths (getFirstValueDuplicateMaybe / getFirstDuplicateOfConstantIdMaybe) skip value-free literals and are value-based, not name-based.
- Interval literal canonicalization: direction sign folded by SemanticAnalyzer.parseIntervalLiteral; covered by existing tests.
- Byte literals hash via Objects.hash(byte[]) (identity hash); no visible effect found (see earlier visit).
- OPTIONS(...) tokens are not in the canonical string; only PLAN RIGHT DEEP feeds the key. No issue.
- 2026-11-27, after #4945 / #4942:
  - QUESTION is only used by preparedStatementParameter in the grammar, so the token rank equals the JDBC index. PreparedParams is stateless now.
  - Temp function `f(IN hi BIGINT DEFAULT ?) AS ... WHERE id > ?` (DEFAULT `?` first, body `?` second), then outer `SELECT .. FROM f() WHERE id <> ?`: right rows (PASS). Lazy body compile uses the CREATE's context, which keeps its own index map; AstNormalizer re-normalizes the description (a substring starting at CREATE, so ranks match).
  - Two temp functions (one with `?`, one with `?p`) plus an outer query using `?` and `?p` with other values: each keeps its own (PASS).
  - `?` in a CTE, the select list and the outer WHERE, run twice (miss, then hit) with different values: right rows both times (PASS).
  - `LIKE ? ESCAPE ?` text reused with escape '\', NULL, '|', a NULL pattern, and a two-char escape (error 22019): all per docs (PASS).
  - Literal escape now stripped to a constant: `ESCAPE '\'`, `ESCAPE '|'`, `ESCAPE null`, NOT LIKE, `ESCAPE '||'` (22019) on one connection: all per docs (PASS).
  - NULL escape treated as no ESCAPE is documented in LIKE.rst (deviation from the standard stated there): not a bug.
- 2026-12-16:
  - `IN (1, (NULL))`: rejectNullItems / isNullLiteral only descend single-child nodes, so `(NULL)` (3 children) is not found; SemanticAnalyzer.validateInListItems also lets it through; fails at execution with 0A000 "An ARRAY value cannot have NULL elements" instead of 42809 "NULL values are not allowed in the IN list" (CANDIDATE_BUG, inListWithParenthesizedNullIsRejectedAsNullItem). Canonical string keeps the NULL and paren tokens (visitTerminal ignores allowTokenAddition), so no cache-key collision with `(1, (2))`.
  - `UPDATE t1 SET col1 = ? WHERE id = ?` twice and `INSERT INTO t1 SELECT id + ?, col1 + ? FROM t1 WHERE id < ?` twice: right rows (PASS).
  - `EXPLAIN select .. where id > ?` then the plain query with another value: right rows (PASS).
  - LIKE escape literal equal to another literal (`s <> '|' and s like 'a|_%' escape '|'`) vs a non-equal literal, both orders, also with '\': right rows (PASS).
  - Interval with charset prefix (`INTERVAL _utf8'1' DAY`): AstNormalizer runs parseIntervalLiteral on "_UTF8'1'" first and fails with INVALID_INTERVAL_FORMAT, before ExpressionVisitor's UNSUPPORTED_QUERY "charset not is supported". Only an error-code difference, no doc reference; not tested.
## Rejected
- Value-free parameter referenced twice lacks the equality constraint a bound value has: verifier REJECTED. The warmed plan is more general and its weaker constraint is correct. Re-checked after 1ee946b42: a client with two distinct names now reaches that plan and gets correct rows, so still not a bug.
- Plan-constraint comparisons for OR / IN through the offline PlanGenerator with a hand-built RecordLayerSchemaTemplate: VerifyException in Reference.getResultType even for bound queries. Harness artifact; use EmbeddedRelationalExtension instead.
- IN list with a parenthesized NULL, (1, (NULL)) (inListWithParenthesizedNullIsRejectedAsNullItem): rejected by the verifier and deleted. isNullLiteral is documented to descend through single-child nodes only, and (NULL) is a 3-child recordConstructor node; rejectNullItems covers a bare NULL. The query is still rejected (0A000 at execution), only with a different error code.
## Untried
- Struct parameters of different struct types at the same place share the canonical `?` (type not in the string): check the OfType constraint keeps them apart (applies to unnamed `?` too).
- `LIKE ? + '%' ESCAPE ?` with the concatenated pattern ending in the escape character (validatePattern on the concatenated value).
- Value-free param in `EXECUTE CONTINUATION ?p`: visitContinuationAtom asserts `instanceof byte[]` and gives an internal error instead of a clear message.
- Two temp functions whose normalized descriptions sort differently from their raw descriptions (RecordLayerSchemaTemplate now sorts by normalized description): check literal import order / scope is still stable.
- `IN (1, CAST(NULL AS BIGINT))` / `IN (1, ?)` with a NULL bound value: allowed by rejectNullItems; check the runtime error and whether it is consistent.
- `IN ((NULL))` / `NOT IN (1, (NULL))` and `IN (1, (((NULL))))` once the candidate is triaged.
