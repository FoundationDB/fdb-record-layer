# Notes: yaml-tests/src/test/resources/join-tests-outer.yamsql
## Visits
- 2026-11-19 71430039d
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168 (no QueryVisitor outer-join changes since e93b2a893)
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/QueryVisitor.java
  (visitOuterJoin, collapseLeftSideOperators, readOutputFrom, wrapOperandsForOuterJoin, resolveJoinUsingClause).
  Since #4974 there is no OuterJoinExpression / RewriteOuterJoinRule: the visitor builds the null-supplying side as
  `ForEach(nullOnEmpty) -> SelectExpression(ON predicate) -> side` directly; a derived-table side gets the ON folded
  into its own SelectExpression.
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/ExpressionVisitor.java
  (visitExistsExpressionAtom: adds the existential operator to the current plan fragment)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/Star.java (#4975, record type name of null-padded side)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/Traversal.java (#4978 fix for AQA-20)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/Values.java (findCommonRecord, #4975)
- docs/sphinx/source/reference/sql_commands/DQL/JOIN.rst, docs/sphinx/source/reference/Joins.rst
## Explored
- NULL join keys on both sides of LEFT JOIN (NULL = NULL never matches), duplicate matches: correct
- ON-clause predicate on the preserved side only (l.v = 'a'): correct, preserved rows kept
- Null-accepting COALESCE WHERE on null-supplying side: correct
- NOT (col = const) over null-padded column (UNKNOWN rejects): correct
- WHERE IS NULL over derived table wrapping a LEFT JOIN: correct
- Chained LEFT JOIN correlated to the null-supplying side of the first: was correct on 71430039d; since #4974 r2.w is
  NULL on every row (orchestrator candidate, query in block left-outer-join-auto-qa). Probing on e93b2a893: the wrong
  results appear whenever the second outer join's null-supplying side is the SAME TABLE as the first outer join's
  null-supplying side; the rows match as if the first ON (l.k = r.k) were also applied to the second side. Also hits
  `l RIGHT JOIN r ON l.k = r.k LEFT JOIN l l2 ON l2.id = r.id` (l2 only matches where l2.k = r.k). With a different
  table (`... LEFT JOIN r r2` after a RIGHT JOIN, `... LEFT JOIN l l2` after a LEFT JOIN) results are correct.
- LEFT JOIN against a grouped derived table with a NULL group: correct
- maxRows=2 continuations over LEFT JOIN ORDER BY preserved PK: correct
- RIGHT JOIN with OR / IS NULL WHERE on null-supplying side: correct
- LEFT JOIN followed by INNER JOIN on the null-supplying side: was AQA-20, passes since #4978
- LEFT JOIN then RIGHT JOIN correlated to the LEFT's null-supplying side (collapse includes the null-on-empty side): correct
- RIGHT JOIN then LEFT JOIN (different table) correlated to the RIGHT's preserved side: correct
- EXISTS subquery in the ON clause of a LEFT JOIN: CANDIDATE BUG. visitExistsExpressionAtom adds the existential
  operator to the fragment (outer select) while wrapOperandsForOuterJoin puts the ON predicate into the inner select,
  which only owns the null-supplying quantifier. Correlated to the preserved side, the EXISTS filter is dropped (wrong
  rows); correlated to the null-supplying side, execution fails with Bindings.MissingBindingException. Inner join with
  the same EXISTS is correct. Block left-join-on-exists-auto-qa.
- RIGHT JOIN ... USING (k), unqualified k on an unmatched right row: CANDIDATE BUG, returns NULL (left copy kept,
  right copy hidden) instead of the right value (SQL COALESCE semantics). Block right-join-using-auto-qa.
- INNER JOIN on a nullable key with an index on the inner side (ISCAN(r$k [EQUALS q0.k])): CANDIDATE BUG, NULL keys
  match each other. Probably the runtime-parameter variant of upstream #4170 (literal `= NULL` -> EQUALS NULL scan).
  LEFT/RIGHT JOIN plans of the same shape filter with `FILTER q0.k EQUALS _.k` and are correct. Block inner-join-null-key-auto-qa.
- Derived null-supplying side with COALESCE / constant columns: padded rows get NULL (not 'none'/'const'): correct
- ON folded into a derived null-supplying select, referencing a computed column (k + 1 AS kk) plus a WHERE: correct
- Derived null-supplying side that itself contains a LEFT JOIN over the preserved table: correct
- `l l2 CROSS JOIN (l LEFT JOIN r ...) sq WHERE sq.rw IS NULL` (same table on both sides): correct
- maxRows=1 continuations splitting two matches of one preserved row, then a null-padded row: correct
  (all in block left-join-derived-null-supplying-auto-qa)
## Rejected
- (early failures were yamsql matcher mistakes: rows with several NULLs or duplicate !l values need !pos; a flow
  mapping row with two equal string values, e.g. {!l 1, 'x', 'x'}, silently loses a column (duplicate YAML key) and
  needs !pos; single-column string rows need {!pos 1: 'x'})
- DISTINCT over LEFT JOIN with several null-padded rows: SELECT DISTINCT is ignored everywhere (no dedup in the plan,
  even `SELECT DISTINCT w FROM r`); known upstream issue #4305, not outer-join specific.
- Note: the yamsql runner runs all blocks but only throws the first failure; per-block status is in
  yaml-tests/.out/test-results/TEST-YamlIntegrationTests.xml ("TestBlock i/n ... fails").
- RIGHT JOIN ... USING returning NULL for the unqualified USING column of an unmatched preserved row (block right-join-using-auto-qa): rejected by the verifier and deleted. Documented design: resolveJoinUsingClause hides the right-side copy, and Joins.rst defines USING as hiding b's duplicate columns (not COALESCE as in ISO SQL); the upstream RIGHT JOIN USING test selects only qualified columns on purpose. A gap from the standard, not a violation of the project's spec.
## Untried
- Scalar subquery in the ON clause (likely the same fragment/existential issue as EXISTS)
- EXISTS in the ON clause of a RIGHT JOIN (null-supplying side is the left/collapsed operator)
- LEFT JOIN against a derived table whose top is not a SelectExpression (ORDER BY in a subquery is rejected:
  "ORDER BY is not supported in a subquery"; try UNION ALL with a WHERE, or a derived table with LIMIT if allowed)
- `(r.*)` / whole-record values of the null-supplying side after #4975 (IS NULL on the record, result metadata name)
- LEFT JOIN inside a CTE / view filtered on the null-supplying side (dropped this visit; similar derived-table case passes)
- Note: `./gradlew :yaml-tests:test` fails to start the external (mixed-mode) server here; use `:yaml-tests:quickTest`
