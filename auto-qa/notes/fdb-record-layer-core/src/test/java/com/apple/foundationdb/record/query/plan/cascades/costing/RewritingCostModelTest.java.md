# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/costing/RewritingCostModelTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/costing/RewritingCostModel.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/costing/Tiebreaker.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/costing/TiebreakerResultWithNext.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/costing/TerminalTiebreakerResult.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/costing/PickRightTiebreaker.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/properties/NormalizedResidualPredicateProperty.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/properties/PredicateCountByLevelProperty.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/properties/ExpressionCountProperty.java
## Explored
- NormalizedResidualPredicateProperty on LogicalUnionExpression: BUG AQA-84 (union of filtered branches ANDed). Only RecordQueryUnionOnValuesPlan is OR-ed; LogicalUnionExpression (and RecordQueryUnorderedUnionPlan, RecordQueryInUnionPlan, other union plans) fall to evaluateAtExpression, which ANDs branch residuals and drops TRUE branches. Union(a=42, a=43) counts 2 conjuncts instead of 1; union(a=42, unfiltered) counts 1 instead of 0.
- getBestExpression on empty / singleton sets: PASS.
- PredicateCountByLevelInfo.compare antisymmetry: by reading, levels are always contiguous 0..h so the keyset of one is a prefix of the other; compare is antisymmetric. Not tested.
## Rejected
- normalizedConjunctsUnionWithUnfilteredBranchCountsAsUnfiltered (union with an unfiltered branch should have residual TRUE): rejected by the verifier. The existing union OR override (visitRecordQueryUnionOnValuesPlan) itself drops tautology branches before OR-ing, and the metric is documented as "the number of residual filters that have to be applied", so counting UNION(a=42, unfiltered) as 1 conjunct matches the authors' own handling. Test deleted.
## Untried
- costModelPrefersEliminatedPredicates (WHERE false vs WHERE a IS NULL) seems to be decided only by the semanticHash tiebreaker: both have metrics (1,1,1) and equal predicate counts. Try WHERE false vs other single predicates to see whether a contradiction is ever preferred deliberately (no spec beyond the test's javadoc).
- PlanningCostModel counts conjuncts of RecordQueryUnorderedUnionPlan / RecordQueryInUnionPlan as AND of children (same root cause as above); a planning-level test would show the effect on plan choice.
- NOT predicates and ExistentialValuePredicate in normalizedPredicateMetrics.
- LowestNumTableFunctionsTiebreaker with TableFunctionExpression alternatives.
