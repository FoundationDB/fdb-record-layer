# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/properties/CardinalitiesPropertyTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/properties/CardinalitiesProperty.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/RangeValue.java (getCardinalities)
- consumers: PlanningCostModel, OrderingProperty (flat map), AbstractDataAccessRule, ImplementNestedLoopJoinRule, DecorrelateValuesRule (exactlyOne on TableFunctionExpression)
## Explored
- RangeValue.getCardinalities with a step not dividing the length: CANDIDATE BUG, range(0, 10, 3) yields 4 rows but cardinality is 3 (floorDiv instead of ceilDiv)
- RangeValue.getCardinalities with begin > end: CANDIDATE BUG, IllegalArgumentException from Cardinality.ofCardinality (negative), only RecordCoreException is caught
- intersectCardinalities child order: CANDIDATE BUG, [unknown, max 1] -> max 1 but [max 1, unknown] -> max unknown (contradicts its own comment)
- visitRecordQueryPredicatesFilterPlan: CANDIDATE BUG, floor(0L) is a no-op so the filter keeps the child's min cardinality (regression from 9e8e9d9ce, which replaced `new Cardinalities(0, childMax)`)
## Rejected
- SelectExpression / LogicalFilterExpression with predicates keep the child's min cardinality (select over range(3) with FALSE predicate reports min 3): same class of issue as the predicates-filter one, but these visitors never handled predicates and min cardinality is barely used by consumers; dropped in favor of the plan-level regression test
## Untried
- SQL-level impact of the range step bug: range(0, 3, 2) (2 rows) is reported as exactlyOne, which DecorrelateValuesRule treats as a "values box" -> possible lost duplicate rows in a function-inlining / join query (yamsql)
- SQL-level crash for range(5, 2) inside a select (DecorrelateValuesRule matcher evaluates cardinalities)
- visitRecordQueryRangePlan casts the literal with (int): a Long literal would throw ClassCastException (RecordQueryRangePlan is only built by translate/deserialization today)
- unionCardinalities sums min cardinalities also for distinct unions (RecordQueryUnionOnKeyExpressionPlan / UnionOnValues remove duplicates)
- visitRecordQueryInValuesJoinPlan with duplicate IN values
- intersectCardinalities min when first child min is unknown and later ones are known
