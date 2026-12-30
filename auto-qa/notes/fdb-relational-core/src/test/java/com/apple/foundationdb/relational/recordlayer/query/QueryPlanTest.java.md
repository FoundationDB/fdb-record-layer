# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/query/QueryPlanTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/QueryPlan.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/PlanValidator.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/PlanGenerator.java (ContinuedPhysicalQueryPlan creation, ~line 370-470)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/predicates/DatabaseObjectDependenciesPredicate.java
## Explored
- ContinuedPhysicalQueryPlan.validatePlanAgainstEnvironment with a failing continuation constraint: CANDIDATE BUG.
  The PlanValidationException from PlanValidator.validateContinuationConstraint is caught, CONTINUATION_REJECTED is
  incremented, and then execution continues and CONTINUATION_ACCEPTED is also incremented (nothing thrown).
  Upstream ReplacedIndexContinuationTest documents the symptom (disabled index -> raw UNKNOWN "Cannot scan non-readable
  index" instead of INVALID_CONTINUATION) without naming this swallow as the cause.
- PhysicalQueryPlan.withExecutionContext: new instance, adopts the new context's plan hash mode; same context returns this. OK.
- QueryPlan.applyOptions: MAX_ROWS, DRY_RUN, ISOLATION_LEVEL_SNAPSHOT applied, other properties kept. OK.
## Rejected
## Untried
- End-to-end: bump lastModifiedVersion of the index used by an in-flight query (store open rebuilds it inline so it stays
  readable), then EXECUTE CONTINUATION: likely resumes silently with a stale continuation because of the swallow above.
  Use the transaction-bound connection helpers of ReplacedIndexContinuationTest.
- enrichContinuation serializes the plan with OptionsUtils.getCurrentPlanHashMode() but records
  queryExecutionContext.getPlanHashMode() as the plan serialization mode; check if they can differ (e.g. plan built with VC0).
- LogicalQueryPlan.optimize caches the PhysicalQueryPlan regardless of the currentPlanHashMode argument.
- EXPLAIN of an EXECUTE CONTINUATION statement: PLAN_CONTINUATION fields and the plan-hash assert in
  ContinuedPhysicalQueryPlan.getSerializedPlanFromContinuation when the continuation was made in a down-level mode.
- PhysicalQueryPlan.explain with limit/offset from execute properties.
