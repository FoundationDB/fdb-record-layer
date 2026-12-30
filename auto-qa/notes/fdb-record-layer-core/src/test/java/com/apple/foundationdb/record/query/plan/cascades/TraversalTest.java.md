# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/TraversalTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/Traversal.java
- callers: CascadesRuleCall (addExpression, pruneUnusedNewReferences), CascadesPlanner (OptimizeGroup / ExploreGroup removeExpression)
## Explored
- removeExpression on top of a diamond (A, B over shared C over leaf): everything but root pruned, integrity ok
- removeExpression of one of two members (exploratory + final) over a shared child, incl. parallel quantifiers over the same ref: child kept, edges/containedIn correct
- pruneUnreferencedRefs on a chain of new refs (as pruneUnusedNewReferences), parent-first and child-first order: all pruned, leaf set correct
- remove then re-add the same expression: traversal equals a fresh one (verifyIntegrity)
- removing the leaf member of a reference with leaf + non-leaf members: reference drops out of leaf set, stays in graph
## Rejected
- mixed reference built from a scan and selectOver(x) (record-of-record): Reference.getResultType verifies all members share a type; use a select returning the flowed object instead
## Untried
- same expression object as member of two references; removing it from one must leave the other's edges/containedIn
- getParentRefs / removeExpression on a reference not in the traversal (already pruned): Guava IllegalArgumentException, check whether planner can hit this
- ExploreGroup stage advance: removing exploratory members while the final member (moved to exploratory by advancePlannerStage) shares children
- addExpression of an expression already in the traversal (duplicate equal ReferencePath edges)
