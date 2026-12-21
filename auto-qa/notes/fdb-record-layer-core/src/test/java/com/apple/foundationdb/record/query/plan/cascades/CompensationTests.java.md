# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/CompensationTests.java
## Visits
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/Compensation.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/expressions/SelectExpression.java (compensate(): folds child compensations with union, then checks isImpossible())
## Explored
- union with IMPOSSIBLE_COMPENSATION (either order, ForMatch other side): CANDIDATE BUG, result isImpossible() == false. ForMatch.union delegates to IMPOSSIBLE.union(this) -> default Compensation.union, which only checks isNeeded() and builds an anonymous composite whose isImpossible() defaults to false; applying it calls IMPOSSIBLE.apply ("this method should not be called"). Reachable via SelectExpression.compensate join fold.
- intersect with IMPOSSIBLE on either side returns the other ForMatch (identity holds): pass.
- union where one side has an unmatched for-each quantifier (same shared matched quantifier): impossible as expected.
## Rejected
- intersect/union early-return to child compensation before the areDifferent(childCompensatedAlias) check: looked like lost impossibility, but when the current level has no predicates/result compensation the alias is irrelevant; consistent in both methods, so likely intended. Not tested.
- union where only one side needs result compensation (Verify failure): only reachable with the same for-each quantifier on both sides; comment says both candidates have the same shape. Not tested.
## Untried
- Default Compensation.intersect for a non-WithSelect, needed compensation X: X.intersect(IMPOSSIBLE) builds a composite that applies IMPOSSIBLE (not identity), though IMPOSSIBLE is documented as the intersection identity. Production non-WithSelect compensations are rare; check whether any exist.
- intersect of ForMatch with GroupByMappings (aggregate matches): amend() of predicate/result compensation with unmatched/matched aggregate maps; unmatched aggregates from the other side are filtered against unmatchedAggregateMap.inverse() keyed by Value.
- intersect where one side's predicate compensation is impossible and the other possible: only this side's function is amended (other side ignored), so order of intersect may change isImpossible.
- union with identical predicate key on both sides throws RecordCoreException("predicate is mapped more than once").
