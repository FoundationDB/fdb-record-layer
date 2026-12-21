# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/rules/PartitionBinarySelectRuleTest.java
## Visits
- 2026-11-27 915aa0e3f
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/rules/PartitionBinarySelectRule.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/expressions/Comparisons.java (swapComparisonType, evalComparison)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/predicates/RangeConstraints.java (ofComparisonMaybe)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/PromoteValue.java (inject)
## Explored
- Semantic equivalence of reoriented ValuePredicate join criteria (EQUALS, NOT_EQUALS, <, <=, >, >=, NOT_DISTINCT_FROM, IS_DISTINCT_FROM, both orientations) under 3VL with NULL/1/2 operands, by evaluating the pushed predicates of both yields: PASS (reorientedValuePredicateIsEquivalent).
- Same for sargable PredicateWithValueAndRanges with a single comparison (evaluated through toResidualPredicate): PASS.
- Range with two comparisons against the other side is pushed unchanged to both sides: PASS.
- Inequality join criterion with an explode (correlated) right side is reoriented with the flipped type (t.b > g.x -> g.x < t.b): PASS.
- Code review: swap() only handles plain ValuePredicate + ValueComparison; DistanceRankValueComparison has non-swappable types; ExistentialValuePredicate excluded; AND/OR/NOT untouched; PWVAR with >1 comparisons untouched. Unconstrained RangeConstraints (null evaluable, no deferred) is not reachable via public API, so the "comparisons.size()==1 but 2 ranges" case only arises with emptyRange (2 comparisons) -> not an issue.
- New since 915aa0e3f: Comparisons.WithinDistanceComparison extends ValueComparison, so swap() reaches it; swapComparisonType(WITHIN_DISTANCE) is null, so it is never swapped (would otherwise drop lon/radius). Join criterion t.a WITHIN_DISTANCE(tau.alpha, tau.alpha, t.a) is pushed unchanged to both sides: PASS (pushWithinDistanceNotReoriented).
- Constant compared with an expression over both quantifiers (3 <op> first + second, both orientations, all swappable types): pushed to the right of each assignment, reoriented, 3VL-equivalent: PASS (reorientedConstantVersusBothSidesIsEquivalent).
- Visit 2026-12-20: rule unchanged since e93b2a893; only Comparisons changed (new compareStrings code-point order used by compare()). No new ValueComparison subclasses (still DistanceRankValueComparison, WithinDistanceComparison).
- String join criteria whose operands differ at a surrogate vs U+E000-U+FFFF (incl. unpaired high surrogate), all swappable types, both orientations: 3VL-equivalent after reorientation: PASS (reorientedStringPredicateIsEquivalentAcrossSurrogates).
- promote(INT -> LONG) operand vs LONG operand, all swappable types, both orientations: promotion stays on its operand after the swap, equivalent: PASS (reorientedPromotedPredicateIsEquivalent). Unit-level only (no FDB/index).
- Predicate between an outer alias (not a quantifier of the select) and tau, outer.a < tau.alpha: pushed to tau under both assignments as tau.alpha > outer.a, single yield: PASS (pushPredicateCorrelatedToOuterAliasReoriented).
## Rejected
- NULL join keys turned into index scan ranges matching NULL (e.g. reoriented `q.y > NULL` scan): known upstream issue #4170 (ScanComparisons.toTupleRange), documented in cross-join-tests.yamsql; not a rule bug.
- ValueComparison.eval returns TRUE when the comparand is COMPARISON_SKIPPED_BINDING (asymmetric after a swap): only for parameter bindings of IN-joins, comparand of a swapped predicate is a quantifier value, not reachable.
## Untried
- End-to-end (FDB-backed, e.g. yamsql) join query with reversed inequality join predicate against an index on the inner side, with INT vs BIGINT columns (unit-level promote check passed; index matching of the promoted reoriented form untested).
- Interaction with PredicatePushDownRule / SelectMergeRule after reorientation (predicate pushed into a nested select where the alias is translated).
- Predicate correlated to an outer alias and BOTH quantifiers (outer.a + t.a < tau.alpha): check it goes right and is reoriented.
- If a future ValueComparison subclass gets a swappable type (e.g. a geo comparison reusing EQUALS), swap() would rebuild it as a plain ValueComparison and drop its extra fields; re-check new subclasses of ValueComparison on each visit.
