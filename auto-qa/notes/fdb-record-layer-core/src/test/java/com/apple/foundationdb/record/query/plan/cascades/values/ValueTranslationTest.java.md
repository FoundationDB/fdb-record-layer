# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/values/ValueTranslationTest.java
## Visits
- 2026-11-18 56547041b
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/translation/MaxMatchMap.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/translation/TranslationMap.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/Value.java (pullUp, semanticEquals)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/QuantifiedValue.java (pullUp)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/RecordConstructorValue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/FieldValue.java
## Explored
- translateQueryValueMaybe with a candidate that exposes the matched value twice (rcv(t'.a, t'.a)): CANDIDATE BUG,
  Iterables.getOnlyElement in MaxMatchMap.translateQueryValueMaybe (~263) throws IllegalArgumentException
  "expected one element but was: <C._0, C._1>" instead of returning a value or Optional.empty().
  Same getOnlyElement-on-pullUp pattern exists in PullUp.java (~185); not tested there.
- identityOf + translateQueryValueMaybe: yields qov(C) as expected.
- identityOf vs compute with a single ranged-over alias and an alias-map equivalence: same map and translation.
- nested rcv candidate (rcv(rcv(a.q, a.r) as x, b as y)) with query rcv(b.t, a.q): translates to rcv(C.y.t, C.x.q).
- translateCorrelations twice with the same rebase map: idempotent.
- Changes 56547041b..e93b2a893 in MaxMatchMap/RegularTranslationMap are only `final` modifiers; RecordConstructorValue
  change is nullable-array unwrapping in deepCopy (runtime), not translation. AQA-17 still reproduces.
- translateQueryValueMaybe with an unmatched ranged-over query leaf (T'.j not exposed): Optional.empty(), as documented.
- translateQueryValueMaybe with a constant (non-ranged-over) correlation in the query: kept as is, translation present.
- shortCircuitMaybe (candidate = qov(T')): query rcv(T'.a.q, T'.b) translates to rcv(C.a.q, C.b).
- adjustMaybe over two levels with reordered fields (x/y then p/q): translates to rcv(U.p, U.q).
- pullUpMaybe: translation map substitutes Q; Q._1 translated with simplification becomes C.x.
- Changes e93b2a893..cefaa7603 in values/: translation/ untouched; RecordConstructorValue/NotValue/ArithmeticValue/RelOpValue
  only rename encapsulateInternal -> encapsulateArguments. New ArrayConcatAggValue/ArraySortValue not translation-related.
  AQA-17 still reproduces.
- compute with a ValueEquivalence.ValueMap entry (T'.j ~ T'.a with a non-tautology constraint): translation present and
  the MaxMatchMap's QueryPlanConstraint is constrained, as expected.
- query arithmetic (T'.a.q + T'.a.r) over candidate rcv(T'.a.q, T'.a.r): translates to rcv(C._0 + C._1).
- query leaf that only occurs as an operand of a candidate arithmetic value: Optional.empty() (not reachable), as documented.
- two ranged-over aliases (T', M') with query rcv(T'.a, M'.m1) and candidate rcv(T'.a, M'.m2): Optional.empty().
- query repeating the same FieldValue instance (rcv(a, b, a)) vs reordered candidate: both positions translate to C._1.
## Rejected
- pullUpMaybe expecting the unsimplified (rcv(..))._1: translateCorrelations(..., true) simplifies field-of-rcv, test fixed.
- Type-boundary matching via QOV semanticEquals ignoring type: documented/accepted in commit 4bdf2632e message
  ("a quantified value disregards its type"); not a spec violation for MaxMatchMap.
## Untried
- PullUp.pullUp (PullUp.java ~175) through a pull-through value with duplicate columns: same getOnlyElement crash?
- MatchInfo aggregate pull-up (~535) with duplicated query result columns.
- Memoization in recurseQueryResultValue (IdentityHashMap keyed on query value) ignores maxDepthBound: a value first
  visited under a small bound may be memoized as notMatched and reused under a larger bound. Needs a query where the
  same Value instance appears both in a bounded variant recursion and elsewhere.
- findMatchingReachableCandidateValue/IncrementalValueMatcher match any QuantifiedRecordValue to the candidate root
  regardless of alias/type (looks intentional; check for a spec before testing).
- adjustMaybe where the upper candidate drops a column the query needs (expect Optional.empty()).
