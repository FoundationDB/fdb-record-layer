# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/match/RangeConstraintsTest.java
## Visits
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/predicates/RangeConstraints.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/metadata/IndexComparison.java (isSupported: which comparisons are compile-time)
- Related notes: auto-qa/notes/.../cascades/predicates/QueryPredicateTest.java.md (much RangeConstraints work already done there: AQA-23, AQA-24, AQA-32, AQA-49)
## Explored
- Tuple order vs Comparisons.compare order for compile-time boundaries: strings (code point order, supplementary vs U+FFFD), bytes (unsigned), UUID (unsigned msb/lsb) agree; encloses is sound. PASS (enclosesFollowsCodePointOrderForSupplementaryCharacters, enclosesUsesUnsignedOrderForBytesAndUuids).
- Doubles (review only): TupleUtil compares raw-bit encodings; Double.compareTo also orders -0.0 < 0.0 and NaN highest, so consistent. Only a negative-sign NaN (raw bits) would sort lowest in tuples but highest in Double.compareTo (too exotic to pursue).
- Builder.add merges compilable and deferred comparisons; (20,+inf) & (-inf,10) is empty. PASS.
- fromProto of an empty PRangeConstraints (evaluableRange null = entire range) encloses everything; nothing finite encloses it. PASS.
- compileTimeEval of literal ValueComparisons -> SimpleComparisons, same range. PASS.
- planHash ignores deferredRanges, but PredicateWithValueAndRanges.planHash throws ("should not ever be reached"), so no observable effect.
- CompilableRange.intersect mutates its set; every builder/proto-built set is immutable, so it would always throw. No callers in main code (dead public API).
## Rejected
- isEmpty on fromProto(PRangeConstraints.getDefaultInstance()) throws NPE (Objects.requireNonNull(evaluableRange), line ~235) though the field comment says null = entire range: unreachable in practice, Builder always creates a CompilableRange and toProto always sets it, so only a hand-crafted proto hits it.
- Mixed numeric types (Long candidate vs Double query comparand) enclose by tuple type code (all doubles > all ints): Comparisons.compare(Long, Double) itself throws ClassCastException and SQL promotes comparands, so there is no consistent runtime semantics to violate.
## Untried
- compileTimeEval on a range whose deferred range is a ValueComparison with a correlated (QOV/FieldValue) comparand: evaluates it with evalWithoutStore and may throw; check whether OrPredicate.impliesCandidatePredicateMaybe can reach it with a correlated query leg (e.g. `x = t2.y OR x = 5`).
- encloses with an empty query range: depends on whether the candidate contains 0 (emptyRange is [0,0)), e.g. candidate [-1,10) encloses emptyRange but [1,10) does not; sound, but inconsistent with the javadoc example `[1, 10), other = () => false` style.
- semanticEqualsTyped: evaluableRange null vs an empty CompilableRange (both "entire range") compare unequal.
- translateRanges/translateCorrelations when a translated comparison changes from compile-time to deferred (e.g. literal replaced by a QOV): range should be re-sorted.
