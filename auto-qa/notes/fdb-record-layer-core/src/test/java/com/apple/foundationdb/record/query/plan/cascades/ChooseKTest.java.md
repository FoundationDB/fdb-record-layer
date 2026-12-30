# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/ChooseKTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/combinatorics/ChooseK.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/combinatorics/EnumeratingIterator.java
## Explored
- skip(level) after hasNext(): ComplexIterator (Guava AbstractIterator) has already computed the next combination, so skip applies to the peeked one, not the last returned one -> candidate bug (skipAfterHasNextAppliesToLastReturnedCombination). Same root cause as the CrossProduct candidate, separate class. In-tree callers (BaseMatcher, AbstractDataAccessRule, CollectionMatcher) only use for-each / next(), not skip.
- skip(0) on the final combination: hasNext() then false. PASS.
- Exhaustive skip(level) after every next() for n <= 7, all k, all levels vs prefix-dedup reference: PASS.
- Range overload chooseK(elements, 0, n + 1): all 2^n subsets, grouped by size, distinct. PASS.
- currentOffset bookkeeping in computeNext/skip/unbind traced by hand: consistent.
## Rejected
- (none)
## Untried
- SingleIterable.skip(level) with level >= k (e.g. k=0, or n=1 and level 3) is a silent no-op while ComplexIterable throws IndexOutOfBoundsException: inconsistent, no documented contract.
- skip(level) called twice with increasing level (skip(1) then skip(2)) throws UnsupportedOperationException since the deeper level is unbound; javadoc does not define repeated skips.
- After the last combination is returned and hasNext() is false, skip(0) throws UnsupportedOperationException (same peek-ahead root cause).
- Performance: ComplexIterator does not prune levels that cannot be filled (maxOffset ignores remaining levels), so large n with k near n explores many dead branches.
