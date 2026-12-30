# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/CrossProductTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/combinatorics/CrossProduct.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/combinatorics/EnumeratingIterator.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/combinatorics/EnumeratingIterable.java
## Explored
- Empty source in the middle / at the end of a 3-source cross product: correctly yields nothing.
- Full enumeration vs Guava Lists.cartesianProduct (4 sources), and skip(level) after every next() for each level vs a reference: all match.
- skip(level) after hasNext() (AbstractIterator has already computed the next tuple): skip applies to the peeked tuple, not the last returned one -> candidate bug (skipAfterHasNextAppliesToLastReturnedTuple). All in-tree callers (TopologicalSort.satisfyingPermutations, etc.) call next() then skip() so they are not affected.
## Rejected
- (none)
## Untried
- Same peek-ahead problem after the last tuple: next() returns the last tuple, hasNext() is false, then skip(0) throws UnsupportedOperationException (javadoc says hasNext() should then be false). Same root cause as the candidate; only worth reporting separately if the candidate is rejected.
- SingleIterable.skip(level) with level >= 1 is a no-op while ComplexIterable throws IndexOutOfBoundsException: inconsistent, but no documented contract.
- Null elements in a source: both iterators use ImmutableList and would NPE; no documented contract on nulls.
- Sources whose Iterable returns a fresh iterator with different contents each call (non-repeatable iterables).
