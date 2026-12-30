# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/util/MemoizedFunctionTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/util/MemoizedFunction.java
- callers: fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/QueryVisitor.java (handleRecursiveNamedQuery), fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/metadata/RecordLayerInvokedRoutine.java (constructor)
## Explored
- Concurrent calls (16 threads, 50 keys): underlying function runs exactly once per key: OK (ConcurrentHashMap.computeIfAbsent)
- Exception thrown by the underlying function propagates and is not cached: OK
- Separate memoize() calls on the same function have independent caches; cached value is the same instance: OK
## Rejected
- Null result is not cached (recomputed every call) and null input throws NPE: inherent to ConcurrentHashMap.computeIfAbsent; the javadoc says nothing about nulls, and no caller passes null keys (QueryVisitor wraps results in Optional; RecordLayerInvokedRoutine uses Boolean keys), so no spec reference
- Re-entrant use (mapping function calling the memoized function, e.g. memoized recursion) throws IllegalStateException "Recursive update": ConcurrentHashMap contract, not covered by the javadoc; QueryVisitor's mapping function visits via `this` and does not call the memoized function itself
## Untried
- Check whether RecordLayerInvokedRoutine.equals/hashCode or serialization is affected by the memoized provider (e.g. copying a routine shares/does not share the cache)
