# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/keyspace/KeySpaceDirectoryTest.java
## Visits
- 2026-11-16 65f9c37bc
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/keyspace/KeySpaceDirectory.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/keyspace/KeySpace.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/TupleRange.java (toRange, used by listing cursors)
## Explored
- Recent 30-day changes to keyspace package: Javadoc/style only (no behavior change).
- Changes 65f9c37bc..cefaa7603: only `final` modifiers on AnyValue / KeySpacePathImpl (no behavior change).
- addSubdirectory with equal-content BYTES constants (different arrays): accepted (uses Objects.equals, reference equality) -> CANDIDATE_BUG (AQA-7).
- addSubdirectory with LONG constants 5L and Integer 5: accepted (Objects.equals(Long, Integer) false) -> CANDIDATE_BUG (AQA-8).
- isValueValid/validateValue with Integer 5 on LONG constant 5L: returns false although path add accepts it (areEqual) -> CANDIDATE_BUG (AQA-9).
- Reverse listSubdirectoryAsync with returned-row limit resumed via continuation across transactions: correct.
- Forward listSubdirectory over STRING values "x", "x\0y", "z": skips "x\0y". nextTuple uses low RANGE_EXCLUSIVE on
  pack(last), and TupleRange.toRange turns exclusive low into strinc(pack), skipping NUL-suffixed values -> CANDIDATE_BUG.
- listSubdirectory with ValueRange low "x" RANGE_EXCLUSIVE: misses "x\0y" (same root cause in TupleRange.toRange) -> CANDIDATE_BUG.
- Reverse listSubdirectory with ValueRange high "x" RANGE_INCLUSIVE: correct (toRange appends 0xFF for inclusive high).
- Listing constant directory "x" with data only under sibling constant "x\0y": returns the "xy" path. getValueRange
  constant branch uses [pack(v), strinc(pack(v))) -> CANDIDATE_BUG (same family as AQA-22, different code site).
## Rejected
- Forward listing with inclusive high "x" excluding "x\0y": passes only because the forward-skip bug masks it; the
  reverse version shows the inclusive-high handling is correct.
## Untried
- isValueValid with constant Integer and value Long (reverse direction of the same bug).
- Same NUL-suffix forward-listing issue with BYTES values ([0x61] and [0x61, 0x00]).
- Forward listing resumed via continuation where the continuation tuple is "x" and next value is "x\0y".
- KeyType range bounds for listing: BOOLEAN (0x26..0x28), UUID, FLOAT/DOUBLE NaN / -0.0 values with valueRange endpoints.
- pathFromKey with keySize < key.size() (remainder computed from key.size() not keySize; consistent with javadoc).
- toTree / toString output for BYTES constants (prints array identity, not content).
- KeySpaceDirectory with NULL type: isConstant() is always true since NULL anyValue is null.
