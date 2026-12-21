# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/keyspace/KeySpacePathTest.java
## Visits
- 2026-11-19 71430039d
- 2026-12-20 cefaa7603
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/keyspace/KeySpacePath.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/keyspace/KeySpacePathImpl.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/keyspace/KeySpaceDirectory.java (areEqual, valueHashCode, pathFromKey, findChildForKey)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/keyspace/KeySpacePathWrapper.java, ResolvedKeySpacePath.java, PathValue.java, DataInKeySpacePath.java (equals/hashCode)
## Explored
- Recent 60-day changes to keyspace package: Javadoc/style only.
- 71430039d..cefaa7603: only `final` modifiers added (KeySpacePathImpl, KeySpaceDirectory.AnyValue); no behavior change.
- equals/hashCode for Integer -1 vs Long -1L: equal but hashCodes differ -> AQA-21.
- BYTES path toTuple -> resolveFromKey -> toPath: equal and same hash code; passes.
- deleteAllDataAsync / hasDataAsync range [pack, strinc(pack)): includes sibling "a\u0000b" -> AQA-22.
- exportAllData on a leaf path with a key exactly equal to the path tuple: returned with null remainder; passes (KeyValueCursor withSubspace includes the prefix key).
- exportAllData on a non-leaf path with a key whose next element matches no subdirectory (root + ("meta") with a LONG subdir): toResolvedPathAsync(context, key) calls findChildForKey, which throws "No subdirectory available to hold provided type" -> rejected (see Rejected). Same root cause applies deeper (KeySpaceDirectory.pathFromKey recursion).
- KeySpacePathWrapper equals/hashCode delegate to inner; PathValue uses areEqual/valueHashCode: consistent apart from AQA-21.
## Rejected
- exportAllData skipping a key equal to the path tuple: it is included (also covered by KeySpacePathDataExportTest.exportAllDataFromSimplePath).
- exportAllData with a key whose next element matches no subdirectory (exportAllDataFromNonLeafPathIncludesKeyNotMatchingAnySubdirectory): rejected by the verifier, test deleted. Reason: such a key is outside the declared key space; KeySpace.resolveFromKey documents remainders only beyond the leaf and a RecordCoreArgumentException otherwise. At most a feature request.
## Untried
- toString(Tuple) uses Objects.equals: byte[] values or Integer-vs-Long show a spurious "x->x" arrow (weak spec).
- Same NUL-suffix issue for BYTES values ([0x01] vs [0x01,0x00]) for exportAllData (KeyValueCursor withSubspace should be correct; worth a check).
- importData of a DataInKeySpacePath exported from a non-leaf path with remainder (blocked by the export candidate bug).
- exportAllData with DirectoryLayerDirectory ancestors where a stored long is not mapped in the directory layer.
- exportAllData with a key suffix that is not a valid tuple encoding (raw bytes after the path prefix): Tuple.fromBytes throws.
