# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexerConflictsTest.java
## Visits
- 2026-12-18 5d4410e4908d2dffcaa49ac312f1b3974feb9d37
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexer.java (rebuildIndex / rebuildIndexAsync)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (rebuildIndexAsync, iterateRangeOnly, updateMaintainerBuilder, addRecordReadConflictIfSnapshot, canUseSnapshotResolution)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingMultiTargetByRecords.java (rebuildIndexInternalAsync)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingByIndex.java (rebuildIndexInternalAsync)
## Explored
- In-transaction rebuildIndex of an idempotent VALUE index + concurrent insert into its range (insert commits first): CANDIDATE BUG. Rebuild scans records as SNAPSHOT and only adds per-record read conflicts for records it indexed, so it does not conflict with the new record; its clearAndMarkIndexWriteOnly clear of the index subspace then wipes the entry written by the concurrent insert. Index ends up with a full range set but missing the record (markIndexReadable succeeds). Test: addRecordInRangeWhileRebuildingKeepsItsIndexEntry. The existing OnlineIndexerConflictsTest add-record tests hit the same scenario but never check the index contents.
- Same root cause, removed as duplicates (also failed 3/3): index DISABLED before the rebuild; concurrent type change MyOtherRecord -> MySimpleRecord at the same primary key during the rebuild.
- Rebuild of a COUNT (non-idempotent) index + concurrent insert: rebuild conflicts as expected (serializable scan). PASS.
- Rebuild of VALUE index + concurrent delete of an indexed record: rebuild conflicts (per-record read conflict). PASS.
## Rejected
- Checking index contents right after rebuildIndex: rebuild leaves the index WRITE_ONLY, scanIndex throws ScanNonReadableIndexException; mark readable first.
- Checking index contents after a conflicting rebuild: the range set is not built, markIndexReadable throws IndexNotBuiltException.
## Untried
- Same concurrent-insert scenario with rebuildIndex using a source index (IndexingByIndex) or multi-target / mutual rebuild.
- Concurrent update that changes the indexed field of an existing record during rebuild, verifying index contents rather than only the conflict.
- buildIndex (multi-transaction) with a WRITE_ONLY_WITH_TRACKING target and a concurrent type change of a record in an unbuilt range.
- rebuildIndex with records whose type falls outside computeRecordsRange (record type key prefixes) inserted concurrently.
