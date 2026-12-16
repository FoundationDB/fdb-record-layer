# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexerIndexFromIndexTest.java
## Visits
- 2026-11-19 bf040b1e3
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingByIndex.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (iterateRangeOnly, handleCursorResult[Reverse], setIndexingTypeOrThrow)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexer.java (indexingCatcher, fallback)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/StandardIndexMaintainer.java (updateWriteOnlyByIndex, evaluateSingletonIndexKey)
## Explored
- SUM target by non-unique source with null source values, crash after 2 chunks, updates moving records across the built boundary (both ends), deletes, inserts, then resume in opposite direction: SUM exact (pass)
- Same with covering (keyWithValue) source, source key containing the primary key, and both combined, forward and reverse: exact (pass)
- Source disabled mid-build with forbidRecordScan: fails with UnusableSourceIndexException, target stays WRITE_ONLY; after rebuilding the source, continuing by it gives an exact result (pass)
- maxWriteLimitBytes(1) forcing a continuation after every record, online build and inline rebuildIndex: no double counting (pass)
- READABLE_UNIQUE_PENDING source (unique with duplicates) is accepted as a source and all records are indexed (pass)
- WRITE_ONLY_WITH_TRACKING SUM target built by index (forbidRecordScan), crash after 2 chunks, updates across the built boundary at both ends, resume in opposite direction: exact (pass)
- Reverse by-index build with maxWriteLimitBytes(1) (continuation after every record): each record indexed exactly once (pass)
- Store-wide IndexMaintenanceFilter excluding the same records from source and target, updates moving records into/out of the filter and across the boundary (incl. the "both entry keys null" path), both directions: sum of filtered records exact (pass)
- Primary keys with a record-type-key prefix, interleaved MyOtherRecord records with the same rec_no, paused build with updates, both directions: exact (pass)
- Diff bf040b1e3..e93b2a89: IndexingBase changes are only in stand-alone mergeIndexes heartbeat leasing and clearHeartbeats; nothing in the by-index scan/update path changed
## Rejected
- Filtered/sparse source index missing records: setSourceIndex javadoc says it is the caller's responsibility that the source covers all records.
- Partly built by index, source becomes unusable, fallback allowed: fails with PartlyBuiltException (cannot continue a BY_INDEX partial build by records unless ifMismatchPrevious=REBUILD). Appears intended, no spec says otherwise.
- TakeoverTypes.BY_INDEX_TO_BY_RECORDS: mentioned only in allowTakeoverContinue javadoc example; no such enum value (doc typo, not a behavior bug).
- Cast of IndexMaintenanceFilter record to the generated MySimpleRecord class: records are DynamicMessage in this store (test bug, fixed by merging into a builder).
## Untried
- Forward/reverse scan where the cursor stops for a non-exhausted reason before returning any item (lastResult.get().get() on exhausted result in postIterateRangeOnly): find a way to trigger (time limit / scan limit).
- Source index lastModifiedVersion bumped (metadata change) during a paused by-index build with forbidRecordScan.
- Forward build where a source entry key packs to exactly RangeSet FIRST_KEY {0x00} (single-null key, e.g. source on the primary key field with a null primary key value) or a continuation key equal to the range begin.
- WRITE_ONLY_WITH_TRACKING by-index build where a tracked record is deleted and re-inserted with a different source key before the indexer reaches either key.
- Multi-target by-index build (two targets, one tracking, one plain WRITE_ONLY) with updates during a paused build.
