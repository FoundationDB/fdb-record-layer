# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexerWriteOnlyWithTrackingTest.java
## Visits
- 2026-12-18 5d4410e4908d2dffcaa49ac312f1b3974feb9d37
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexing/IndexingTrackingTable.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/StandardIndexMaintainer.java (updateWhileWriteOnly, isAlreadyIndexed, updateWriteOnlyWithTracking)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStore.java (updateWhileWriteOnlyWithTracking, markIndexNotReadable, markIndexWriteOnlyCheckTargetState, clearIndexData)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (markSingleIndexWriteOnly, writeOnlyWithTrackingRefusalReason, cacheQueuedIndexes, tracking prefetch)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingSubspaces.java (eraseAllIndexingDataButTheLockAndRangeSet)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/IndexState.java
## Explored
- WRITE_ONLY_WITH_QUEUE -> store.markIndexWriteOnly(WRITE_ONLY_WITH_TRACKING) with a queued user update on a fully built
  (range set full) queue-capable value index, then continued tracking build: CANDIDATE BUG. The transition is accepted
  without draining or refusing; the indexer only drains indexes that are WRITE_ONLY_WITH_QUEUE (cacheQueuedIndexes), and
  markReadable erases the queue, so the queued update is lost (index keeps the old entry). Related to AQA-28 (same
  root: queue erased at readable without drain) but triggered by a state transition, not by markReadable on a queue index.
- Plain WRITE_ONLY build interrupted, then markIndexWriteOnly(WRITE_ONLY_WITH_TRACKING) without clearing, user
  inserts/updates/deletes, continued tracking build: SUM exact (PASS).
- READABLE -> markIndexWriteOnly(WRITE_ONLY_WITH_TRACKING) (range set re-filled to full), user writes, rebuild via indexer:
  SUM exact (PASS).
- User writes on a tracking index before any stamp exists (by-records rules), then a BY_INDEX build (forbidRecordScan):
  SUM exact (PASS).
- markIndexDisabled clears the tracking table (clearIndexData -> eraseAllIndexingDataButTheLockAndRangeSet): read, OK.
## Rejected
- (none)
## Untried
- WRITE_ONLY_WITH_QUEUE -> plain WRITE_ONLY (markIndexWriteOnly(index)) with queued updates: very likely loses them the
  same way (same root cause as the candidate above).
- IndexMaintenanceFilter that excludes some values (filtered insert is tracked but not indexed), then updates that move
  the record in and out of the filter, before and after the indexer passes it.
- By-index build where the source index has no entry for a record (filtered source): an insert is tracked+indexed
  unconditionally, but later updates with both old/new source keys null return DONE (StandardIndexMaintainer
  updateWriteOnlyByIndex) and leave the stale value.
- deleteRecordsWhere on a grouped SUM index in WRITE_ONLY_WITH_TRACKING, followed by re-inserts in the deleted prefix.
- TimeWindowLeaderboard index with count duplicates (non-idempotent) built with tracking.
- COUNT_UPDATES / COUNT_NOT_NULL indexes built with tracking.
