# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexerPendingWriteQueueTest.java
## Visits
- 2026-11-19 bf040b1e3
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/queue/PendingWritesQueue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingPendingWriteQueue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (markIndexReadableForIndex, drainIndexes)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingThrottle.java (populateDrainRequiredIndexes)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/StandardIndexMaintainerWithQueue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStore.java (WRITE_ONLY_WITH_QUEUE update / deleteWhere enqueue)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/SplitHelper.java (KeyValueUnsplitter used by getQueueCursor)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/StandardIndexMaintainer.java (uniqueness violations add/remove during drain)
## Explored
- PendingWritesQueue.getQueueCursor with skip: CANDIDATE BUG, skip ignored (inner cursor clears skip, unsplitter only applies row limit). Same as Lucene AQA-12.
- getQueueCursor with returned row limit + continuation, paging 2 at a time: OK.
- Replay order for the same record (update then delete in separate txns; two updates in one txn; delete+reinsert then update), both in built and unbuilt ranges: OK.
- Split queue entries (record > 100KB, split long records): drained, applied and cleared, counter cleared: OK.
- Changes bf040b1e3..e93b2a893 in these files: only IndexingBase heartbeat clearing / stand-alone mergeIndexes lease, and a final modifier in FDBRecordStore. Nothing queue-specific.
- Unique queued index: a duplicate created by one queued save and resolved by a later queued delete (both drained in one txn): violation added then removed, index READABLE: OK (async checker vs removeUniquenessViolationsAsync race did not show).
- getQueueCursor REVERSE_SCAN over split (>100KB) entries: entries intact and newest first: OK.
- getQueueCursor scanned-bytes limit 1 with continuations over split entries: one entry per page, every entry once: OK.
- Incarnation ordering (updateIncarnation between enqueues): older incarnation first: OK.
- Queue overflow with DISABLE_INDEX_ON_PENDING_WRITE_QUEUE_OVERFLOW while an indexer is paused mid-build: index does not end READABLE with a stale entry: OK.
- DELETE_WHERE queued followed by a save in the deleted prefix: already covered by TEST_FILE#deleteWhereThroughQueueOnPlainValueIndex.
## Rejected
- setPendingWriteQueueIndexesMaxDrainAttempts(0 / negative): javadoc says "Must be positive" but does not promise validation; a 0 still runs one attempt. Not worth reporting.
- drainRemovesUniquenessViolationResolvedByLaterQueuedDelete (unique index built with a pause for queued writes, a duplicate later resolved by a queued delete): deleted by the orchestrator as flaky, 2 of 3 passes in isolation, and it failed in the full companion run with RecordIndexUniquenessViolation "Uniqueness violation when making index readable" (FDBRecordStore.checkAndUpdateBuiltIndexState ~4185). Not verified as a bug; see Untried.
## Untried
- getQueueCursor with skip combined with a row limit and a continuation (does the continuation after skip point to the right place once skip is fixed).
- Drain when MAX_PENDING_WRITE_QUEUE_SIZE is lowered below the current size (drain must still work; enqueue during drain).
- Unique queued index: swap-like sequence inside a single user transaction (save dup then delete original in the same txn), check violation state after drain.
- deleteRecordsWhere on a unique queued index with recorded violations in the deleted prefix: are the violations cleared on drain.
- Overflow-disable mid-build: check exactly which error the indexer raises and that a later rebuild is clean.
- Drain with a time limit / small ThrottledRetryingIterator row limit across many entries with a concurrent writer (continuation after cleared entries).
- Investigate the flaky drainRemovesUniquenessViolationResolvedByLaterQueuedDelete scenario (see Rejected): sometimes making the index readable still sees the uniqueness violation that a queued delete should have resolved. Possibly a race between draining the queue and the violation check; make it deterministic before reporting.
