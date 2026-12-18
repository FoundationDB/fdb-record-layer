# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexingHeartbeatTest.java
## Visits
- 2026-12-18 5d4410e4908d2dffcaa49ac312f1b3974feb9d37
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexing/IndexingHeartbeat.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (heartbeat handling: setIndexingTypeOrThrow, updateHeartbeat, clearHeartbeats, markIndexReadable, mergeIndexes, rebuildIndexAsync)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexer.java (getIndexingHeartbeats, clearIndexingHeartbeats, checkAnyOngoingOnlineIndexBuildsAsync)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingSubspaces.java (eraseAllIndexingDataButTheLockAndRangeSet clears heartbeats)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStore.java (clearReadableIndexBuildData)
## Explored
- clearIndexingHeartbeats(Long.MAX_VALUE, 0): CANDIDATE BUG, `now >= heartbeatTime + minAge` overflows and clears every heartbeat (test clearIndexingHeartbeatsWithHugeMinAgeKeepsRecentHeartbeats)
- active exclusive foreign heartbeat on a partly built WRITE_ONLY index: continued exclusive build throws SynchronizedSessionLockedException (top-level, not wrapped) and leaves the foreign heartbeat: OK
- heartbeat > 1 day in the future plus an unparseable heartbeat: build proceeds, invalid shows as INVALID_HEARTBEAT_INFO, all cleared at readable: OK
- buildIndex(false): own heartbeat cleared at session end, index stays write-only: OK
- Note: building from DISABLED erases all heartbeats (eraseAllIndexingDataButTheLockAndRangeSet), so lock tests need a partly built WRITE_ONLY index
## Rejected
- Expecting SynchronizedSessionLockedException as root cause of buildIndex failure: it is thrown directly, test was wrong
- Stale IndexingBase.heartbeat field carried into a later mergeIndex: not possible, indexingLauncher creates a new IndexingBase per operation
## Untried
- OnlineIndexer.markReadable() after buildIndex(false) on a WRITE_ONLY_WITH_QUEUE index: drain writes heartbeats with the stale (previous session) heartbeat object; if marking readable then fails (uniqueness), that heartbeat may be left behind uncleared
- markReadable that ends in READABLE_UNIQUE_PENDING: are other indexers' heartbeats kept (only READABLE clears all)? Check javadoc "When an index becomes readable any existing heartbeat will be deleted"
- Mutual indexer started while an exclusive BY_RECORDS session holds an active heartbeat (mutual does not check heartbeats; relies on typestamp/takeover policy)
- clearIndexingHeartbeats with maxIteration smaller than count: counts checked items, not deleted ones; verify against javadoc
- Multi-target build: heartbeats on follower indexes are cleared at end (getIndexingHeartbeats only reads primary)
