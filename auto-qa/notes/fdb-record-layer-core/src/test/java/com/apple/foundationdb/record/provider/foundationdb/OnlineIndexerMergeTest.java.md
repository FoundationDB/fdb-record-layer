# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexerMergeTest.java
## Visits
- 2026-12-18 5d4410e4908d2dffcaa49ac312f1b3974feb9d37
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingMerger.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (mergeIndexes, updateHeartbeat, clearHeartbeats)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexer.java (mergeIndex, indexingLauncher, enqueue retry path)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexDeferredMaintenanceControl.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexing/IndexingHeartbeat.java
## Explored
- Merges limit recovery after a multi-merge failure (IndexingMerger.handleSuccess): CANDIDATE BUG, `(mergesLimit * 5) / 4` never grows a limit of 1..3, so a single failure that dilutes the limit to 1 keeps it at 1 for the rest of the merge session (mergeIndexAfterIsolatedMultiMergeFailureRecoversMergesLimit)
- mergeSessionId non-null and stable across merger re-invocations, including after a failure: pass
- Repartition "second chance" after repartition failures reach -1 and the merge then succeeds: pass ([0, 1, -1, 0])
- Stand-alone merge of a WRITE_ONLY index failing with a non-retriable error after renewing its heartbeat: heartbeat is cleared, pass
- Foreign exclusive heartbeat written while a stand-alone merge runs: merge's pre-commit callback detects it (after a commit conflict retry), throws SynchronizedSessionLockedException, clears only its own heartbeat: pass
- Each mergeIndex() call builds a new IndexingBase (indexingLauncher), so merger limits do not persist across calls
## Rejected
## Untried
- mergeSuccesses is never reset on failure: after 3 successes a failure halves the limit, and the very next success grows it again (no "consecutive successes" requirement) - check if intended
- failureCountLimit (1000) is never reset on success; a long merge session with many isolated failures gives up on any later failure
- mergeControlRef is not reset per iteration: a failure before the store opens in iteration N>1 is handled with the stale mergeControl of iteration N-1 (its lastStep/mergesTried), may lead to wrong limit adjustments instead of giving up
- Multi-target stand-alone merge where one target is WRITE_ONLY with an active foreign heartbeat and the other READABLE: no merge of either should run, and no heartbeats should be left
- Stand-alone merge where the index becomes READABLE mid-merge (updateHeartbeat skipped) - heartbeat cleanup via clearHeartbeatIfSet
- handleSingleMergeFailure when the maintainer sets its own time quota: halving sequence and give-up at <= 2
