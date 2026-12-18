# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexerMultiTargetTest.java
## Visits
- 2026-12-18 5d4410e4908d2dffcaa49ac312f1b3974feb9d37
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingMultiTargetByRecords.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (handleStateAndDoBuildIndexAsync, setIndexingTypeOrThrow, iterateRangeOnly, rebuildIndexAsync, maybePresetRecordsRangeAsync)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingCommon.java (computeRecordsRange, fillTargetIndexers)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexer.java (Builder.validateIndexSetting, indexingCatcher, shouldAllowTypeConversionContinue)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingSubspaces.java (eraseAllIndexingDataButTheLockAndRangeSet)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexing/IndexingHeartbeat.java
## Explored
- Companion extends OnlineIndexerTest (abstract, no @Test), like the original.
- REBUILD while an exclusive multi-target session is active: CANDIDATE BUG. handleStateAndDoBuildIndexAsync calls
  clearAndMarkIndexWriteOnly (-> clearIndexData -> eraseAllIndexingDataButTheLockAndRangeSet, which also erases the
  heartbeats) before setIndexingTypeOrThrow checks the heartbeats in the same transaction, so the check never sees the
  active session. Both setIfWriteOnly(REBUILD) on the same targets and a single-target ifMismatchPrevious(REBUILD) on one
  target succeed; the active session then fails with UnexpectedReadableException ("All/Some indexes are built").
  Contrast: a MULTI_TARGET_TO_SINGLE takeover is rejected (testForbidConversionOfActiveMultiTarget).
- Typed primary keys, targets on two record types (COUNT+VALUE each), reverse crash, deletes/inserts at both ends and
  middle, forward finish: COUNTs exact, scrub clean (PASS).
- Inline rebuildIndex of multi targets on two typed record types with setMaxWriteLimitBytes(1) (continuation per record
  within the caller transaction, betweenInclusive(cont, high)): COUNTs exact (PASS).
- Code read: rebuild with reverse order is rejected up front ("rebuild do not support reverse scan order"), so the
  forward-cursor + reverse-handler mismatch in rebuildRangeOnly is unreachable.
- Code read: Builder dedups targets with a HashSet and sorts by name, so the primary is the alphabetically first target
  and target order never matters.
- Code read: setRecordTypes with multi targets is rejected in IndexingCommon.fillTargetIndexers (javadoc says not allowed).
- Code read: insertRanges ignores the requireEmpty result for secondary targets; diverging secondary range sets seem to be
  prevented by stamps (takeovers change a target's stamp, then a multi continuation throws PartlyBuiltException).
- Code read: validateTypeStamp (per transaction) only compares the method, not the target list.
## Rejected
- (none)
## Untried
- validateTypeStamp only compares the method: find a path where a target's stamp is replaced by another MULTI_TARGET
  stamp with a different target list while a session is running (e.g. via the REBUILD path above with [A,B] vs [B,C]).
- After the REBUILD candidate: does a later continuation of the remaining multi targets (stamp still MULTI with the
  rebuilt target) work, and are COUNTs exact?
- Single-target variant of the REBUILD-during-active-session race (same code path, not multi-specific).
- setTrackProgress with multi targets: scanned-record counts per target (IndexBuildState) vs. retries.
- Multi target with a synthetic (joined) index plus a regular index, crash and continue.
