# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexerTest.java
## Visits
- 2026-11-16 65f9c37bc
- 2026-11-23 c5e862619
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexer.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexOperationConfig.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexOperationBaseBuilder.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexing/IndexingHeartbeat.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (block stamps, stand-alone merge heartbeat)
## Explored
- OnlineIndexerTest is an abstract helper base with no @Test methods; companion is standalone (copies setup helpers), does not extend it.
- OnlineIndexer.checkAnyOngoingOnlineIndexBuildsAsync(store, index, lease): CANDIDATE BUG - compares heartbeatTime < now + lease, so any heartbeat (even stale) counts as active. IndexingHeartbeat.checkHeartbeats uses age < lease correctly.
- IndexingPolicy.Builder.allowTakeoverContinue(Collection): CANDIDATE BUG - EnumSet.copyOf(List.of()) throws IllegalArgumentException, javadoc says empty allows no conversion.
- IndexingPolicy.toBuilder round trip: all fields preserved (PASS).
- indexingCatcher CONTINUE/REBUILD paths (commit 87fea2a43): read, each adjustment attempted once; no obvious loop.
- AQA-1 fix (#4929, heartbeatTime > now - lease): stale-only heartbeats (incl. age == lease+1 and time 0) -> false; mixed stale+fresh -> true; 2-arg overload uses DEFAULT_LEASE_LENGTH_MILLIS; unparseable heartbeat -> false; lease 0 -> false for past heartbeats; heartbeat 5 min in the future -> true; instance method uses configured setLeaseLengthMillis. All PASS. AQA-1 regression test passes now.
- Note: IndexingHeartbeat.checkHeartbeats treats heartbeats >1 day in the future as bad data (inactive), while checkAnyOngoingOnlineIndexBuildsAsync treats any future heartbeat as active. Inconsistent, but no javadoc on checkAnyOngoing covers future heartbeats, so not reported.
- clearIndexingHeartbeats maxIteration counting: already covered in OnlineIndexingHeartbeatTest / IndexingHeartbeatLowLevelTest, skipped.
- Upstream diff c5e862619..e93b2a893: stand-alone mergeIndexes now claims a "MERGE" heartbeat (non-mutual) on WRITE_ONLY targets and clears it via clearHeartbeatIfSet; AQA-2 fix. Merge-lease behavior (foreign fresh/stale heartbeat, non-write-only states, enqueue-merge path) is already covered by OnlineIndexerMergeTest, so no new merge tests.
- blockIndexBuilds(id, ttl) then wait past ttl, buildIndex without allowUnblock: continues and marks readable (PASS).
- blockIndexBuilds(id, null) after an earlier timed block (+unblock): CANDIDATE BUG - performIndexingStampOperation (~1344-1349) copies the old stamp and only sets blockExpireEpochMilliSeconds when ttl > 0, so the indefinite block inherits the old expiry and expires.
- getLimit with setInitialLimit > setLimit: OnlineIndexOperationConfig.getInitialLimit is min(initial, max); trivially correct, not tested.
- Duplicate target indexes [A, A] with a source index: validateIndexSetting throws "multi targets by a source index" before deduplicating. Only a code comment ("Remove duplications") hints otherwise; not a solid spec, not tested.
## Rejected
- setPendingWriteQueueIndexesMaxDrainAttempts "Must be positive" not validated: 0/negative just means one attempt, no exception is promised - not a clear spec violation.
- OnlineIndexOperationConfig.Builder.setInitialLimit javadoc says default initial limit is DEFAULT_LIMIT, but effective default is maxLimit; base builder javadoc says non-positive -> max limit. Docs conflict with each other, not a solid reference.
## Untried
- ifMismatchPrevious=REBUILD after a partial by-records build, then by-index request: verify stamp becomes BY_INDEX and index readable.
- Stand-alone merge vs mutual indexing: a mutual indexer (allowMutual heartbeat) never checks other heartbeats, so it can start while a stand-alone MERGE lease is active. Comment says merged indexes should not be built mutually; look for a stated invariant first.
- checkAnyOngoingOnlineIndexBuilds returns true while only a stand-alone MERGE heartbeat exists (javadoc says "being built").
- unblockIndexBuilds(id) with a mismatching id, then a timed re-block: expiry/ID interaction.
- checkAnyOngoingOnlineIndexBuildsAsync with negative / Long.MIN_VALUE lease (now - lease overflows -> everything active); no spec, low value.
