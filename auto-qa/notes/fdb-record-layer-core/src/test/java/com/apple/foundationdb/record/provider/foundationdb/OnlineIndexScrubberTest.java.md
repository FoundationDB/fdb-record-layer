# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexScrubberTest.java
## Visits
- 2026-11-19 bf040b1e3
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/OnlineIndexScrubber.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexScrubbing.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexScrubbingTools.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/ValueIndexScrubbingToolsMissing.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/ValueIndexScrubbingToolsDangling.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/VersionIndexMaintainer.java (getIndexScrubbingTools reuses the value tools)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/StandardIndexMaintainer.java (filteredIndexEntries, checkUniqueness)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingBase.java (iterateRangeOnly, handleCursorResult, updateMaintainerBuilder, iterateAllRanges)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexingThrottle.java (buildCommitRetryAsync, handleLimitsPostRunnerTransaction resets recordsScanned on failure)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/FDBDatabaseRunnerImpl.java (RunRetriable calls handlePostTransaction after every attempt)
## Explored
- OnlineIndexerTest is an abstract base without @Test methods; the companion extends it.
- Commit-conflict retry of a scrubbing transaction: CANDIDATE BUG (now AQA-29). IndexScrubbing.reportIssues runs in whenComplete of indexScrubRangeOnly, i.e. before the runner commits, so a retried transaction counts its issues twice.
- Several limited runs (setLimit 4, setEntriesScanLimit 4, allowRepair=false) on missing scrubbing: every record scanned exactly once, every issue reported once, range set cleared at end. PASS.
- Fan-out (repeated) value index: missing/dangling detection and repair. PASS.
- Index with null values, dangling with limits and continuations containing nulls: PASS.
- Visit 2 diff bf040b1e3..e93b2a893: only `ScrubbingPolicy` made final; IndexingBase changes are in heartbeat/merge code, not in the scrub path.
- Version index (stored record versions): missing entries restored with the exact versioned key, dangling entry removed. PASS.
- Sparse index (IndexPredicate.ValuePredicate): records failing the predicate are not reported as missing; a real missing entry is found and repaired. PASS.
- IndexMaintenanceFilter SOME (keeps only some fan-out entries): filtered-out entries not reported; real missing one repaired. PASS.
- setRecordTypes restricted to one type of a multi-type index: only that type's missing entries are counted and repaired. PASS.
- READABLE_UNIQUE_PENDING unique index with a recorded duplicate (records 3 and 9 share a value): clearing the entry of record 9 and running a missing scrub with repair throws RecordIndexUniquenessViolation (StandardIndexMaintainer.checkUniqueness only records violations when isWriteOnly(), throws otherwise) and aborts the whole scrub: CANDIDATE BUG. The scrubber can never get past this record. The "missing index entry" warning is logged before the failing transaction (same root cause as AQA-29).
- Visit 3 diff e93b2a893..2325a7344: only IndexScrubbing (#5046, fixes AQA-29): issues and scanCounter are now reported in a post-commit hook. recordsScanned is shared across retries but reset to 0 by handleLimitsPostRunnerTransaction on failure, so the post-commit scan count is correct. Upstream added testScrubberCountsIssuesOnceWhenCommitIsRetried and testScrubberEntriesScanLimitIgnoresRetriedTransactions (scan limit + retry).
- Missing scrub with repair + commit-conflict retry: issue counted once, entry restored. PASS.
- Dangling scrub with repair + commit-conflict retry (conflict made by rewriting a loaded record from an FDBStoreTimer.increment hook): 2 issues counted once, entries removed. PASS.
- Index whose key contains the primary key field (concat(num_value_2, rec_no), stored without a duplicated pk): missing and dangling detection/repair across continuations (limit 3). PASS.
## Rejected
- Dangling scrubber not detecting stale entries that point to an existing record with a different value: by design, the class javadoc defines dangling as "index entries pointing to non-existing record(s)".
- NPE in getKeyFromCursorResult(null) when the cursor stops before returning an item: the scrub cursors only have a returned-row limit (limit+1 >= 2, validateLimits requires limit > 0), so hasMore with a null last result cannot happen.
- Reverse scan order in the scrubber: OnlineIndexScrubber always uses IndexingPolicy.DEFAULT, so the reverse path is not reachable.
## Untried
- Dangling scrubber on a READABLE_UNIQUE_PENDING index: removing the dangling entry of one of the duplicates; uniqueness violations of the deleted record are left behind?
- Missing scrub with allowRepair=false on a unique-pending duplicate: should report without throwing (likely passes; confirms the candidate is repair-only).
- Scrubbing with trackProgress=true writes the index build "scanned records" counter of a readable index (iterateRangeOnly mutates indexBuildScannedRecordsSubspace); check if getIndexBuildStateAsync then reports odd values.
- Filtered (predicate) index on a synthetic/joined type with scrubbing (JoinedRecordTypeTest.addFilteredJoinedIndex).
- Commit retry on the last (range-exhausting) transaction of a dangling/missing scrub: rangeSet.clear() then retry; check the next call starts fresh and counts are right.
- Scrubbing a keyWithValue index (Index value expression): missing check compares only keys, so a stale covering value is not detected; check the docs before calling it a bug.
