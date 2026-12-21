# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStoreTest.java
## Visits
- 2026-11-23 c5e862619
- 2026-12-20 cefaa7603
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStore.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStoreBase.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/StandardIndexMaintainer.java (deleteWhere)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/SplitHelper.java
## Explored
- Production diff c5e862619..cefaa7603: only `final` added to SplitHelper and DistinctFilterCursorClosure; nothing new to test.
- dryRunSaveRecordAsync with an oversized record and split_long_records=false: CANDIDATE BUG. The real save throws
  FDBStoreValueSizeException, the dry run succeeds (SplitHelper.dryRunSaveWithSplitOnlySetSizeInfo ignores splitLongRecords).
  Test: dryRunSaveRecordRejectsOversizedRecordWithoutSplitLongRecords.
- dryRunSaveRecordAsync(rec, check, version, behavior): CANDIDATE BUG. FDBRecordStore.dryRunSaveRecordAsync discards version
  and behavior (passes null, DEFAULT), so NO_VERSION + non-null version is not rejected (and IF_PRESENT/WITH_VERSION versions
  are dropped from the returned record/size info). Test: dryRunSaveRecordRejectsVersionWithNoVersionBehavior.
- dryRun size info with store_record_versions=true (DEFAULT behavior): matches the real save (PASS). Note the dry run still
  claims a local version from the context.
- deleteRecord twice in one transaction after preloadRecordAsync: second returns false (PASS).
- Old version format + WITH_VERSION on a store without store_record_versions leaves the version key on delete: documented
  as Issue #964 in VersionstampSaveBehavior.WITH_VERSION javadoc; not reported.
- deleteRecordsWhere with a same-transaction versioned save: context.clear removes cached version mutations; covered by
  VersionIndexTest.deleteRecordsWhereWithVersion; not retested.
- deleteRecordsWhere with STRING prefix "a" vs sibling "a\u0000b": CANDIDATE BUG. Records range uses
  subspace(prefix).range() (sibling record survives), but StandardIndexMaintainer.deleteWhere (~876) clears
  [pack(prefix), strinc(pack(prefix))), which also covers "a\u0000b" (02 61 00 FF 62 00). The sibling's VALUE index
  entries are deleted and its grouped COUNT becomes 0. Tests: deleteRecordsWhereStringPrefixKeepsIndexEntriesOfNulSuffixedPrefix,
  deleteRecordsWhereStringPrefixKeepsCountOfNulSuffixedPrefix. Same family as AQA-22 (KeySpacePath).
- Overwriting a split record with a small one: no stale split keys (PASS).
- Two concurrent saveRecordAsync(ERROR_IF_EXISTS) of the same pk in one transaction (preload cache + write lock): exactly one fails (PASS).
- ERROR_IF_RECORD_TYPE_CHANGED with union store (MySimpleRecord2 vs MySimpleRecord3, same string pk): throws, old record kept (PASS).
## Rejected
- getSnapshotRecordCount(PATH, scalar) on a COUNT index added with addIndex("MyRecord", ...): throws
  AggregateFunctionNotSupportedException (needs a universal/record-count index); used evaluateAggregateFunction instead.
## Untried
- dryRunSaveRecordAsync skips index maintenance: a unique-index violation or an index key too large is not detected by
  a dry run (check whether relational DRY RUN INSERT is meant to catch these).
- dryRunSaveRecordAsync on a store with an update lock (RecordsUpdateLockTest covers some of it).
- dryRunDeleteRecordAsync skips validateRecordUpdateAllowed (real delete throws under a records update lock).
- deleteRecordsWhere with a BYTES prefix (e.g. [0x01] vs [0x01, 0x00, ...]) and other index types (RANK, SUM, MAX_EVER, TEXT, permuted min/max) for the same strinc issue.
- deleteRecordsWhere with a NUL-suffixed prefix while the index is WRITE_ONLY_WITH_QUEUE (queued DELETE_WHERE replay).
- Old version format (useOldVersionFormat) version range clear on deleteRecordsWhere.
- Record versions: versionstamp ordering of several saves in one transaction; saveRecord with explicit incomplete version and storeRecordVersions=false.
- Split record exactly at SPLIT_RECORD_SIZE and SPLIT_RECORD_SIZE+1 with omitUnsplitRecordSuffix.
