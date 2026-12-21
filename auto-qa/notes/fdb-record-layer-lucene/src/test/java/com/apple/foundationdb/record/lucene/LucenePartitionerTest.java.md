# Notes: fdb-record-layer-lucene/src/test/java/com/apple/foundationdb/record/lucene/LucenePartitionerTest.java
## Visits
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-lucene/src/main/java/com/apple/foundationdb/record/lucene/LucenePartitioner.java
- fdb-record-layer-lucene/src/main/java/com/apple/foundationdb/record/lucene/LuceneRepartitionPlanner.java
- fdb-record-layer-lucene/src/main/java/com/apple/foundationdb/record/lucene/LuceneRecordCursor.java (partition traversal via getNextNewer/OlderPartitionInfo)
## Explored
- getEdgeNDocuments with multi-column grouping: CANDIDATE BUG. Builds group comparisons from groupingKey.get(0) only, so for groupBy(group, score) it searches directory (group) and finds 0 docs; repartitioning of such indexes fails (oldestDocumentsWithTwoColumnGroupingAreFound).
- moveDocsFromPartition "0 records fetched" error path: CANDIDATE BUG. `new RecordCoreException("... {}", ctx)` passes one key/value arg, so LoggableException throws IllegalArgumentException("Unbalanced key/value logging info") instead (rebalanceWithNoDocumentsFoundThrowsRecordCoreException).
- getNextNewerPartitionInfo: CANDIDATE BUG. Range starts at strinc(pack(currentKey)), skipping a newer partition whose from-key packing extends the current one (e.g. (1000,"a") -> (1000,"a\0b")). Same strinc family as the KeySpaceDirectory candidates, different code site. getNextOlderPartitionInfo uses TupleRange exclusive-high and is fine.
- selectQueryPartitionAsync (asc/desc x EQUALS/LT/LTE/GT/GTE): reviewed by reading; logic is correct/conservative for long partition values (strinc on Tuple(long) is safe).
- addToAndSavePartitionMetadata / getOrCreatePartitionInfo "older than full partition" optimisation: reviewed by reading, looks correct.
- clearEmptyPartition neighbour metadata update: reviewed by reading, looks correct.
## Rejected
- (none yet)
## Untried
- moveDocsFromPartition with records that have multiple grouping entries (FanOut grouping): loop writes entry for every group into destinationPartitionId of this group, but only deletes from groupingKey; count incremented per entry with fixed groupingKey.
- rebalancePartitions closes its ChainedCursor in try-with-resources before the async loop completes (multi-group case).
- processPartitionRebalancing throws IllegalArgumentException synchronously (not a failed future) for count <= 0.
- isSortedByPartitionField: sort by partition field + pk with differing reverse flags.
- Ascending query across partitions with string primary keys sharing a timestamp (end-to-end impact of the getNextNewerPartitionInfo bug).
