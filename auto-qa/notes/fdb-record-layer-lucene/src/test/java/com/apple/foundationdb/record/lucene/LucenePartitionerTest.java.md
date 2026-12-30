# Notes: fdb-record-layer-lucene/src/test/java/com/apple/foundationdb/record/lucene/LucenePartitionerTest.java
## Visits
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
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
- #5061 change (moveDocsFromPartition now waits for all addToAndSavePartitionMetadata futures): single-group rebalance step keeps per-partition counts equal to Lucene numDocs (rebalanceSingleGroupKeepsPartitionCountsInSync passes).
- moveDocsFromPartition with fan-out grouping (groupBy(tag FanOut), record in groups a and b): CANDIDATE BUG. The loop over getRecordFields entries writes the doc into every group's directory at the source group's destination partition id and increments the source group's destination count once per entry, so after rebalancing group a, partition 1 count is 4 but holds 2 docs (rebalanceWithFanOutGroupingKeepsPartitionCountsInSync).
- rebalancePartitions try-with-resources closing ChainedCursor before async loop: ChainedCursor.close only sets a flag not checked by onNext, harmless.
## Rejected
- Counting partition docs with getOldestNDocuments(partition, ...): LuceneRecordCursor continues into neighbouring partitions, so it counts more than one partition; use LuceneIndexTestValidator.getIndexReader(...).numDocs() instead.
## Untried
- processPartitionRebalancing throws IllegalArgumentException synchronously (not a failed future) for count <= 0.
- isSortedByPartitionField: sort by partition field + pk with differing reverse flags.
- Fan-out grouping: check whether docs leaked into the other group's directory (group b partition 1 with no metadata) show up in searches or break a later rebalance/merge of group b.
- Fan-out grouping rebalance where the destination is an existing older/newer partition (not overflow).
- Ascending query across partitions with string primary keys sharing a timestamp (end-to-end impact of the getNextNewerPartitionInfo bug).
