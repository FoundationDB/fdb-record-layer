/*
 * LucenePartitionerAutoQATest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.apple.foundationdb.record.lucene;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecordsTextProto;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreConcurrentTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.indexes.TextIndexTestUtils;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.KeySpacePath;
import com.apple.foundationdb.record.provider.foundationdb.properties.RecordLayerPropertyStorage;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.ScanComparisons;
import com.apple.foundationdb.record.test.TestKeySpace;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.util.List;
import java.util.Map;

import static com.apple.foundationdb.record.metadata.Key.Expressions.concat;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static com.apple.foundationdb.record.metadata.Key.Expressions.function;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag(Tags.RequiresFDB)
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class LucenePartitionerAutoQATest extends FDBRecordStoreConcurrentTestBase {
    private static final String COMPLEX_DOC = "ComplexDocument";

    @Test
    void oldestDocumentsWithTwoColumnGroupingAreFound() {
        // BUG AQA-68: LucenePartitioner.getEdgeNDocuments filters on groupingKey.get(0) only, so a multi-column group
        // finds no documents. Spec: LucenePartitioner.java:967 javadoc ("get the oldest N index entries in a given
        // Lucene partition").
        // checks that getOldestNDocuments (used to pick documents to move when repartitioning) searches the full two-column group
        final Index index = new Index("Complex$twoColumnGroups",
                concat(function(LuceneFunctionNames.LUCENE_TEXT, field("text")),
                        function(LuceneFunctionNames.LUCENE_SORTED, field("timestamp")))
                        .groupBy(field("group"), field("score")),
                LuceneIndexTypes.LUCENE,
                Map.of(LuceneIndexOptions.INDEX_PARTITION_BY_FIELD_NAME, "timestamp",
                        LuceneIndexOptions.INDEX_PARTITION_HIGH_WATERMARK, "3"));
        final KeySpacePath path = pathManager.createPath(TestKeySpace.RECORD_STORE);
        final RecordLayerPropertyStorage contextProps = RecordLayerPropertyStorage.newBuilder()
                .addProp(LuceneRecordContextProperties.LUCENE_REPARTITION_DOCUMENT_COUNT, 2)
                .build();
        final Tuple groupingKey = Tuple.from(1L, 7L);
        final int docCount = 8;

        try (FDBRecordContext context = openContext(contextProps)) {
            final FDBRecordStore store = openStore(context, path, index);
            store.getIndexDeferredMaintenanceControl().setAutoMergeDuringCommit(false);
            for (int i = 0; i < docCount; i++) {
                store.saveRecord(TestRecordsTextProto.ComplexDocument.newBuilder()
                        .setGroup(1)
                        .setScore(7)
                        .setDocId(i)
                        .setText("some words about things")
                        .setTimestamp(1000L + i)
                        .build());
            }
            commit(context);
        }

        try (FDBRecordContext context = openContext(contextProps)) {
            final FDBRecordStore store = openStore(context, path, index);
            final LucenePartitioner partitioner = ((LuceneIndexMaintainer)store.getIndexMaintainer(index)).getPartitioner();
            final List<LucenePartitionInfoProto.LucenePartitionInfo> partitions = partitioner.getAllPartitionMetaInfo(groupingKey).join();
            assertThat(partitions).hasSize(1);
            assertThat(partitions.get(0).getCount()).isEqualTo(docCount);

            // a regular search over the same group finds all documents
            final ScanComparisons groupComparisons = new ScanComparisons.Builder()
                    .addEqualityComparison(new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, 1L))
                    .addEqualityComparison(new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, 7L))
                    .build();
            final LuceneScanBounds scanBounds = new LuceneScanQueryParameters(groupComparisons,
                    new LuceneQuerySearchClause(LuceneQueryType.QUERY, "*:*", false))
                    .bind(store, index, EvaluationContext.EMPTY);
            assertThat(store.scanIndex(index, scanBounds, null, ScanProperties.FORWARD_SCAN).asList().join())
                    .hasSize(docCount);

            final List<IndexEntry> oldest = partitioner.getOldestNDocuments(partitions.get(0), groupingKey, 3).asList().join();
            assertThat(oldest).hasSize(3);
        }
    }

    @Test
    void nextNewerPartitionIncludesPartitionWhoseKeyExtendsCurrentKey() {
        // BUG AQA-70: getNextNewerPartitionInfo starts at strinc of the packed current key, which skips a partition
        // whose key extends it. Spec: LucenePartitioner.java:1330 javadoc ("get the next newer partition for a given
        // partition key").
        // checks that getNextNewerPartitionInfo returns the next partition when its from-key has the current key's packing as a prefix
        final Index index = new Index("Complex$partitioned",
                concat(function(LuceneFunctionNames.LUCENE_TEXT, field("text")),
                        function(LuceneFunctionNames.LUCENE_SORTED, field("timestamp")))
                        .groupBy(field("group")),
                LuceneIndexTypes.LUCENE,
                Map.of(LuceneIndexOptions.INDEX_PARTITION_BY_FIELD_NAME, "timestamp"));
        final KeySpacePath path = pathManager.createPath(TestKeySpace.RECORD_STORE);
        final Tuple groupingKey = Tuple.from(1L);
        final Tuple olderKey = Tuple.from(1000L, "a");
        final Tuple newerKey = Tuple.from(1000L, "a\0b");
        assertThat(olderKey.compareTo(newerKey)).isNegative();

        try (FDBRecordContext context = openContext()) {
            final FDBRecordStore store = openStore(context, path, index);
            final LucenePartitioner partitioner = ((LuceneIndexMaintainer)store.getIndexMaintainer(index)).getPartitioner();
            partitioner.savePartitionMetadata(groupingKey, partitionInfo(0, olderKey));
            partitioner.savePartitionMetadata(groupingKey, partitionInfo(1, newerKey));
            final Subspace indexSubspace = store.indexSubspace(index);

            final LucenePartitionInfoProto.LucenePartitionInfo next =
                    LucenePartitioner.getNextNewerPartitionInfo(context, groupingKey, olderKey, indexSubspace).join();
            assertThat(next).isNotNull();
            assertThat(next.getId()).isEqualTo(1);
        }
    }

    @Test
    void rebalanceWithNoDocumentsFoundThrowsRecordCoreException() {
        // BUG AQA-69: the RecordCoreException in moveDocsFromPartition passes an odd number of key/values, so it
        // throws IllegalArgumentException instead. Spec: LoggableException constructor javadoc (fdb-extensions
        // LoggableException.java:39-41, odd keyValues throw IllegalArgumentException).
        // checks that rebalancing a partition whose metadata count exceeds its real content reports the intended error
        final Index index = new Index("Complex$partitioned",
                concat(function(LuceneFunctionNames.LUCENE_TEXT, field("text")),
                        function(LuceneFunctionNames.LUCENE_SORTED, field("timestamp")))
                        .groupBy(field("group")),
                LuceneIndexTypes.LUCENE,
                Map.of(LuceneIndexOptions.INDEX_PARTITION_BY_FIELD_NAME, "timestamp",
                        LuceneIndexOptions.INDEX_PARTITION_HIGH_WATERMARK, "3"));
        final KeySpacePath path = pathManager.createPath(TestKeySpace.RECORD_STORE);
        final Tuple groupingKey = Tuple.from(2L);

        try (FDBRecordContext context = openContext()) {
            final FDBRecordStore store = openStore(context, path, index);
            final LucenePartitioner partitioner = ((LuceneIndexMaintainer)store.getIndexMaintainer(index)).getPartitioner();
            partitioner.savePartitionMetadata(groupingKey, partitionInfo(0, Tuple.from(1000L, 2L, 1L)).setCount(10));

            assertThatThrownBy(() -> partitioner.processPartitionRebalancing(groupingKey, 2,
                    new LucenePartitioner.RepartitioningLogMessages(-1, Tuple.from(), 0)).join())
                    .hasCauseInstanceOf(RecordCoreException.class)
                    .hasMessageContaining("0 records fetched");
        }
    }

    @Test
    void rebalanceWithFanOutGroupingKeepsPartitionCountsInSync() throws IOException {
        // BUG AQA-79: with a fan-out grouping key, LucenePartitioner.moveDocsFromPartition loops over every group entry
        // of each moved record, writes the document into each entry's group directory at the destination partition id,
        // and increments only the rebalanced group's count once per entry. Spec: LucenePartitioner
        // addToAndSavePartitionMetadata javadoc ("The count will be incremented"), "The counts, nonetheless, remain
        // valid.", and moveDocsFromPartition javadoc ("Move documents from one Lucene partition to another").
        // checks that moving documents of a record that belongs to two groups (fan-out grouping) keeps each partition's count equal to its documents
        final Index index = new Index("Complex$fanOutGroups",
                concat(function(LuceneFunctionNames.LUCENE_TEXT, field("text")),
                        function(LuceneFunctionNames.LUCENE_SORTED, field("timestamp")))
                        .groupBy(field("tag", KeyExpression.FanType.FanOut)),
                LuceneIndexTypes.LUCENE,
                Map.of(LuceneIndexOptions.INDEX_PARTITION_BY_FIELD_NAME, "timestamp",
                        LuceneIndexOptions.INDEX_PARTITION_HIGH_WATERMARK, "3"));
        final KeySpacePath path = pathManager.createPath(TestKeySpace.RECORD_STORE);
        final int docCount = 6;
        saveDocuments(path, index, docCount, "a", "b");

        rebalanceGroup(path, index, Tuple.from("a"));

        assertPartitionCountsMatchDocuments(path, index, Tuple.from("a"), docCount);
        assertPartitionCountsMatchDocuments(path, index, Tuple.from("b"), docCount);
    }

    @Test
    void rebalanceSingleGroupKeepsPartitionCountsInSync() throws IOException {
        // checks that after one rebalancing step completes, each partition's count equals the documents it holds
        final Index index = new Index("Complex$singleTagGroups",
                concat(function(LuceneFunctionNames.LUCENE_TEXT, field("text")),
                        function(LuceneFunctionNames.LUCENE_SORTED, field("timestamp")))
                        .groupBy(field("tag", KeyExpression.FanType.FanOut)),
                LuceneIndexTypes.LUCENE,
                Map.of(LuceneIndexOptions.INDEX_PARTITION_BY_FIELD_NAME, "timestamp",
                        LuceneIndexOptions.INDEX_PARTITION_HIGH_WATERMARK, "3"));
        final KeySpacePath path = pathManager.createPath(TestKeySpace.RECORD_STORE);
        final int docCount = 6;
        saveDocuments(path, index, docCount, "a");

        rebalanceGroup(path, index, Tuple.from("a"));

        assertPartitionCountsMatchDocuments(path, index, Tuple.from("a"), docCount);
    }

    private void saveDocuments(@Nonnull KeySpacePath path, @Nonnull Index index, int docCount, @Nonnull String... tags) {
        try (FDBRecordContext context = openContext()) {
            final FDBRecordStore store = openStore(context, path, index);
            store.getIndexDeferredMaintenanceControl().setAutoMergeDuringCommit(false);
            for (int i = 0; i < docCount; i++) {
                store.saveRecord(TestRecordsTextProto.ComplexDocument.newBuilder()
                        .setGroup(1)
                        .setDocId(i)
                        .setText("some words about things")
                        .addAllTag(List.of(tags))
                        .setTimestamp(1000L + i)
                        .build());
            }
            commit(context);
        }
    }

    private void rebalanceGroup(@Nonnull KeySpacePath path, @Nonnull Index index, @Nonnull Tuple groupingKey) {
        try (FDBRecordContext context = openContext()) {
            final FDBRecordStore store = openStore(context, path, index);
            store.getIndexDeferredMaintenanceControl().setAutoMergeDuringCommit(false);
            final LucenePartitioner partitioner = ((LuceneIndexMaintainer)store.getIndexMaintainer(index)).getPartitioner();
            final int moved = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                    partitioner.processPartitionRebalancing(groupingKey, 2,
                            new LucenePartitioner.RepartitioningLogMessages(-1, Tuple.from(), 0)));
            assertThat(moved).isPositive();
            commit(context);
        }
    }

    private void assertPartitionCountsMatchDocuments(@Nonnull KeySpacePath path, @Nonnull Index index,
                                                     @Nonnull Tuple groupingKey, int expectedTotal) throws IOException {
        try (FDBRecordContext context = openContext()) {
            final FDBRecordStore store = openStore(context, path, index);
            final LucenePartitioner partitioner = ((LuceneIndexMaintainer)store.getIndexMaintainer(index)).getPartitioner();
            final List<LucenePartitionInfoProto.LucenePartitionInfo> partitions =
                    context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, partitioner.getAllPartitionMetaInfo(groupingKey));
            int total = 0;
            for (LucenePartitionInfoProto.LucenePartitionInfo partition : partitions) {
                final int docs = LuceneIndexTestValidator.getIndexReader(store, index, groupingKey, partition.getId()).numDocs();
                assertThat(partition.getCount())
                        .as("count of partition %d in group %s", partition.getId(), groupingKey)
                        .isEqualTo(docs);
                total += partition.getCount();
            }
            assertThat(total).as("total count of group %s", groupingKey).isEqualTo(expectedTotal);
        }
    }

    @Nonnull
    private static LucenePartitionInfoProto.LucenePartitionInfo.Builder partitionInfo(int id, @Nonnull Tuple key) {
        return LucenePartitionInfoProto.LucenePartitionInfo.newBuilder()
                .setId(id)
                .setCount(1)
                .setFrom(ByteString.copyFrom(key.pack()))
                .setTo(ByteString.copyFrom(key.pack()));
    }

    @Nonnull
    private static FDBRecordStore openStore(@Nonnull FDBRecordContext context, @Nonnull KeySpacePath path, @Nonnull Index index) {
        return LuceneIndexTestUtils.openRecordStore(context, path, metaDataBuilder -> {
            metaDataBuilder.removeIndex(TextIndexTestUtils.SIMPLE_DEFAULT_NAME);
            metaDataBuilder.addIndex(COMPLEX_DOC, index);
        });
    }
}
