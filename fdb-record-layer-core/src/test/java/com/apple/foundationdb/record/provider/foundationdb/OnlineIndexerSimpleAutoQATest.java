/*
 * OnlineIndexerSimpleAutoQATest.java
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

package com.apple.foundationdb.record.provider.foundationdb;

import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.IndexState;
import com.apple.foundationdb.record.RecordIndexUniquenessViolation;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexOptions;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.expressions.EmptyKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.GroupingKeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.indexes.ValueIndexMaintainerWithQueue;
import com.apple.foundationdb.tuple.Tuple;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexerSimpleAutoQATest extends OnlineIndexerTest {

    private final Index queueIndex = new Index("simple$num_value_2_queue", field("num_value_2"), ValueIndexMaintainerWithQueue.Factory.INDEX_TYPE);
    private final Index countIndex = new Index("simple$count_aqa", new GroupingKeyExpression(EmptyKeyExpression.EMPTY, 0), IndexTypes.COUNT);
    private final Index uniqueIndex = new Index("simple$num_value_2_unique_aqa", field("num_value_2"), IndexTypes.VALUE, IndexOptions.UNIQUE_OPTIONS);

    private void saveSimple(final long recNo, final int numValue2) {
        recordStore.saveRecord(TestRecords1Proto.MySimpleRecord.newBuilder()
                .setRecNo(recNo)
                .setNumValue2(numValue2)
                .build());
    }

    private void populateAndAddIndex(@Nonnull final Index index, final int numRecords) {
        openSimpleMetaData();
        try (FDBRecordContext context = openContext()) {
            for (int i = 0; i < numRecords; i++) {
                saveSimple(i, i * 10);
            }
            context.commit();
        }
        openSimpleMetaData(allIndexesHook(List.of(index)));
        disableAll(List.of(index));
    }

    private void buildQueuedIndexWithoutMarkingReadable() {
        try (OnlineIndexer indexer = newIndexerBuilder(queueIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setUsePendingWriteQueue(List.of(queueIndex)))
                .build()) {
            indexer.buildIndex(false);
        }
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(queueIndex)).isEqualTo(IndexState.WRITE_ONLY_WITH_QUEUE);
            context.commit();
        }
        // A user update while the index is still write-only-with-queue: it goes to the pending queue
        try (FDBRecordContext context = openContext()) {
            saveSimple(0, 777);
            context.commit();
        }
    }

    @Nonnull
    private List<Long> primaryKeysForValue(@Nonnull final Index index, final int value) {
        try (FDBRecordContext context = openContext()) {
            final List<Long> primaryKeys = recordStore.scanIndex(index, IndexScanType.BY_VALUE, TupleRange.allOf(Tuple.from(value)), null, ScanProperties.FORWARD_SCAN)
                    .map(entry -> entry.getPrimaryKey().getLong(0))
                    .asList().join();
            context.commit();
            return primaryKeys;
        }
    }

    private void assertQueuedUpdateIsInReadableIndex() {
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(queueIndex)).isEqualTo(IndexState.READABLE);
            context.commit();
        }
        assertThat(primaryKeysForValue(queueIndex, 777)).containsExactly(0L);
        assertThat(primaryKeysForValue(queueIndex, 0)).isEmpty();
    }

    private long countIndexValue() {
        try (FDBRecordContext context = openContext()) {
            final List<Long> counts = recordStore.scanIndex(countIndex, IndexScanType.BY_GROUP, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                    .map(entry -> entry.getValue().getLong(0)).asList().join();
            context.commit();
            assertThat(counts).hasSizeLessThanOrEqualTo(1);
            return counts.isEmpty() ? 0L : counts.get(0);
        }
    }

    @Nonnull
    private IndexState indexState(@Nonnull final Index index) {
        try (FDBRecordContext context = openContext()) {
            final IndexState state = recordStore.getIndexState(index);
            context.commit();
            return state;
        }
    }

    @Test
    void markReadableIfBuiltWithPendingQueueKeepsQueuedUpdates() {
        // BUG AQA-28: markReadable/markReadableIfBuilt drain the pending write queue only for indexes cached during a
        // build session, so a new indexer marks a WRITE_ONLY_WITH_QUEUE index READABLE and erases its queued updates.
        // Spec: IndexState.WRITE_ONLY_WITH_QUEUE javadoc; FDBRecordStore.markIndexReadable javadoc.
        // markReadableIfBuilt must not make a write-only-with-queue index readable while dropping its queued user updates
        populateAndAddIndex(queueIndex, 5);
        buildQueuedIndexWithoutMarkingReadable();

        try (OnlineIndexer indexer = newIndexerBuilder(queueIndex).build()) {
            indexer.asyncToSync(FDBStoreTimer.Waits.WAIT_ONLINE_BUILD_INDEX, indexer.markReadableIfBuilt());
        }
        assertQueuedUpdateIsInReadableIndex();
    }

    @Test
    void markReadableWithPendingQueueKeepsQueuedUpdates() {
        // BUG AQA-28: markReadable/markReadableIfBuilt drain the pending write queue only for indexes cached during a
        // build session, so a new indexer marks a WRITE_ONLY_WITH_QUEUE index READABLE and erases its queued updates.
        // Spec: IndexState.WRITE_ONLY_WITH_QUEUE javadoc; FDBRecordStore.markIndexReadable javadoc.
        // OnlineIndexer.markReadable of a fresh indexer must not drop the queued user updates of a write-only-with-queue index
        populateAndAddIndex(queueIndex, 5);
        buildQueuedIndexWithoutMarkingReadable();

        try (OnlineIndexer indexer = newIndexerBuilder(queueIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setUsePendingWriteQueue(List.of(queueIndex)))
                .build()) {
            indexer.asyncToSync(FDBStoreTimer.Waits.WAIT_ONLINE_BUILD_INDEX, indexer.markReadable());
        }
        assertQueuedUpdateIsInReadableIndex();
    }

    @Test
    void buildIndexIfDisabledContinueBuildsDisabledIndex() {
        // setIfDisabled(CONTINUE) javadoc: "build the index (effectively, it's the same as rebuild)"
        populateAndAddIndex(countIndex, 7);
        try (OnlineIndexer indexer = newIndexerBuilder(countIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setIfDisabled(OnlineIndexer.IndexingPolicy.DesiredAction.CONTINUE))
                .build()) {
            indexer.buildIndex();
        }
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(countIndex)).isEqualTo(IndexState.READABLE);
            assertThat(recordStore.scanIndex(countIndex, IndexScanType.BY_GROUP, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                    .map(entry -> entry.getValue().getLong(0)).asList().join())
                    .containsExactly(7L);
            context.commit();
        }
    }

    @Test
    void buildIndexIfWriteOnlyErrorRejectsWriteOnlyWithTracking() {
        // getStateDesiredAction maps WRITE_ONLY_WITH_TRACKING to ifWriteOnly, so ERROR must reject it and keep the index unchanged
        populateAndAddIndex(countIndex, 3);
        try (FDBRecordContext context = openContext()) {
            recordStore.markIndexWriteOnly(countIndex, IndexState.WRITE_ONLY_WITH_TRACKING).join();
            context.commit();
        }
        try (OnlineIndexer indexer = newIndexerBuilder(countIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setIfWriteOnly(OnlineIndexer.IndexingPolicy.DesiredAction.ERROR))
                .build()) {
            assertThatThrownBy(indexer::buildIndex).hasMessageContaining("Index state is not as expected");
        }
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(countIndex)).isEqualTo(IndexState.WRITE_ONLY_WITH_TRACKING);
            context.commit();
        }
    }

    @Test
    void buildIndexWithTrackingOnEmptyStoreBecomesReadable() {
        // building a write-only-with-tracking index over an empty store must end with a readable, empty index
        openSimpleMetaData(allIndexesHook(List.of(countIndex)));
        disableAll(List.of(countIndex));
        try (OnlineIndexer indexer = newIndexerBuilder(countIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setUseWriteOnlyWithTracking(List.of(countIndex)))
                .build()) {
            indexer.buildIndex();
        }
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(countIndex)).isEqualTo(IndexState.READABLE);
            assertThat(recordStore.scanIndex(countIndex, IndexScanType.BY_GROUP, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                    .asList().join())
                    .isEmpty();
            context.commit();
        }
    }

    @Test
    void rebuildReadableIndexWithTrackingCountsEachRecordOnce() {
        // setIfReadable(REBUILD) javadoc: "clear the existing data and rebuild"; with tracking requested the rebuilt COUNT must equal the record count
        populateAndAddIndex(countIndex, 6);
        try (OnlineIndexer indexer = newIndexerBuilder(countIndex).build()) {
            indexer.buildIndex();
        }
        assertThat(countIndexValue()).isEqualTo(6L);
        try (OnlineIndexer indexer = newIndexerBuilder(countIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setIfReadable(OnlineIndexer.IndexingPolicy.DesiredAction.REBUILD)
                        .setUseWriteOnlyWithTracking(List.of(countIndex)))
                .build()) {
            indexer.buildIndex();
        }
        assertThat(indexState(countIndex)).isEqualTo(IndexState.READABLE);
        assertThat(countIndexValue()).isEqualTo(6L);
    }

    @Test
    void rebuildWriteOnlyWithTrackingIndexAfterUserWritesCountsEachRecordOnce() {
        // setIfWriteOnly(REBUILD) javadoc: "clear the existing data and rebuild"; tracked user writes must not be counted twice afterwards
        populateAndAddIndex(countIndex, 4);
        try (FDBRecordContext context = openContext()) {
            recordStore.markIndexWriteOnly(countIndex, IndexState.WRITE_ONLY_WITH_TRACKING).join();
            context.commit();
        }
        try (FDBRecordContext context = openContext()) {
            saveSimple(1, 111);
            saveSimple(10, 100);
            context.commit();
        }
        try (OnlineIndexer indexer = newIndexerBuilder(countIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setIfWriteOnly(OnlineIndexer.IndexingPolicy.DesiredAction.REBUILD)
                        .setUseWriteOnlyWithTracking(List.of(countIndex)))
                .build()) {
            indexer.buildIndex();
        }
        assertThat(indexState(countIndex)).isEqualTo(IndexState.READABLE);
        assertThat(countIndexValue()).isEqualTo(5L);
        try (FDBRecordContext context = openContext()) {
            saveSimple(11, 110);
            context.commit();
        }
        assertThat(countIndexValue()).isEqualTo(6L);
    }

    @Test
    void markReadableIfBuiltOnBuiltTrackingIndexKeepsCount() {
        // markReadableIfBuilt of a fully built write-only-with-tracking index returns true and leaves a correct, maintained COUNT
        populateAndAddIndex(countIndex, 5);
        try (OnlineIndexer indexer = newIndexerBuilder(countIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setUseWriteOnlyWithTracking(List.of(countIndex)))
                .build()) {
            indexer.buildIndex(false);
        }
        assertThat(indexState(countIndex)).isEqualTo(IndexState.WRITE_ONLY_WITH_TRACKING);
        try (FDBRecordContext context = openContext()) {
            saveSimple(2, 222);
            saveSimple(20, 200);
            context.commit();
        }
        try (OnlineIndexer indexer = newIndexerBuilder(countIndex).build()) {
            assertThat(indexer.asyncToSync(FDBStoreTimer.Waits.WAIT_ONLINE_BUILD_INDEX, indexer.markReadableIfBuilt())).isTrue();
        }
        assertThat(indexState(countIndex)).isEqualTo(IndexState.READABLE);
        assertThat(countIndexValue()).isEqualTo(6L);
        try (FDBRecordContext context = openContext()) {
            saveSimple(21, 210);
            context.commit();
        }
        assertThat(countIndexValue()).isEqualTo(7L);
    }

    private void buildUniqueIndexWithDuplicatesWithoutMarkingReadable() {
        openSimpleMetaData();
        try (FDBRecordContext context = openContext()) {
            saveSimple(1, 5);
            saveSimple(2, 5);
            saveSimple(3, 6);
            context.commit();
        }
        openSimpleMetaData(allIndexesHook(List.of(uniqueIndex)));
        disableAll(List.of(uniqueIndex));
        try (OnlineIndexer indexer = newIndexerBuilder(uniqueIndex).build()) {
            indexer.buildIndex(false);
        }
        assertThat(indexState(uniqueIndex)).isEqualTo(IndexState.WRITE_ONLY);
    }

    @Test
    void markReadableIfBuiltOnBuiltUniqueIndexWithDuplicatesKeepsItWriteOnly() {
        // a built unique index with duplicates must not become readable through markReadableIfBuilt (false or a violation)
        buildUniqueIndexWithDuplicatesWithoutMarkingReadable();
        try (OnlineIndexer indexer = newIndexerBuilder(uniqueIndex).build()) {
            boolean marked;
            try {
                marked = indexer.asyncToSync(FDBStoreTimer.Waits.WAIT_ONLINE_BUILD_INDEX, indexer.markReadableIfBuilt());
            } catch (RecordIndexUniquenessViolation e) {
                marked = false;
            }
            assertThat(marked).isFalse();
        }
        assertThat(indexState(uniqueIndex)).isEqualTo(IndexState.WRITE_ONLY);
    }

    @Test
    void markReadableAllowingUniquePendingThenResolvedBecomesReadable() {
        // allowUniquePendingState javadoc: duplicates -> READABLE_UNIQUE_PENDING; once resolved, markReadableIfBuilt makes it READABLE
        buildUniqueIndexWithDuplicatesWithoutMarkingReadable();
        try (OnlineIndexer indexer = newIndexerBuilder(uniqueIndex)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder().allowUniquePendingState())
                .build()) {
            assertThat(indexer.asyncToSync(FDBStoreTimer.Waits.WAIT_ONLINE_BUILD_INDEX, indexer.markReadable())).isTrue();
        }
        assertThat(indexState(uniqueIndex)).isEqualTo(IndexState.READABLE_UNIQUE_PENDING);
        try (FDBRecordContext context = openContext()) {
            saveSimple(2, 7);
            context.commit();
        }
        try (OnlineIndexer indexer = newIndexerBuilder(uniqueIndex).build()) {
            assertThat(indexer.asyncToSync(FDBStoreTimer.Waits.WAIT_ONLINE_BUILD_INDEX, indexer.markReadableIfBuilt())).isTrue();
        }
        assertThat(indexState(uniqueIndex)).isEqualTo(IndexState.READABLE);
        assertThat(primaryKeysForValue(uniqueIndex, 5)).containsExactly(1L);
        assertThat(primaryKeysForValue(uniqueIndex, 7)).containsExactly(2L);
    }

    @Test
    void multiTargetBuildWithUniqueDuplicatesMarksOtherTargetReadable() {
        // allowUniquePendingState(false) javadoc: the exception refers to the duplicated index, "Other target indexes (if indexed successfully) will be marked as readable"
        openSimpleMetaData();
        try (FDBRecordContext context = openContext()) {
            saveSimple(1, 5);
            saveSimple(2, 5);
            saveSimple(3, 6);
            context.commit();
        }
        openSimpleMetaData(allIndexesHook(List.of(countIndex, uniqueIndex)));
        disableAll(List.of(countIndex, uniqueIndex));
        try (OnlineIndexer indexer = newIndexerBuilder(List.of(countIndex, uniqueIndex)).build()) {
            assertThatThrownBy(indexer::buildIndex).isInstanceOf(RecordIndexUniquenessViolation.class);
        }
        assertThat(indexState(countIndex)).isEqualTo(IndexState.READABLE);
        assertThat(countIndexValue()).isEqualTo(3L);
        assertThat(indexState(uniqueIndex)).isEqualTo(IndexState.WRITE_ONLY);
    }

    @Test
    void continuedMultiTargetBuildWithQueuedSecondaryDrainsQueue() {
        // a continued multi-target build (plain write-only primary, write-only-with-queue secondary) must drain the secondary's queue before marking it readable
        populateAndAddIndex(countIndex, 5);
        openSimpleMetaData(allIndexesHook(List.of(countIndex, queueIndex)));
        disableAll(List.of(countIndex, queueIndex));
        try (OnlineIndexer indexer = newIndexerBuilder(List.of(countIndex, queueIndex))
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setUsePendingWriteQueue(List.of(queueIndex)))
                .build()) {
            indexer.buildIndex(false);
        }
        assertThat(indexState(countIndex)).isEqualTo(IndexState.WRITE_ONLY);
        assertThat(indexState(queueIndex)).isEqualTo(IndexState.WRITE_ONLY_WITH_QUEUE);
        try (FDBRecordContext context = openContext()) {
            saveSimple(0, 777);
            saveSimple(9, 999);
            context.commit();
        }
        try (OnlineIndexer indexer = newIndexerBuilder(List.of(countIndex, queueIndex)).build()) {
            indexer.buildIndex();
        }
        assertQueuedUpdateIsInReadableIndex();
        assertThat(primaryKeysForValue(queueIndex, 999)).containsExactly(9L);
        assertThat(indexState(countIndex)).isEqualTo(IndexState.READABLE);
        assertThat(countIndexValue()).isEqualTo(6L);
    }
}
