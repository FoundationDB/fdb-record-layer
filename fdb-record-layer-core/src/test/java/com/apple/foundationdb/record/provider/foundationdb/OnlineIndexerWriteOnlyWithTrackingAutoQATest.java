/*
 * OnlineIndexerWriteOnlyWithTrackingAutoQATest.java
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

import com.apple.foundationdb.record.FunctionNames;
import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.IndexState;
import com.apple.foundationdb.record.IsolationLevel;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexAggregateFunction;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.provider.foundationdb.indexes.ValueIndexMaintainerWithQueue;
import com.apple.foundationdb.tuple.Tuple;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Additional tests for building indexes in the {@link IndexState#WRITE_ONLY_WITH_TRACKING} state.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexerWriteOnlyWithTrackingAutoQATest extends OnlineIndexerTest {

    private final Index sumIndex = new Index("simple$sum_tracking", field("num_value_2").ungrouped(), IndexTypes.SUM);
    private final Index valueIndex = new Index("simple$value_queue_tracking", field("num_value_2"), ValueIndexMaintainerWithQueue.Factory.INDEX_TYPE);

    private static final String UNIQUE_SOURCE_INDEX = "MySimpleRecord$num_value_unique";

    private final Map<Integer, Integer> expectedNumValue2 = new TreeMap<>();

    private void populateEvenRecords(final int numRecords) {
        openSimpleMetaData();
        try (FDBRecordContext context = openContext()) {
            for (int i = 0; i < numRecords; i++) {
                save(2 * i, 2 * i * 19);
            }
            context.commit();
        }
    }

    private void save(final int recNo, final int numValue2) {
        recordStore.saveRecord(TestRecords1Proto.MySimpleRecord.newBuilder()
                .setRecNo(recNo)
                .setNumValue2(numValue2)
                .setNumValueUnique(recNo * 1139)
                .build());
        expectedNumValue2.put(recNo, numValue2);
    }

    private void delete(final int recNo) {
        recordStore.deleteRecord(Tuple.from(recNo));
        expectedNumValue2.remove(recNo);
    }

    private void inTransaction(@Nonnull final Runnable runnable) {
        try (FDBRecordContext context = openContext()) {
            runnable.run();
            context.commit();
        }
    }

    private void userWrites() {
        inTransaction(() -> {
            save(1, 19);
            save(41, 777);
        });
        inTransaction(() -> save(4, 111));
        inTransaction(() -> save(30, 222));
        inTransaction(() -> save(41, 333));
        inTransaction(() -> delete(6));
        inTransaction(() -> delete(32));
        inTransaction(() -> delete(1));
    }

    private OnlineIndexer.Builder trackingIndexerBuilder(@Nonnull final Index index) {
        return newIndexerBuilder(List.of(index))
                .setLimit(5)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setUseWriteOnlyWithTracking(List.of(index))
                        .build());
    }

    private long sum(@Nonnull final Index index) {
        final IndexAggregateFunction aggregateFunction = new IndexAggregateFunction(FunctionNames.SUM, index.getRootExpression(), index.getName());
        try (FDBRecordContext context = openContext()) {
            final long value = recordStore.evaluateAggregateFunction(List.of("MySimpleRecord"), aggregateFunction,
                    TupleRange.ALL, IsolationLevel.SNAPSHOT).join().getLong(0);
            context.commit();
            return value;
        }
    }

    private long expectedSum() {
        return expectedNumValue2.values().stream().mapToLong(Integer::longValue).sum();
    }

    @Nonnull
    private List<Tuple> valueIndexEntries(@Nonnull final Index index) {
        try (FDBRecordContext context = openContext()) {
            final List<Tuple> entries = recordStore.scanIndex(index, IndexScanType.BY_VALUE, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                    .map(IndexEntry::getKey)
                    .asList().join();
            context.commit();
            return entries;
        }
    }

    @Test
    void markWriteOnlyWithTrackingFromWriteOnlyWithQueueKeepsQueuedUpdates() {
        // BUG AQA-51: markIndexWriteOnly(WRITE_ONLY_WITH_TRACKING) accepts a WRITE_ONLY_WITH_QUEUE index without
        // draining or refusing; the indexer then skips the queue (cacheQueuedIndexes only sees WRITE_ONLY_WITH_QUEUE)
        // and eraseAllIndexingDataButTheLockAndRangeSet clears it at readable time, so queued updates are lost. Spec:
        // IndexState.WRITE_ONLY_WITH_QUEUE javadoc (IndexState.java:67-72).
        // A queued user update must not be lost when a write-only-with-queue index is switched to write-only-with-tracking
        populateEvenRecords(10);
        openSimpleMetaData(allIndexesHook(List.of(valueIndex)));
        disableAll(List.of(valueIndex));
        try (OnlineIndexer indexer = newIndexerBuilder(List.of(valueIndex)).build()) {
            indexer.buildIndex(true);
        }
        assertReadable(valueIndex);

        // fully built: the range set covers everything, the update of record 4 is queued
        inTransaction(() -> recordStore.markIndexWriteOnly(valueIndex, IndexState.WRITE_ONLY_WITH_QUEUE).join());
        inTransaction(() -> save(4, 111));

        boolean switched;
        try (FDBRecordContext context = openContext()) {
            try {
                recordStore.markIndexWriteOnly(valueIndex, IndexState.WRITE_ONLY_WITH_TRACKING).join();
                switched = true;
            } catch (RuntimeException e) {
                switched = false;
            }
            if (switched) {
                context.commit();
            }
        }
        if (switched) {
            try (OnlineIndexer indexer = trackingIndexerBuilder(valueIndex).build()) {
                indexer.buildIndex(true);
            }
        } else {
            // refused: the queue is drained by the queue-aware indexer
            try (OnlineIndexer indexer = newIndexerBuilder(List.of(valueIndex)).build()) {
                indexer.buildIndex(true);
            }
        }
        assertReadable(valueIndex);
        assertThat(valueIndexEntries(valueIndex))
                .contains(Tuple.from(111, 4))
                .doesNotContain(Tuple.from(4 * 19, 4));
    }

    @Test
    void markWriteOnlyWithTrackingAfterPartialPlainWriteOnlyBuildContinuesCorrectly() {
        // A plain write-only build is interrupted, switched to write-only-with-tracking (allowed without clearing), and continued
        populateEvenRecords(21);
        openSimpleMetaData(allIndexesHook(List.of(sumIndex)));
        disableAll(List.of(sumIndex));

        final AtomicBoolean interrupted = new AtomicBoolean(false);
        try (OnlineIndexer indexer = newIndexerBuilder(List.of(sumIndex)).setLimit(5)
                .setConfigLoader(old -> {
                    if (interrupted.getAndSet(true)) {
                        throw new IllegalStateException("interrupted indexer");
                    }
                    return old;
                }).build()) {
            assertThatThrownBy(() -> indexer.buildIndex(true)).isInstanceOf(Exception.class);
        }
        inTransaction(() -> assertThat(recordStore.getIndexState(sumIndex).isWriteOnlyNoQueue()).isTrue());
        inTransaction(() -> assertThat(recordStore.markIndexWriteOnly(sumIndex, IndexState.WRITE_ONLY_WITH_TRACKING).join()).isTrue());

        userWrites();

        try (OnlineIndexer indexer = trackingIndexerBuilder(sumIndex).build()) {
            indexer.buildIndex(true);
        }
        assertReadable(sumIndex);
        assertThat(sum(sumIndex)).isEqualTo(expectedSum());
    }

    @Test
    void markWriteOnlyWithTrackingFromReadableKeepsIndexBuilt() {
        // Marking a readable index write-only-with-tracking keeps it fully built: user io maintains it exactly
        populateEvenRecords(21);
        openSimpleMetaData(allIndexesHook(List.of(sumIndex)));
        disableAll(List.of(sumIndex));
        try (OnlineIndexer indexer = trackingIndexerBuilder(sumIndex).build()) {
            indexer.buildIndex(true);
        }
        assertReadable(sumIndex);
        assertThat(sum(sumIndex)).isEqualTo(expectedSum());

        inTransaction(() -> assertThat(recordStore.markIndexWriteOnly(sumIndex, IndexState.WRITE_ONLY_WITH_TRACKING).join()).isTrue());
        userWrites();

        try (OnlineIndexer indexer = trackingIndexerBuilder(sumIndex).build()) {
            indexer.buildIndex(true);
        }
        assertReadable(sumIndex);
        assertThat(sum(sumIndex)).isEqualTo(expectedSum());
    }

    @Test
    void userWritesBeforeByIndexBuildStartsAreSkippedByTheIndexer() {
        // User io before any stamp exists uses the by-records rules; a later by-index build must still be exact
        populateEvenRecords(21);
        openSimpleMetaData(allIndexesHook(List.of(sumIndex)));
        disableAll(List.of(sumIndex));
        inTransaction(() -> recordStore.markIndexWriteOnly(sumIndex, IndexState.WRITE_ONLY_WITH_TRACKING).join());

        userWrites();

        try (OnlineIndexer indexer = newIndexerBuilder(List.of(sumIndex))
                .setLimit(5)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setUseWriteOnlyWithTracking(List.of(sumIndex))
                        .setSourceIndex(UNIQUE_SOURCE_INDEX)
                        .forbidRecordScan()
                        .build())
                .build()) {
            indexer.buildIndex(true);
        }
        assertReadable(sumIndex);
        assertThat(sum(sumIndex)).isEqualTo(expectedSum());
    }
}
