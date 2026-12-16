/*
 * OnlineIndexerPendingWriteQueueAutoQATest.java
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

import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.FDBRecordStoreProperties;
import com.apple.foundationdb.record.IndexBuildProto;
import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.IndexState;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.provider.foundationdb.indexes.ValueIndexMaintainerWithQueue;
import com.apple.foundationdb.record.provider.foundationdb.properties.RecordLayerPropertyStorage;
import com.apple.foundationdb.record.provider.foundationdb.queue.PendingWritesQueue;
import com.apple.foundationdb.record.provider.foundationdb.queue.PendingWritesQueueEntry;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.TupleHelpers;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for building an index with a pending writes queue.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexerPendingWriteQueueAutoQATest extends OnlineIndexerTest {

    private final Index myIndex = new Index("simple$num_value_2_queue", field("num_value_2"), ValueIndexMaintainerWithQueue.Factory.INDEX_TYPE);

    @Test
    void getQueueCursorWithSkipSkipsLeadingEntries() {
        // BUG AQA-30: PendingWritesQueue.getQueueCursor clears skip on the inner cursor and never applies it again.
        // Spec: getQueueCursor comment "the caller's row/time/byte/skip limits are honored at the entry level".
        // The queue cursor must honor the skip of the given scan properties at the entry level.
        enqueueRecords(List.of(1, 3, 5, 7, 9));
        final ScanProperties skipTwo = new ScanProperties(ExecuteProperties.newBuilder().setSkip(2).build());
        assertThat(queuedRecNos(skipTwo)).containsExactly(5L, 7L, 9L);
    }

    @Test
    void getQueueCursorWithRowLimitAndContinuationReturnsEveryEntryOnce() {
        // Reading the queue two entries at a time with continuations must return each entry exactly once, in order.
        enqueueRecords(List.of(1, 3, 5, 7, 9));
        final List<Long> seen = new ArrayList<>();
        byte[] continuation = null;
        int pages = 0;
        do {
            try (FDBRecordContext context = openContext()) {
                final PendingWritesQueue<IndexBuildProto.PendingWritesQueueEntry> queue =
                        IndexingPendingWriteQueue.getIndexingQueue(recordStore, myIndex);
                final ScanProperties limitTwo = ScanProperties.FORWARD_SCAN.with(props -> props.setReturnedRowLimit(2));
                final List<RecordCursorResult<PendingWritesQueueEntry<IndexBuildProto.PendingWritesQueueEntry>>> results = new ArrayList<>();
                RecordCursorResult<PendingWritesQueueEntry<IndexBuildProto.PendingWritesQueueEntry>> result;
                final var cursor = queue.getQueueCursor(context, limitTwo, continuation);
                do {
                    result = cursor.getNext();
                    if (result.hasNext()) {
                        results.add(result);
                    }
                } while (result.hasNext());
                assertThat(results).hasSizeLessThanOrEqualTo(2);
                for (var r : results) {
                    seen.add(recNoOf(r.get()));
                }
                continuation = result.getContinuation().isEnd() ? null : result.getContinuation().toBytes();
                context.commit();
            }
            pages++;
        } while (continuation != null && pages < 10);
        assertThat(seen).containsExactly(1L, 3L, 5L, 7L, 9L);
    }

    @Test
    void drainReplaysQueuedOperationsInOrderForSameRecord() throws Exception {
        // Several queued operations on the same record must replay in commit order: the final index reflects the last one.
        final int numInitialRecords = 20; // records 0, 2, ..., 38
        populateEvenRecords(numInitialRecords);
        openSimpleMetaData(allIndexesHook(List.of(myIndex)));
        disableAll(List.of(myIndex));

        buildIndexPausingOnceForWrites(
                newIndexerBuilder(myIndex)
                        .setLimit(10)
                        .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                                .setUsePendingWriteQueue(List.of(myIndex))
                                .build()),
                () -> {
                    // Built range (first pass): 4, 6, 8. Not yet built: 30, 32, 34.
                    runInStore(store -> {
                        assertThat(store.getIndexState(myIndex).isWriteOnlyWithQueue()).isTrue();
                        assertThat(store.getIndexMaintainer(myIndex).addedRangeWithKey(Tuple.from(4)).join()).isTrue();
                        // Update followed by a delete in separate transactions.
                        saveSimpleRecord(store, 4, 1_004);
                        saveSimpleRecord(store, 30, 1_030);
                    });
                    runInStore(store -> {
                        store.deleteRecord(Tuple.from(4));
                        store.deleteRecord(Tuple.from(30));
                    });
                    // Two updates within one transaction.
                    runInStore(store -> {
                        saveSimpleRecord(store, 6, 2_006);
                        saveSimpleRecord(store, 6, 3_006);
                        saveSimpleRecord(store, 32, 2_032);
                        saveSimpleRecord(store, 32, 3_032);
                    });
                    // Delete then re-insert within one transaction, followed by another update.
                    runInStore(store -> {
                        store.deleteRecord(Tuple.from(8));
                        saveSimpleRecord(store, 8, 4_008);
                        store.deleteRecord(Tuple.from(34));
                        saveSimpleRecord(store, 34, 4_034);
                    });
                    runInStore(store -> {
                        saveSimpleRecord(store, 8, 5_008);
                        saveSimpleRecord(store, 34, 5_034);
                    });
                });

        assertReadable(myIndex);
        final Map<Long, Long> expected = new TreeMap<>();
        for (int i = 0; i < numInitialRecords; i++) {
            expected.put((long)(2 * i), (long)(2 * i * 19));
        }
        expected.remove(4L);
        expected.remove(30L);
        expected.put(6L, 3_006L);
        expected.put(32L, 3_032L);
        expected.put(8L, 5_008L);
        expected.put(34L, 5_034L);
        assertThat(indexContents(myIndex)).isEqualTo(expected);
        scrubAndValidate(List.of(myIndex));
    }

    @Test
    void drainAppliesAndClearsSplitQueueEntries() throws Exception {
        // Queue entries larger than one FDB value are split; the drain must apply them and clear every split key.
        final FDBRecordStoreTestBase.RecordMetaDataHook hook = metaDataBuilder -> {
            allIndexesHook(List.of(myIndex)).apply(metaDataBuilder);
            metaDataBuilder.setSplitLongRecords(true);
        };
        openSimpleMetaData(hook);
        try (FDBRecordContext context = openContext()) {
            for (int i = 0; i < 20; i++) {
                saveSimpleRecord(recordStore, 2 * i, 2 * i * 19);
            }
            context.commit();
        }
        disableAll(List.of(myIndex));

        final FDBStoreTimer writeTimer = new FDBStoreTimer();
        buildIndexPausingOnceForWrites(
                newIndexerBuilder(myIndex)
                        .setLimit(10)
                        .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                                .setUsePendingWriteQueue(List.of(myIndex))
                                .build()),
                () -> {
                    try (FDBRecordContext context = fdb.openContext(null, writeTimer)) {
                        final FDBRecordStore store = createStoreBuilder().setContext(context)
                                .createOrOpen(FDBRecordStoreBase.StoreExistenceCheck.NONE);
                        store.saveRecord(largeRecord(4, 7_004));
                        store.saveRecord(largeRecord(31, 7_031));
                        context.commit();
                    }
                });

        assertThat(writeTimer.getCount(FDBStoreTimer.Counts.PENDING_WRITES_QUEUE_WRITE)).isEqualTo(2);
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(myIndex)).isEqualTo(IndexState.READABLE);
            final PendingWritesQueue<IndexBuildProto.PendingWritesQueueEntry> queue =
                    IndexingPendingWriteQueue.getIndexingQueue(recordStore, myIndex);
            assertThat(queue.isQueueEmpty(context).join()).isTrue();
            assertThat(queue.getQueueSizeNoConflict(context).join()).isNull();
            context.commit();
        }
        final Map<Long, Long> contents = indexContents(myIndex);
        assertThat(contents).hasSize(21);
        assertThat(contents).containsEntry(4L, 7_004L).containsEntry(31L, 7_031L);
    }

    @Test
    void getQueueCursorReverseScanReturnsSplitEntriesInReverseOrder() {
        // A reverse scan of a queue whose entries are split must return every entry once, newest first.
        enqueueLargeRecords(List.of(1, 3, 5));
        assertThat(queuedRecNos(ScanProperties.REVERSE_SCAN)).containsExactly(5L, 3L, 1L);
    }

    @Test
    void getQueueCursorWithByteLimitAndContinuationReturnsEverySplitEntryOnce() {
        // Paging through split queue entries with a tiny byte limit must stop at entry boundaries and resume correctly.
        enqueueLargeRecords(List.of(1, 3, 5, 7));
        final ScanProperties byteLimit = new ScanProperties(ExecuteProperties.newBuilder().setScannedBytesLimit(1).build());
        final List<Long> seen = new ArrayList<>();
        byte[] continuation = null;
        int pages = 0;
        do {
            try (FDBRecordContext context = openContext()) {
                final var cursor = IndexingPendingWriteQueue.getIndexingQueue(recordStore, myIndex)
                        .getQueueCursor(context, byteLimit, continuation);
                RecordCursorResult<PendingWritesQueueEntry<IndexBuildProto.PendingWritesQueueEntry>> result;
                do {
                    result = cursor.getNext();
                    if (result.hasNext()) {
                        seen.add(recNoOf(result.get()));
                    }
                } while (result.hasNext());
                continuation = result.getContinuation().isEnd() ? null : result.getContinuation().toBytes();
                context.commit();
            }
            pages++;
        } while (continuation != null && pages < 20);
        assertThat(seen).containsExactly(1L, 3L, 5L, 7L);
    }

    @Test
    void getQueueCursorOrdersEntriesByIncarnationFirst() {
        // Entries enqueued after the store's incarnation is increased must sort after the older incarnation's entries.
        enqueueRecords(List.of(5));
        try (FDBRecordContext context = openContext()) {
            recordStore.updateIncarnation(current -> current + 1).join();
            context.commit();
        }
        try (FDBRecordContext context = openContext()) {
            saveSimpleRecord(recordStore, 3, 3 * 19);
            context.commit();
        }
        assertThat(queuedRecNos(ScanProperties.FORWARD_SCAN)).containsExactly(5L, 3L);
    }

    @Test
    void queueOverflowDisablingIndexDuringBuildDoesNotLeaveStaleReadableIndex() throws Exception {
        // If a write overflows the queue mid-build and disables the index, the build must not end with a READABLE
        // index that misses that write.
        final int numInitialRecords = 20; // records 0, 2, ..., 38
        populateEvenRecords(numInitialRecords);
        openSimpleMetaData(allIndexesHook(List.of(myIndex)));
        disableAll(List.of(myIndex));

        final Throwable buildFailure = buildIndexPausingOnceForWritesGetFailure(
                newIndexerBuilder(myIndex)
                        .setLimit(10)
                        .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                                .setUsePendingWriteQueue(List.of(myIndex))
                                .build()),
                () -> {
                    // Record 4 is in the range built by the first pass. This write fills the queue (size 1).
                    runInStore(store -> saveSimpleRecord(store, 4, 1_004));
                    // This write overflows the queue (max 1), so the index is disabled instead of enqueueing it.
                    try (FDBRecordContext context = openContextWithDisableOnQueueFull(1)) {
                        final FDBRecordStore store = createStoreBuilder().setContext(context)
                                .createOrOpen(FDBRecordStoreBase.StoreExistenceCheck.NONE);
                        saveSimpleRecord(store, 6, 1_006);
                        context.commit();
                    }
                    runInStore(store -> assertThat(store.getIndexState(myIndex)).isEqualTo(IndexState.DISABLED));
                });

        try (FDBRecordContext context = openContext()) {
            final IndexState state = recordStore.getIndexState(myIndex);
            context.commit();
            if (state == IndexState.READABLE) {
                // The build ended READABLE (with or without a failure): its contents must then be correct.
                final Map<Long, Long> expected = new TreeMap<>();
                for (int i = 0; i < numInitialRecords; i++) {
                    expected.put((long)(2 * i), (long)(2 * i * 19));
                }
                expected.put(4L, 1_004L);
                expected.put(6L, 1_006L);
                assertThat(indexContents(myIndex)).as("build failure: %s", buildFailure).isEqualTo(expected);
            }
        }
    }

    @Nonnull
    private FDBRecordContext openContextWithDisableOnQueueFull(final int maxQueueSize) {
        return fdb.openContext(FDBRecordContextConfig.newBuilder()
                .setRecordContextProperties(RecordLayerPropertyStorage.newBuilder()
                        .addProp(FDBRecordStoreProperties.DISABLE_INDEX_ON_PENDING_WRITE_QUEUE_OVERFLOW, true)
                        .addProp(FDBRecordStoreProperties.MAX_PENDING_WRITE_QUEUE_SIZE, maxQueueSize)
                        .build())
                .build());
    }

    private void enqueueLargeRecords(@Nonnull final List<Integer> recNos) {
        final FDBRecordStoreTestBase.RecordMetaDataHook hook = metaDataBuilder -> {
            allIndexesHook(List.of(myIndex)).apply(metaDataBuilder);
            metaDataBuilder.setSplitLongRecords(true);
        };
        openSimpleMetaData(hook);
        disableAll(List.of(myIndex));
        try (FDBRecordContext context = openContext()) {
            recordStore.markIndexWriteOnly(myIndex, IndexState.WRITE_ONLY_WITH_QUEUE).join();
            context.commit();
        }
        for (int recNo : recNos) {
            try (FDBRecordContext context = openContext()) {
                recordStore.saveRecord(largeRecord(recNo, recNo * 19));
                context.commit();
            }
        }
    }

    @Nonnull
    private static TestRecords1Proto.MySimpleRecord largeRecord(final int recNo, final int numValue2) {
        final TestRecords1Proto.MySimpleRecord.Builder builder = TestRecords1Proto.MySimpleRecord.newBuilder()
                .setRecNo(recNo)
                .setNumValue2(numValue2)
                .setNumValueUnique(recNo * 1139);
        for (int i = 0; i < 70_000; i++) {
            builder.addRepeater(1);
        }
        return builder.build();
    }

    private void enqueueRecords(@Nonnull final List<Integer> recNos) {
        openSimpleMetaData(allIndexesHook(List.of(myIndex)));
        disableAll(List.of(myIndex));
        try (FDBRecordContext context = openContext()) {
            recordStore.markIndexWriteOnly(myIndex, IndexState.WRITE_ONLY_WITH_QUEUE).join();
            context.commit();
        }
        // Each record is saved in its own transaction so the queue entries have distinct commit versions.
        for (int recNo : recNos) {
            try (FDBRecordContext context = openContext()) {
                saveSimpleRecord(recordStore, recNo, recNo * 19);
                context.commit();
            }
        }
    }

    @Nonnull
    private List<Long> queuedRecNos(@Nonnull final ScanProperties scanProperties) {
        try (FDBRecordContext context = openContext()) {
            final List<Long> recNos = IndexingPendingWriteQueue.getIndexingQueue(recordStore, myIndex)
                    .getQueueCursor(context, scanProperties, null)
                    .map(this::recNoOf)
                    .asList().join();
            context.commit();
            return recNos;
        }
    }

    private long recNoOf(@Nonnull final PendingWritesQueueEntry<IndexBuildProto.PendingWritesQueueEntry> entry) {
        final IndexBuildProto.OldAndNewRecords records;
        try {
            records = entry.getPayload().getData().unpack(IndexBuildProto.OldAndNewRecords.class);
        } catch (InvalidProtocolBufferException e) {
            throw new RecordCoreException("failed to parse pending write queue entry data", e);
        }
        final Message rec = recordStore.getSerializer().deserialize(recordStore.getRecordMetaData(),
                TupleHelpers.EMPTY, records.getNewRecord().toByteArray(), recordStore.getTimer());
        return (Long)rec.getField(rec.getDescriptorForType().findFieldByName("rec_no"));
    }

    private void runInStore(@Nonnull final Consumer<FDBRecordStore> action) {
        try (FDBRecordContext context = fdb.openContext()) {
            final FDBRecordStore store = createStoreBuilder().setContext(context)
                    .createOrOpen(FDBRecordStoreBase.StoreExistenceCheck.NONE);
            action.accept(store);
            context.commit();
        }
    }

    @Nonnull
    private Map<Long, Long> indexContents(@Nonnull final Index index) {
        try (FDBRecordContext context = openContext()) {
            final Map<Long, Long> contents = new TreeMap<>();
            recordStore.scanIndex(index, IndexScanType.BY_VALUE, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                    .forEach(entry -> {
                        final Long previous = contents.put(entry.getKey().getLong(1), entry.getKey().getLong(0));
                        assertThat(previous).as("duplicate index entry for record %s", entry.getKey().getLong(1)).isNull();
                    }).join();
            context.commit();
            return contents;
        }
    }

    private void populateEvenRecords(final int numRecords) {
        openSimpleMetaData();
        try (FDBRecordContext context = openContext()) {
            for (int i = 0; i < numRecords; i++) {
                final int recNo = 2 * i;
                saveSimpleRecord(recordStore, recNo, recNo * 19);
            }
            context.commit();
        }
    }

    private void saveSimpleRecord(@Nonnull final FDBRecordStore store, final int recNo, final int numValue2) {
        store.saveRecord(TestRecords1Proto.MySimpleRecord.newBuilder()
                .setRecNo(recNo)
                .setNumValue2(numValue2)
                .setNumValueUnique(recNo * 1139)
                .build());
    }

    private void buildIndexPausingOnceForWrites(@Nonnull final OnlineIndexer.Builder indexerBuilder,
                                                @Nonnull final Runnable whilePaused) throws InterruptedException {
        assertThat(buildIndexPausingOnceForWritesGetFailure(indexerBuilder, whilePaused)).as("the build failed").isNull();
    }

    @Nullable
    private Throwable buildIndexPausingOnceForWritesGetFailure(@Nonnull final OnlineIndexer.Builder indexerBuilder,
                                                               @Nonnull final Runnable whilePaused) throws InterruptedException {
        final Semaphore pauseSemaphore = new Semaphore(1);
        final Semaphore startBuildingSemaphore = new Semaphore(1);
        pauseSemaphore.acquire();
        startBuildingSemaphore.acquire();
        final AtomicBoolean passed = new AtomicBoolean(false);
        final AtomicReference<Throwable> buildFailure = new AtomicReference<>();

        final Thread indexerThread = new Thread(() -> {
            try (OnlineIndexer indexer = indexerBuilder
                    .setConfigLoader(old -> pauseAfterOnePass(old, passed, startBuildingSemaphore, pauseSemaphore))
                    .build()) {
                indexer.buildIndex(true);
            } catch (Throwable t) {
                buildFailure.set(t);
            }
        });
        indexerThread.start();
        startBuildingSemaphore.acquire();
        startBuildingSemaphore.release();

        @Nullable Throwable writeFailure = null;
        try {
            whilePaused.run();
        } catch (Throwable t) {
            writeFailure = t;
        }

        pauseSemaphore.release();
        indexerThread.join();
        assertThat(writeFailure).as("the concurrent writes failed").isNull();
        return buildFailure.get();
    }
}
