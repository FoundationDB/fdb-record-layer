/*
 * OnlineIndexerMultiTargetAutoQATest.java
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

import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexOptions;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.expressions.EmptyKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.GroupingKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.synchronizedsession.SynchronizedSessionLockedException;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.apple.foundationdb.record.metadata.Key.Expressions.concat;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static com.apple.foundationdb.record.metadata.Key.Expressions.recordType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Additional tests for building multi target indexes with {@link OnlineIndexer}.
 */
@Tag(Tags.Slow)
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexerMultiTargetAutoQATest extends OnlineIndexerTest {
    private static final String CRASH_MESSAGE = "Intentionally crash during test";

    @Nonnull
    private static List<Index> fourIndexes() {
        List<Index> indexes = new ArrayList<>();
        indexes.add(new Index("indexD", new GroupingKeyExpression(EmptyKeyExpression.EMPTY, 0), IndexTypes.COUNT));
        indexes.add(new Index("indexA", field("num_value_2"), EmptyKeyExpression.EMPTY, IndexTypes.VALUE, IndexOptions.UNIQUE_OPTIONS));
        indexes.add(new Index("indexB", field("num_value_3_indexed"), IndexTypes.VALUE));
        indexes.add(new Index("indexC", field("num_value_unique"), EmptyKeyExpression.EMPTY, IndexTypes.VALUE, IndexOptions.UNIQUE_OPTIONS));
        return indexes;
    }

    private void buildAndCrash(@Nonnull OnlineIndexer.Builder builder, int chunkSize, int count) {
        final AtomicLong counter = new AtomicLong(0);
        try (OnlineIndexer indexBuilder = builder
                .setLimit(chunkSize)
                .setConfigLoader(old -> {
                    if (counter.incrementAndGet() > count) {
                        throw new RecordCoreException(CRASH_MESSAGE);
                    }
                    return old;
                })
                .build()) {
            assertThatThrownBy(indexBuilder::buildIndex).isInstanceOf(RecordCoreException.class);
        }
    }

    private long readCount(@Nonnull Index countIndex) {
        try (FDBRecordContext context = openContext()) {
            final List<IndexEntry> entries = recordStore.scanIndex(countIndex, IndexScanType.BY_GROUP, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                    .asList().join();
            context.commit();
            return entries.isEmpty() ? 0L : entries.get(0).getValue().getLong(0);
        }
    }

    private long countRecords(@Nonnull String recordTypeName) {
        try (FDBRecordContext context = openContext()) {
            final long count = recordStore.scanRecords(null, ScanProperties.FORWARD_SCAN)
                    .filter(rec -> rec.getRecordType().getName().equals(recordTypeName))
                    .getCount().join();
            context.commit();
            return count;
        }
    }

    @Nonnull
    private Thread startPausedBuild(@Nonnull List<Index> indexes, @Nonnull Semaphore startBuildingSemaphore,
                                    @Nonnull Semaphore pauseSemaphore, @Nonnull AtomicReference<Throwable> failure) {
        final AtomicBoolean passed = new AtomicBoolean(false);
        Thread thread = new Thread(() -> {
            try (OnlineIndexer indexBuilder = newIndexerBuilder(indexes)
                    .setLeaseLengthMillis(TimeUnit.SECONDS.toMillis(20))
                    .setLimit(4)
                    .setConfigLoader(old -> pauseAfterOnePass(old, passed, startBuildingSemaphore, pauseSemaphore))
                    .build()) {
                indexBuilder.buildIndex();
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        thread.start();
        return thread;
    }

    @Nonnull
    private static FDBRecordStoreTestBase.RecordMetaDataHook typedHook(@Nonnull List<Index> simpleIndexes, @Nonnull List<Index> otherIndexes) {
        return metaDataBuilder -> {
            final KeyExpression pkey = concat(recordType(), field("rec_no"));
            metaDataBuilder.getRecordType("MySimpleRecord").setPrimaryKey(pkey);
            metaDataBuilder.getRecordType("MyOtherRecord").setPrimaryKey(pkey);
            for (Index index : simpleIndexes) {
                metaDataBuilder.addIndex("MySimpleRecord", index);
            }
            for (Index index : otherIndexes) {
                metaDataBuilder.addIndex("MyOtherRecord", index);
            }
        };
    }

    private void saveTypedRecords(long from, long to) {
        try (FDBRecordContext context = openContext()) {
            for (long val = from; val < to; val++) {
                recordStore.saveRecord(TestRecords1Proto.MySimpleRecord.newBuilder()
                        .setRecNo(val)
                        .setNumValueUnique((int)val * 1139)
                        .build());
                recordStore.saveRecord(TestRecords1Proto.MyOtherRecord.newBuilder()
                        .setRecNo(val)
                        .setNumValue2((int)val)
                        .build());
            }
            context.commit();
        }
    }

    @Test
    void rebuildRequestOfActiveMultiTargetSessionIsLocked() throws InterruptedException {
        // BUG AQA-53: a REBUILD (ifWriteOnly=REBUILD) runs clearAndMarkIndexWriteOnly, which erases the heartbeat
        // subspace before checkAndUpdateHeartbeat runs in the same transaction, so the active exclusive session is
        // not detected and then fails. Spec: IndexingHeartbeat class javadoc ("detecting an existing active heartbeat
        // will help preventing concurrent, conflicting, indexing attempts").
        // A REBUILD request for the targets of an active (exclusive) multi target session must be rejected by its heartbeat,
        // like the takeover in OnlineIndexerMultiTargetTest#testForbidConversionOfActiveMultiTarget
        final List<Index> indexes = fourIndexes();
        populateData(59);
        openSimpleMetaData(allIndexesHook(indexes));
        disableAll(indexes);

        Semaphore pauseSemaphore = new Semaphore(1);
        Semaphore startBuildingSemaphore = new Semaphore(1);
        pauseSemaphore.acquire();
        startBuildingSemaphore.acquire();
        final AtomicReference<Throwable> firstSessionFailure = new AtomicReference<>();
        Thread t1 = startPausedBuild(indexes, startBuildingSemaphore, pauseSemaphore, firstSessionFailure);
        startBuildingSemaphore.acquire();
        startBuildingSemaphore.release();

        final AtomicReference<Throwable> rebuildFailure = new AtomicReference<>();
        try (OnlineIndexer indexBuilder = newIndexerBuilder(indexes)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setIfWriteOnly(OnlineIndexer.IndexingPolicy.DesiredAction.REBUILD))
                .build()) {
            indexBuilder.buildIndex();
        } catch (Throwable t) {
            rebuildFailure.set(t);
        } finally {
            pauseSemaphore.release();
            t1.join();
        }
        assertThat(rebuildFailure.get())
                .as("rebuild while the first session is active (first session failure: %s)", firstSessionFailure.get())
                .isInstanceOf(SynchronizedSessionLockedException.class);
        assertThat(firstSessionFailure.get()).isNull();
        assertReadable(indexes);
        assertThat(readCount(indexes.get(0))).isEqualTo(59L);
    }

    @Test
    void mismatchRebuildOfOneTargetOfActiveMultiTargetSessionIsLocked() throws InterruptedException {
        // BUG AQA-53: same as above, for ifMismatchPrevious=REBUILD on one target of the active session. Spec:
        // IndexingHeartbeat class javadoc.
        // A single target build with ifMismatchPrevious=REBUILD on one target of an active multi target session must be
        // rejected by the active session's heartbeat, just like a MULTI_TARGET_TO_SINGLE takeover is
        final List<Index> indexes = fourIndexes();
        populateData(59);
        openSimpleMetaData(allIndexesHook(indexes));
        disableAll(indexes);

        Semaphore pauseSemaphore = new Semaphore(1);
        Semaphore startBuildingSemaphore = new Semaphore(1);
        pauseSemaphore.acquire();
        startBuildingSemaphore.acquire();
        final AtomicReference<Throwable> firstSessionFailure = new AtomicReference<>();
        Thread t1 = startPausedBuild(indexes, startBuildingSemaphore, pauseSemaphore, firstSessionFailure);
        startBuildingSemaphore.acquire();
        startBuildingSemaphore.release();

        final AtomicReference<Throwable> rebuildFailure = new AtomicReference<>();
        try (OnlineIndexer indexBuilder = newIndexerBuilder(indexes.get(0))
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder()
                        .setIfMismatchPrevious(OnlineIndexer.IndexingPolicy.DesiredAction.REBUILD))
                .build()) {
            indexBuilder.buildIndex();
        } catch (Throwable t) {
            rebuildFailure.set(t);
        } finally {
            pauseSemaphore.release();
            t1.join();
        }
        assertThat(rebuildFailure.get())
                .as("rebuild while the multi target session is active (first session failure: %s)", firstSessionFailure.get())
                .isInstanceOf(SynchronizedSessionLockedException.class);
        assertThat(firstSessionFailure.get()).isNull();
        assertReadable(indexes);
        assertThat(readCount(indexes.get(0))).isEqualTo(59L);
    }

    @Test
    void multiTargetTypedRecordsReverseCrashThenForwardWithUpdates() {
        // Targets on two record types with typed primary keys: crash a reverse build, change records of both types
        // (inside and outside the built ranges), then finish forward. COUNT indexes must be exact
        final Index simpleCount = new Index("simpleCount", new GroupingKeyExpression(EmptyKeyExpression.EMPTY, 0), IndexTypes.COUNT);
        final Index simpleValue = new Index("simpleValue", field("num_value_unique"), EmptyKeyExpression.EMPTY, IndexTypes.VALUE, IndexOptions.UNIQUE_OPTIONS);
        final Index otherCount = new Index("otherCount", new GroupingKeyExpression(EmptyKeyExpression.EMPTY, 0), IndexTypes.COUNT);
        final Index otherValue = new Index("otherValue", field("num_value_2"), IndexTypes.VALUE);
        final List<Index> simpleIndexes = List.of(simpleCount, simpleValue);
        final List<Index> otherIndexes = List.of(otherCount, otherValue);
        final List<Index> all = List.of(simpleCount, simpleValue, otherCount, otherValue);
        final FDBRecordStoreTestBase.RecordMetaDataHook hook = typedHook(simpleIndexes, otherIndexes);
        openSimpleMetaData(hook);
        saveTypedRecords(0, 50);
        disableAll(all);

        buildAndCrash(newIndexerBuilder(all)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder().setReverseScanOrder(true)), 7, 5);

        // Modify records at both ends and in the middle, for both types
        try (FDBRecordContext context = openContext()) {
            for (long val : new long[] {0, 1, 25, 48, 49}) {
                recordStore.deleteRecord(Tuple.from(recordStore.getRecordMetaData().getRecordType("MySimpleRecord").getRecordTypeKey(), val));
                recordStore.deleteRecord(Tuple.from(recordStore.getRecordMetaData().getRecordType("MyOtherRecord").getRecordTypeKey(), val));
            }
            context.commit();
        }
        saveTypedRecords(100, 110);
        saveTypedRecords(30, 33);

        try (OnlineIndexer indexBuilder = newIndexerBuilder(all)
                .setLimit(7)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder().setReverseScanOrder(false))
                .build()) {
            indexBuilder.buildIndex(true);
        }

        openSimpleMetaData(hook);
        try (FDBRecordContext context = openContext()) {
            for (Index index : all) {
                assertThat(recordStore.getIndexState(index).isReadable()).as(index.getName()).isTrue();
            }
            context.commit();
        }
        assertThat(readCount(simpleCount)).isEqualTo(countRecords("MySimpleRecord")).isEqualTo(55L);
        assertThat(readCount(otherCount)).isEqualTo(countRecords("MyOtherRecord")).isEqualTo(55L);
        scrubAndValidate(List.of(simpleValue, otherValue));
    }

    @Test
    void multiTargetInlineRebuildWithTypedRecordsAndTinyWriteLimit() {
        // Inline rebuildIndex of targets on two record types (typed primary keys) with a tiny write limit, forcing a
        // continuation after every record within the caller's transaction. Every record must be counted exactly once
        final Index simpleCount = new Index("simpleCount", new GroupingKeyExpression(EmptyKeyExpression.EMPTY, 0), IndexTypes.COUNT);
        final Index otherCount = new Index("otherCount", new GroupingKeyExpression(EmptyKeyExpression.EMPTY, 0), IndexTypes.COUNT);
        final Index otherValue = new Index("otherValue", field("num_value_2"), IndexTypes.VALUE);
        final List<Index> all = List.of(simpleCount, otherCount, otherValue);
        final FDBRecordStoreTestBase.RecordMetaDataHook hook = typedHook(List.of(simpleCount), List.of(otherCount, otherValue));
        openSimpleMetaData(hook);
        saveTypedRecords(0, 20);
        disableAll(all);

        final FDBStoreTimer timer = new FDBStoreTimer();
        try (FDBRecordContext context = openContext()) {
            try (OnlineIndexer indexBuilder = newIndexerBuilder(all, timer)
                    .setMaxWriteLimitBytes(1)
                    .build()) {
                indexBuilder.rebuildIndex(recordStore);
            }
            for (Index index : all) {
                recordStore.markIndexReadable(index).join();
            }
            context.commit();
        }
        assertThat(timer.getCount(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RANGES_BY_SIZE)).isPositive();
        assertThat(readCount(simpleCount)).isEqualTo(20L);
        assertThat(readCount(otherCount)).isEqualTo(20L);
        scrubAndValidate(List.of(otherValue));
    }
}
