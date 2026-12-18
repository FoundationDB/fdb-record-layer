/*
 * OnlineIndexerMergeAutoQATest.java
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

import com.apple.foundationdb.FDBError;
import com.apple.foundationdb.FDBException;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.IndexBuildProto;
import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.IsolationLevel;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexAggregateFunction;
import com.apple.foundationdb.record.metadata.IndexRecordFunction;
import com.apple.foundationdb.record.metadata.IndexValidator;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.provider.foundationdb.indexes.InvalidIndexEntry;
import com.apple.foundationdb.record.provider.foundationdb.indexing.IndexingHeartbeat;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.KeySpacePath;
import com.apple.foundationdb.record.provider.foundationdb.properties.RecordLayerPropertyStorage;
import com.apple.foundationdb.record.query.QueryToKeyMatcher;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.auto.service.AutoService;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests of {@link OnlineIndexer#mergeIndex()}.
 */
@Tag(Tags.RequiresFDB)
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class OnlineIndexerMergeAutoQATest extends FDBRecordStoreConcurrentTestBase {

    private static final String INDEX_NAME = "autoQaMergableIndex";

    @Test
    void mergeIndexAfterIsolatedMultiMergeFailureRecoversMergesLimit() {
        // BUG AQA-55: IndexingMerger.handleSuccess grows the limit with "(mergesLimit * 5) / 4", which with integer
        // division never grows a limit of 1-3, so one isolated failure pins the session at 1 merge per transaction.
        // Spec: IndexingMerger.java:135-137 ("increase 25%, case there was an isolated issue").
        // After a single multi-merge failure dilutes the merges limit, later successes should grow it back (by 25%)
        final String indexType = "autoQaMergeLimitRecoveryIndex";
        final List<Long> mergeLimits = new ArrayList<>();
        final AtomicInteger remainingSuccesses = new AtomicInteger(20);
        final AtomicBoolean failed = new AtomicBoolean(false);
        TestFactory.register(indexType, state -> {
            final IndexDeferredMaintenanceControl mergeControl = state.store.getIndexDeferredMaintenanceControl();
            mergeLimits.add(mergeControl.getMergesLimit());
            mergeControl.setLastStep(IndexDeferredMaintenanceControl.LastStep.MERGE);
            if (failed.compareAndSet(false, true)) {
                // An isolated failure while trying two merges
                mergeControl.setMergesTried(2);
                mergeControl.setMergesFound(100);
                return CompletableFuture.failedFuture(new FDBException("Timeout", FDBError.TRANSACTION_TOO_OLD.code()));
            }
            final long tried = Math.max(1, mergeControl.getMergesLimit());
            mergeControl.setMergesTried(tried);
            // More merges are left until the last success
            mergeControl.setMergesFound(remainingSuccesses.decrementAndGet() > 0 ? tried + 1 : tried);
            return AsyncUtil.DONE;
        });
        final FDBRecordStore.Builder storeBuilder = createStore(indexType);
        try (OnlineIndexer indexer = OnlineIndexer.newBuilder()
                .setRecordStoreBuilder(storeBuilder)
                .setTargetIndexesByName(List.of(INDEX_NAME))
                .setMaxAttempts(1)
                .build()) {
            indexer.mergeIndex();
        }
        // The first attempt is unlimited, the failure of two merges dilutes it to one
        assertThat(mergeLimits).hasSize(21);
        assertThat(mergeLimits.subList(0, 2)).containsExactly(0L, 1L);
        // After 19 more successful merges the limit should have been increased at least once
        assertThat(mergeLimits.stream().mapToLong(Long::longValue).max().orElseThrow()).isGreaterThan(1L);
    }

    @Nonnull
    private Map<UUID, IndexBuildProto.IndexBuildHeartbeat> getHeartbeats(@Nonnull final FDBRecordStore.Builder storeBuilder) {
        try (FDBRecordContext context = openContext(RecordLayerPropertyStorage.getEmptyInstance())) {
            final FDBRecordStore store = storeBuilder.copyBuilder().setContext(context).open();
            final Index index = store.getRecordMetaData().getIndex(INDEX_NAME);
            return IndexingHeartbeat.getIndexingHeartbeats(store, index, 0).join();
        }
    }

    @Nonnull
    private FDBRecordStore.Builder createStore(@Nonnull final String indexType) {
        final Index index = new Index(INDEX_NAME, Key.Expressions.field("num_value_2"), indexType, Map.of());
        final RecordMetaDataBuilder metaDataBuilder = RecordMetaData.newBuilder()
                .setRecords(TestRecords1Proto.getDescriptor());
        metaDataBuilder.addIndex("MySimpleRecord", index);
        final RecordMetaData metadata = metaDataBuilder.getRecordMetaData();
        final KeySpacePath path = pathManager.createPath();
        final FDBRecordStore.Builder storeBuilder;
        try (FDBRecordContext context = openContext(RecordLayerPropertyStorage.getEmptyInstance())) {
            storeBuilder = createOrOpenRecordStore(context, metadata, path).getLeft().asBuilder();
            context.commit();
        }
        return storeBuilder;
    }

    /**
     * Factory of merge-only index maintainers for tests in this class.
     */
    @AutoService(IndexMaintainerFactory.class)
    public static class TestFactory implements IndexMaintainerFactory {
        static Map<String, Function<IndexMaintainerState, IndexMaintainer>> maintainers = new HashMap<>();

        private static void register(String name, Function<IndexMaintainerState, CompletableFuture<Void>> mergeImplementation) {
            maintainers.put(name, state -> new IndexMaintainer(state) {
                @Nonnull
                @Override
                public RecordCursor<IndexEntry> scan(@Nonnull final IndexScanType scanType, @Nonnull final TupleRange range, @Nullable final byte[] continuation, @Nonnull final ScanProperties scanProperties) {
                    throw new UnsupportedOperationException();
                }

                @Nonnull
                @Override
                public <M extends Message> CompletableFuture<Void> update(@Nullable final FDBIndexableRecord<M> oldRecord, @Nullable final FDBIndexableRecord<M> newRecord) {
                    throw new UnsupportedOperationException();
                }

                @Nonnull
                @Override
                public <M extends Message> CompletableFuture<Void> updateWhileWriteOnly(@Nullable final FDBIndexableRecord<M> oldRecord, @Nullable final FDBIndexableRecord<M> newRecord) {
                    throw new UnsupportedOperationException();
                }

                @Nonnull
                @Override
                public RecordCursor<IndexEntry> scanUniquenessViolations(@Nonnull final TupleRange range, @Nullable final byte[] continuation, @Nonnull final ScanProperties scanProperties) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CompletableFuture<Void> clearUniquenessViolations() {
                    throw new UnsupportedOperationException();
                }

                @Nonnull
                @Override
                public RecordCursor<InvalidIndexEntry> validateEntries(@Nullable final byte[] continuation, @Nullable final ScanProperties scanProperties) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean canEvaluateRecordFunction(@Nonnull final IndexRecordFunction<?> function) {
                    throw new UnsupportedOperationException();
                }

                @Nullable
                @Override
                public <M extends Message> List<IndexEntry> evaluateIndex(@Nonnull final FDBRecord<M> record) {
                    throw new UnsupportedOperationException();
                }

                @Nullable
                @Override
                public <M extends Message> List<IndexEntry> filteredIndexEntries(@Nullable final FDBIndexableRecord<M> savedRecord) {
                    throw new UnsupportedOperationException();
                }

                @Nonnull
                @Override
                public <T, M extends Message> CompletableFuture<T> evaluateRecordFunction(@Nonnull final EvaluationContext context, @Nonnull final IndexRecordFunction<T> function, @Nonnull final FDBRecord<M> record) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean canEvaluateAggregateFunction(@Nonnull final IndexAggregateFunction function) {
                    throw new UnsupportedOperationException();
                }

                @Nonnull
                @Override
                public CompletableFuture<Tuple> evaluateAggregateFunction(@Nonnull final IndexAggregateFunction function, @Nonnull final TupleRange range, @Nonnull final IsolationLevel isolationLevel) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean isIdempotent() {
                    throw new UnsupportedOperationException();
                }

                @Nonnull
                @Override
                public CompletableFuture<Boolean> addedRangeWithKey(@Nonnull final Tuple primaryKey) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean canDeleteWhere(@Nonnull final QueryToKeyMatcher matcher, @Nonnull final Key.Evaluated evaluated) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CompletableFuture<Void> deleteWhere(@Nonnull final Transaction tr, @Nonnull final Tuple prefix) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CompletableFuture<IndexOperationResult> performOperation(@Nonnull final IndexOperation operation) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CompletableFuture<Void> mergeIndex() {
                    return mergeImplementation.apply(state);
                }
            });
        }

        @Nonnull
        @Override
        public Iterable<String> getIndexTypes() {
            return List.of(
                    "autoQaMergeLimitRecoveryIndex",
                    "autoQaMergeSessionIdIndex",
                    "autoQaRepartitionSecondChanceIndex",
                    "autoQaMergeFailureClearsHeartbeatIndex",
                    "autoQaMergeSessionStartsMidMergeIndex"
            );
        }

        @Nonnull
        @Override
        public IndexValidator getIndexValidator(Index index) {
            return new IndexValidator(index);
        }

        @Nonnull
        @Override
        public IndexMaintainer getIndexMaintainer(@Nonnull IndexMaintainerState state) {
            return maintainers.get(state.index.getType()).apply(state);
        }
    }
}
