/*
 * PendingWritesQueueDrainer.java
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

package com.apple.foundationdb.record.provider.foundationdb.queue;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.provider.foundationdb.FDBDatabase;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContextConfig;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.runners.throttled.ThrottledRetryingIterator;
import com.apple.foundationdb.util.CloseException;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * Drains a {@link PendingWritesQueue}: applies every entry, in queue order, and clears it in the same transaction.
 *
 * <p>The drain runs over a {@link ThrottledRetryingIterator}, so it spans as many transactions as needed and retries
 * failed ones. Since an entry is only cleared by the transaction that applied it, a failed transaction leaves its
 * entries in the queue to be applied again.
 *
 * @param <T> the payload message type of the drained queue
 */
@API(API.Status.INTERNAL)
public final class PendingWritesQueueDrainer<T extends Message> {
    @Nonnull
    private final Function<FDBRecordStore, PendingWritesQueue<T>> queueForStore;
    @Nonnull
    private final Consumer<FDBRecordStore> onTransactionStart;
    @Nonnull
    private final PayloadHandler<T> payloadHandler;

    /**
     * Applies a single drained payload.
     *
     * @param <T> the payload message type
     */
    @FunctionalInterface
    public interface PayloadHandler<T> {
        /**
         * Apply the payload of a queue entry.
         *
         * @param store the record store of the transaction that applies the payload
         * @param payload the payload to apply
         * @return a future that completes once the payload is applied
         */
        @Nonnull
        CompletableFuture<Void> apply(@Nonnull FDBRecordStore store, @Nonnull T payload);
    }

    /**
     * Create a drainer.
     *
     * @param queueForStore returns the queue to drain, given the record store of the current transaction
     * @param onTransactionStart called once per drain transaction, e.g. to register a commit check
     * @param payloadHandler applies each drained payload
     */
    public PendingWritesQueueDrainer(@Nonnull Function<FDBRecordStore, PendingWritesQueue<T>> queueForStore,
                                     @Nonnull Consumer<FDBRecordStore> onTransactionStart,
                                     @Nonnull PayloadHandler<T> payloadHandler) {
        this.queueForStore = queueForStore;
        this.onTransactionStart = onTransactionStart;
        this.payloadHandler = payloadHandler;
    }

    /**
     * Drain the queue until it is empty.
     *
     * @param database the database to drain in
     * @param contextConfigBuilder configuration of the drain transactions
     * @param storeBuilder builds the record store of each drain transaction
     * @param configureIterator applies caller specific settings (e.g. throttling) to the drain iterator
     * @return a future that completes once the queue has been drained
     */
    @SuppressWarnings("PMD.CloseResource")
    @Nonnull
    public CompletableFuture<Void> drain(@Nonnull FDBDatabase database,
                                         @Nonnull FDBRecordContextConfig.Builder contextConfigBuilder,
                                         @Nonnull FDBRecordStore.Builder storeBuilder,
                                         @Nonnull UnaryOperator<ThrottledRetryingIterator.Builder<PendingWritesQueueEntry<T>>> configureIterator) {
        final ThrottledRetryingIterator<PendingWritesQueueEntry<T>> iterator = configureIterator.apply(
                ThrottledRetryingIterator.builder(database, contextConfigBuilder, this::createCursor, this::handleEntry))
                .build();
        return iterator.iterateAll(storeBuilder)
                .whenComplete((ignore, ex) -> {
                    try {
                        iterator.close();
                    } catch (CloseException closeEx) {
                        throw new RecordCoreException("Failed to close the pending writes queue drain iterator", closeEx);
                    }
                });
    }

    @Nonnull
    private RecordCursor<PendingWritesQueueEntry<T>> createCursor(@Nonnull FDBRecordStore store,
                                                                  @Nullable RecordCursorResult<PendingWritesQueueEntry<T>> lastResult,
                                                                  int rowLimit) {
        // The iterator creates a cursor once per transaction
        onTransactionStart.accept(store);
        // Applied entries are cleared, so scanning from the start would also work. Resuming from the continuation
        // guards against looping forever on an entry that was not cleared.
        final byte[] continuation = lastResult == null ? null : lastResult.getContinuation().toBytes();
        final ScanProperties scanProperties = ScanProperties.FORWARD_SCAN.with(props -> props.setReturnedRowLimit(rowLimit));
        return queueForStore.apply(store).getQueueCursor(store.getContext(), scanProperties, continuation);
    }

    @Nonnull
    private CompletableFuture<Void> handleEntry(@Nonnull FDBRecordStore store,
                                                @Nonnull RecordCursorResult<PendingWritesQueueEntry<T>> result,
                                                @Nonnull ThrottledRetryingIterator.QuotaManager quotaManager) {
        final PendingWritesQueueEntry<T> entry = result.get();
        if (entry == null) {
            return AsyncUtil.DONE;
        }
        return payloadHandler.apply(store, entry.getPayload()).thenAccept(ignore -> {
            queueForStore.apply(store).clearEntry(store.getContext(), entry);
            quotaManager.deleteCountInc();
        });
    }
}
