/*
 * PendingWritesQueue.java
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

import com.apple.foundationdb.MutationType;
import com.apple.foundationdb.Range;
import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.IsolationLevel;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCoreStorageException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.logging.KeyValueLogMessage;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.provider.common.StoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.FDBRawRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordVersion;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.KeyValueCursor;
import com.apple.foundationdb.record.provider.foundationdb.SplitHelper;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.google.protobuf.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * A persistent FDB-backed queue of pending entries, each carrying a typed Protobuf payload.
 *
 * <p>The queue is intended to hold pending foreground operations that arrive while a background worker
 * is running (and possibly holding resources). Front-end transactions enqueue items
 * conflict-free; the worker drains the queue and applies each entry.
 * The shape of the payload is determined by the caller — the queue is type-agnostic at the
 * proto layer but each {@code PendingWritesQueue} instance is homogeneous (bound to a single
 * {@code T extends Message} at construction).
 *
 * <p>Design highlights:
 * <ul>
 *   <li><b>Pluggable value format.</b> A {@link PendingWritesQueueCodec} converts payloads to and from the
 *       stored bytes. The default, {@link AnyPayloadCodec}, wraps each payload in a versioned
 *       {@link com.google.protobuf.Any} envelope and verifies its type on read. Callers receive an
 *       already-decoded {@code T} from {@link PendingWritesQueueEntry#getPayload()}.</li>
 *   <li><b>Conflict-free enqueue.</b> Each entry is keyed by a versionstamp,
 *       written through {@link SplitHelper#saveWithSplit} (which uses
 *       {@link MutationType#SET_VERSIONSTAMPED_KEY}). The size counter is mutated atomically
 *       with {@link MutationType#ADD}. The capacity check reads the counter via a snapshot
 *       read. None of these paths install a read conflict, so concurrent enqueuers and a
 *       concurrent background worker never block each other.</li>
 *   <li><b>Strict ordering.</b> Keys are {@code (incarnation, versionstamp)} tuples, so entries
 *       are ordered first by {@link FDBRecordStore#getIncarnation() incarnation} (older incarnations sort before newer ones) and then
 *       by commit version within an incarnation. The use of incarnation here is meant to support multi-cluster
 *       environments, so for a given store, all incarnations are expected to be the same until they are globally changed.
 *       A queue may instead be keyed by the versionstamp alone. The key shape is a property of the queue, as the two
 *       shapes do not interleave in commit order; reading an entry of the other shape fails.</li>
 *   <li><b>Empty-queue invariant.</b> {@link #isQueueEmpty(FDBRecordContext)}
 *       performs a regular (non-snapshot) range read. FDB therefore installs a read-conflict
 *       range over the queue. A caller that drains the queue, calls
 *       {@link #isQueueEmpty} (asserting it is empty), and then mutates other
 *       state will conflict with any other transaction that enqueued an item, so once the
 *       caller's transaction commits the queue is provably empty. This is the core mechanism
 *       for "background work is done; no more writes are coming" close-out.</li>
 *   <li><b>Capacity.</b> A configurable maximum queue size; {@link #enqueue} fails with
 *       {@link PendingWritesQueueTooLargeException} once the size counter reaches the limit.
 *       Note that the limit is read at {@link IsolationLevel#SNAPSHOT} to prevent conflicts so the actual
 *       capacity can be above the maximum by the number of transactions enqueueing concurrently.
 *       A value of {@code 0} disables the cap.</li>
 * </ul>
 *
 * <p>Note: The queue does <i>NOT</i> guarantee that an enqueue will fail with a conflict when a previously committed
 * transaction called {@link #isQueueEmpty(FDBRecordContext)}. The caller should ensure that happens via an external flag.
 *
 * <p>Callers supply two ready-made subspaces: one for the queue entries and one for the size
 * counter. The expected nesting is up to the caller (e.g. an indexer would typically place
 * both under its index-build subspace).
 *
 * @param <T> the Protobuf message type of every entry's payload; bound at construction
 */
@API(API.Status.INTERNAL)
public class PendingWritesQueue<T extends Message> {
    private static final Logger LOGGER = LoggerFactory.getLogger(PendingWritesQueue.class);

    @Nonnull
    private final Subspace queueSubspace;
    @Nonnull
    private final Subspace queueSizeSubspace;
    private final long maxQueueSize;
    @Nonnull
    private final PendingWritesQueueCodec<T> codec;
    @Nonnull
    private final Metrics metrics;
    private final boolean keyedByIncarnation;

    /**
     * Construct a pending writes queue that stores its payloads with an {@link AnyPayloadCodec}.
     *
     * @param queueSubspace subspace under which queue entries live; the caller owns its layout
     * @param queueSizeSubspace subspace under which the atomic size counter lives; must not
     * overlap with {@code queueSubspace}
     * @param maxQueueSize maximum number of entries allowed in the queue; {@link #enqueue}
     * rejects further entries when the counter reaches this value. Pass {@code 0} to disable
     * the cap.
     * @param payloadClass class of the payload message type, e.g. {@code MyPayload.class}; used
     * to verify and unpack the payload on read
     */
    public PendingWritesQueue(@Nonnull Subspace queueSubspace,
                              @Nonnull Subspace queueSizeSubspace,
                              long maxQueueSize,
                              @Nonnull Class<T> payloadClass) {
        this(queueSubspace, queueSizeSubspace, maxQueueSize, new AnyPayloadCodec<>(payloadClass), Metrics.DEFAULT, true);
    }

    /**
     * Construct a pending writes queue with a custom value format, metrics, and key shape.
     *
     * @param queueSubspace subspace under which queue entries live; the caller owns its layout
     * @param queueSizeSubspace subspace under which the atomic size counter lives; must not
     * overlap with {@code queueSubspace}
     * @param maxQueueSize maximum number of entries allowed in the queue; pass {@code 0} to disable the cap
     * @param codec converts payloads to and from the stored bytes
     * @param metrics the timer events this queue records
     * @param keyedByIncarnation whether entries are keyed by {@code (incarnation, versionstamp)}; if {@code false},
     * they are keyed by {@code (versionstamp)} and the incarnation given to {@link #enqueue} is ignored
     */
    public PendingWritesQueue(@Nonnull Subspace queueSubspace,
                              @Nonnull Subspace queueSizeSubspace,
                              long maxQueueSize,
                              @Nonnull PendingWritesQueueCodec<T> codec,
                              @Nonnull Metrics metrics,
                              boolean keyedByIncarnation) {
        this.queueSubspace = queueSubspace;
        this.queueSizeSubspace = queueSizeSubspace;
        this.maxQueueSize = maxQueueSize;
        this.codec = codec;
        this.metrics = metrics;
        this.keyedByIncarnation = keyedByIncarnation;
    }

    /**
     * Enqueue a single item in the queue.
     *
     * <p>The entry is keyed with {@code (incarnation, versionstamp)}, or with {@code (versionstamp)} if the queue is
     * not keyed by incarnation, so concurrent enqueues across transactions get distinct keys without taking any read
     * conflict. Incarnation is meant to keep the order across FDB clusters, where the {@code versionStamp} ordering
     * is not sufficient. The capacity check is performed via a snapshot read on the size counter — so it does not
     * introduce a conflict either.
     *
     * @param context the active record context
     * @param payload the typed payload to enqueue
     * @param incarnation incarnation prefix; ignored if the queue is not keyed by incarnation
     * @return a future that completes once the operation is complete
     * @throws PendingWritesQueueTooLargeException via the returned future if the queue is at
     * or beyond {@code maxQueueSize}
     */
    @Nonnull
    public CompletableFuture<Void> enqueue(@Nonnull FDBRecordContext context,
                                           @Nonnull T payload,
                                           int incarnation) {
        return capacityCheck(context).thenAccept(ignored -> writeEntry(context, payload, incarnation));
    }

    /**
     * Return a cursor that iterates through the queue entries in {@code (incarnation,
     * versionstamp)} order.
     *
     * <p>The cursor always uses {@link IsolationLevel#SNAPSHOT} regardless of what the caller
     * passes in {@code scanProperties}. This is intentional: it lets a drain transaction
     * iterate the queue and clear entries without installing a read-conflict range that would
     * conflict with concurrent enqueues. Callers that want to fail-on-late-enqueue should
     * combine the drain with {@link #isQueueEmpty}.
     *
     * @param context the record context to scan within
     * @param scanProperties scan properties; the isolation level is always forced to {@link IsolationLevel#SNAPSHOT}
     * @param continuation continuation from a previous cursor invocation, or {@code null} to
     * start from the beginning
     * @return a cursor over {@link PendingWritesQueueEntry} values
     */
    @SuppressWarnings("PMD.CloseResource")
    @Nonnull
    public RecordCursor<PendingWritesQueueEntry<T>> getQueueCursor(@Nonnull FDBRecordContext context,
                                                                   @Nonnull ScanProperties scanProperties,
                                                                   @Nullable byte[] continuation) {
        // Inner-cursor properties: clear per-row limits (the unsplitter applies entry-level
        // limits) and force snapshot isolation so the read never installs a read-conflict
        // range over the queue subspace. The unsplitter below still receives the ORIGINAL
        // scanProperties so the caller's row/time/byte/skip limits are honored at the entry
        // level (the unsplitter doesn't issue any FDB reads itself, so its isolation level is
        // irrelevant).
        ScanProperties innerScanProperties = scanProperties
                .with(ExecuteProperties::clearRowAndTimeLimits)
                .with(ExecuteProperties::clearSkipAndLimit)
                .with(ExecuteProperties::clearState)
                .with(executeProperties -> executeProperties.toBuilder()
                        .setIsolationLevel(IsolationLevel.SNAPSHOT)
                        .build());
        KeyValueCursor inner = KeyValueCursor.Builder.withSubspace(queueSubspace)
                .setContext(context)
                .setScanProperties(innerScanProperties)
                .setContinuation(continuation)
                .build();
        RecordCursor<FDBRawRecord> unsplitter = new SplitHelper.KeyValueUnsplitter(
                context, queueSubspace, inner,
                false, null, scanProperties)
                .limitRowsTo(scanProperties.getExecuteProperties().getReturnedRowLimit());
        return unsplitter.map(rawRecord -> {
            checkKeyShape(rawRecord.getPrimaryKey());
            return codec.decode(context, rawRecord.getPrimaryKey(), rawRecord.getRawRecord());
        });
    }

    /**
     * Remove a queue entry that was previously read via {@link #getQueueCursor}.
     *
     * <p>The entry's key tuple must already have been resolved to a complete versionstamp,
     * which is the case for any entry returned by {@link #getQueueCursor} (since the read sees
     * only committed entries).
     *
     * <p>The {@link #clearEntry(FDBRecordContext, PendingWritesQueueEntry)} method installs a read conflict on the
     * range of keys that will be cleared. This is done to prevent cases of concurrent clearing of the same queue
     * elements that would then cause the queue size counter to drift. All but one of the concurrent clearing of the
     * same item would conflict.
     *
     * @param context the record context
     * @param entry the entry to clear
     */
    public void clearEntry(@Nonnull FDBRecordContext context, @Nonnull PendingWritesQueueEntry<T> entry) {
        // Install a read-conflict range over the keys this entry occupies. Clears are blind
        // writes that don't conflict with each other, so without this two transactions could
        // concurrently clear the same entry and each decrement the size counter, making it
        // drift. The read conflict ensures that if another transaction clears (writes to) this
        // entry's keys first, this transaction conflicts on commit, so at most one clear of a
        // given entry succeeds.
        final Tuple key = entry.getKeyTuple();
        Range entryRange = Range.startsWith(queueSubspace.pack(key));
        context.ensureActive().addReadConflictRange(entryRange.begin, entryRange.end);
        SplitHelper.deleteSplit(context, queueSubspace, key, true, false, false, null);
        mutateQueueSizeCounter(context, -1);
        context.increment(metrics.cleared());
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug(getLogMessage("Cleared queue entry").toString());
        }
    }

    /**
     * Check whether the queue is empty.
     *
     * <p>This uses a regular (non-snapshot) range read, which means FDB will install a
     * read-conflict range over the queue. As a result, a transaction that calls
     * {@code isQueueEmpty} while another transaction enqueues into the queue during the commit window will get a
     * conflict exception.
     *
     * @param context the record context
     * @return a future resolving to {@code true} when the queue range is empty
     */
    @Nonnull
    public CompletableFuture<Boolean> isQueueEmpty(@Nonnull FDBRecordContext context) {
        return context.ensureActive()
                .getRange(queueSubspace.range(), 1)
                .asList()
                .thenApply(List::isEmpty);
    }

    /**
     * Read the current value of the queue size counter via a snapshot read.
     *
     * <p>Returns {@code null} if the counter key has never been written (i.e. the queue has
     * never had an entry enqueued). The counter is maintained via atomic mutations.
     *
     * @param context the record context
     * @return a future resolving to the counter value, or {@code null} if uninitialized
     */
    @Nonnull
    public CompletableFuture<Long> getQueueSizeNoConflict(@Nonnull FDBRecordContext context) {
        return context.readTransaction(true).get(queueSizeSubspace.pack())
                .thenApply(bytes -> {
                    final Long size = bytes == null ? null : decodeQueueSize(bytes);
                    context.recordSize(metrics.size(), size == null ? 0 : size);
                    return size;
                });
    }

    private void writeEntry(@Nonnull FDBRecordContext context, @Nonnull T payload, int incarnation) {
        final Versionstamp versionstamp = FDBRecordVersion.incomplete(context.claimLocalVersion()).toVersionstamp();
        final Tuple keyTuple = keyedByIncarnation ? Tuple.from(incarnation, versionstamp) : Tuple.from(versionstamp);
        final byte[] value = codec.encode(context, payload);
        SplitHelper.saveWithSplit(context, queueSubspace, keyTuple, value, null, true, false, false, null, null);
        mutateQueueSizeCounter(context, 1);
        context.increment(metrics.enqueued());
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug(getLogMessage("Enqueued operation")
                    .addKeyAndValue(LogMessageKeys.INCARNATION, incarnation)
                    .addKeyAndValue(LogMessageKeys.VALUE_SIZE, value.length)
                    .toString());
        }
    }

    @Nonnull
    private CompletableFuture<Void> capacityCheck(@Nonnull FDBRecordContext context) {
        if (maxQueueSize <= 0) {
            return CompletableFuture.completedFuture(null);
        }
        return getQueueSizeNoConflict(context).thenAccept(currentSize -> {
            // A null counter means the queue has never been written; treat as size 0 (matches
            // FDB ADD semantics on a missing key).
            if (currentSize != null && currentSize >= maxQueueSize) {
                // TODO: replace with another "non-throwing-operation".
                // If the indexer had stopped, for any reason, and the queue becomes oversized, the
                // right thing to do - instead of preventing any user operations - will be to disable this
                // index. Some options:
                // 1. disable the index in the user IO (best option, but this may be a problem because of the way this IO transaction is constructed)
                // 2. avoid updating, trusting the indexer to disable the index when it detects a "MAX minus epsilon" size (epsilon should be big enough to prevent concurrency issues)
                // 3. user transaction, when avoiding queue update, can set size to a negative number. Indicating to the indexer that the queue is invalid and the index should be rebuilt from scratch.
                throw new PendingWritesQueueTooLargeException(currentSize, maxQueueSize);
            }
        });
    }

    private void checkKeyShape(@Nonnull Tuple keyTuple) {
        // A key of the other shape means the queue's key shape was changed while it held entries, so replaying in key
        // order would not be commit order
        final int expectedSize = keyedByIncarnation ? 2 : 1;
        if (keyTuple.size() != expectedSize || !(keyTuple.get(expectedSize - 1) instanceof Versionstamp)) {
            throw new RecordCoreStorageException("Unexpected queue key shape")
                    .addLogInfo(LogMessageKeys.KEY_TUPLE, keyTuple)
                    .addLogInfo(LogMessageKeys.KEYED_BY_INCARNATION, keyedByIncarnation);
        }
    }

    private void mutateQueueSizeCounter(@Nonnull FDBRecordContext context, long delta) {
        context.ensureActive().mutate(MutationType.ADD, queueSizeSubspace.pack(), encodeQueueSize(delta));
    }

    private static byte[] encodeQueueSize(long count) {
        return ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(count).array();
    }

    private static long decodeQueueSize(@Nonnull byte[] bytes) {
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong();
    }

    @Nonnull
    private KeyValueLogMessage getLogMessage(@Nonnull String staticMsg) {
        return KeyValueLogMessage.build(staticMsg)
                .addKeyAndValue(LogMessageKeys.SUBSPACE, queueSubspace);
    }

    /**
     * The timer events recorded by a queue, letting each kind of queue report under its own names.
     *
     * @param enqueued counted once per enqueued entry
     * @param cleared counted once per cleared entry
     * @param size records the size counter whenever it is read
     */
    public record Metrics(@Nonnull StoreTimer.Count enqueued,
                          @Nonnull StoreTimer.Count cleared,
                          @Nonnull StoreTimer.SizeEvent size) {
        /**
         * The generic pending writes queue events.
         */
        public static final Metrics DEFAULT = new Metrics(
                FDBStoreTimer.Counts.PENDING_WRITES_QUEUE_WRITE,
                FDBStoreTimer.Counts.PENDING_WRITES_QUEUE_CLEAR,
                FDBStoreTimer.SizeEvents.PENDING_WRITES_QUEUE_SIZE);
    }

    /**
     * Thrown when an enqueue is rejected because the queue is at or above its configured
     * maximum size.
     */
    @SuppressWarnings("serial")
    public static final class PendingWritesQueueTooLargeException extends RecordCoreException {
        PendingWritesQueueTooLargeException(long currentSize, long maxQueueSize) {
            super("Pending writes queue is full");
            addLogInfo(LogMessageKeys.RECORD_COUNT, currentSize);
            addLogInfo(LogMessageKeys.MAX_QUEUE_SIZE, maxQueueSize);
        }
    }
}
