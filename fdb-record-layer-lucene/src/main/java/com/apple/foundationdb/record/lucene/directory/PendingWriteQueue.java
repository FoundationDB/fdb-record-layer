/*
 * PendingWriteQueue.java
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

package com.apple.foundationdb.record.lucene.directory;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCoreInternalException;
import com.apple.foundationdb.record.RecordCoreStorageException;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.logging.KeyValueLogMessage;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.lucene.LuceneConcurrency;
import com.apple.foundationdb.record.lucene.LuceneDocumentFromRecord;
import com.apple.foundationdb.record.lucene.LuceneEvents;
import com.apple.foundationdb.record.lucene.LuceneExceptions;
import com.apple.foundationdb.record.lucene.LuceneIndexMaintainerHelper;
import com.apple.foundationdb.record.lucene.LuceneLogMessageKeys;
import com.apple.foundationdb.record.lucene.LucenePendingWriteQueueProto.PendingWriteItem;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.queue.PendingWritesQueue;
import com.apple.foundationdb.record.provider.foundationdb.queue.PendingWritesQueueCodec;
import com.apple.foundationdb.record.provider.foundationdb.queue.PendingWritesQueueEntry;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.lucene.index.IndexWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manages a persistent queue of pending Lucene write operations in FDB.
 * When any partition is locked during a merge, write operations (insert, update, delete)
 * are queued and later moved into the index after the merge completes.
 *
 * <p>There are three flows that the queue supports:
 * <ul>
 *     <li>Enqueue - Add an item to the queue when a document change request arrives and the index is locked</li>
 *     <li>Replay - Ephemeral write of the queue items to an IndexWriter so the searcher can use them in a query</li>
 *     <li>Drain - Move items from the queue to the index once the merge lock is no longer taken</li>
 * </ul>
 *
 * <p>Each queue is scoped to a specific partition (groupingKey + partitionId).
 *
 * <p>The queueSubspace parameter should already include the grouping key and partition ID. The structure of the subspace
 * most generically looks like:
 * <pre>
 * &lt;indexSubspace&gt; / &lt;groupingKey&gt; / &lt;partitionId&gt; / PARTITION_DATA_SUBSPACE(1) / PENDING_WRITE_QUEUE_SUBSPACE(8)
 * </pre>
 *
 * <p>Although, non-grouped or non-partitioned indexes would not include all of these components.
 *
 * <p>The storage itself (versionstamp keys, size counter, capacity check) is the generic {@link PendingWritesQueue}.
 * This class keeps the Lucene on-disk value format: each value is a {@link PendingWriteItem} encoded by the
 * index's {@link LuceneSerializer}, with no further envelope.
 */
@API(API.Status.INTERNAL)
public class PendingWriteQueue extends PendingWritesQueue<PendingWriteItem> {
    public static final int DEFAULT_MAX_PENDING_ENTRIES_TO_REPLAY = 0;
    public static final int DEFAULT_MAX_PENDING_QUEUE_SIZE = 10_000;

    private static final Logger LOGGER = LoggerFactory.getLogger(PendingWriteQueue.class);

    private static final Metrics METRICS = new Metrics(
            LuceneEvents.Counts.LUCENE_PENDING_QUEUE_WRITE,
            LuceneEvents.Counts.LUCENE_PENDING_QUEUE_CLEAR,
            LuceneEvents.SizeEvents.LUCENE_QUEUE_SIZE);

    /**
     * The maximum number of queue entries to replay into an {@link IndexWriter}.
     * In case the queue has more than that number of entries, then a replay attempt will fail. This is meant as a
     * protection against a query attempt taking too long to replay a huge number of elements.
     * Default: 0 (unlimited)
     */
    private final int maxEntriesToReplay;

    /**
     * Create a pending write queue.
     *
     * @param queueSubspace the subspace for this partition's queue, should include the partition ID and grouping key, as necessary
     * @param queueSizeSubspace the subspace for storing the queue size counter
     * @param maxEntriesToReplay the maximum number of pending entries to replay on read
     * @param maxQueueSize the maximum number of entries allowed in the queue, so that in case of errors the queue
     * won't grow boundlessly. Value of 0 means unlimited.
     * @param serializer the serializer for encoding and decoding queue entries
     * @param allowIncarnation whether to prefix queue keys with an incarnation value, ensuring entries from newer
     * incarnations sort after older ones. See {@link FDBRecordStore#getIncarnation()}
     */
    public PendingWriteQueue(@Nonnull Subspace queueSubspace, @Nonnull Subspace queueSizeSubspace, int maxEntriesToReplay, int maxQueueSize, @Nonnull LuceneSerializer serializer, boolean allowIncarnation) {
        super(queueSubspace, queueSizeSubspace, maxQueueSize, new LuceneQueueValueCodec(serializer), METRICS, allowIncarnation);
        this.maxEntriesToReplay = maxEntriesToReplay;
    }

    /**
     * Enqueue an INSERT operation.
     *
     * @param context the record context
     * @param primaryKey the record's primary key
     * @param fields the document fields to index
     * @param incarnationValue the incarnation value to prefix queue keys with (see {@link FDBRecordStore#getIncarnation()});
     * ignored if the queue does not allow incarnation
     * @throws PendingWritesQueueTooLargeException if the queue is full
     */
    public void enqueueInsert(
            @Nonnull FDBRecordContext context,
            @Nonnull Tuple primaryKey,
            @Nonnull List<LuceneDocumentFromRecord.DocumentField> fields,
            int incarnationValue) {
        final PendingWriteItem.Builder item = newItem(PendingWriteItem.OperationType.INSERT, primaryKey);
        fields.forEach(field -> item.addFields(PendingWritesQueueHelper.toProtoField(field)));
        enqueueAndWait(context, item.build(), incarnationValue);
    }

    /**
     * Enqueue a DELETE operation.
     *
     * @param context the record context
     * @param primaryKey the record's primary key to delete
     * @param incarnationValue the incarnation value to prefix queue keys with (see {@link FDBRecordStore#getIncarnation()});
     * ignored if the queue does not allow incarnation
     * @throws PendingWritesQueueTooLargeException if the queue is full
     */
    public void enqueueDelete(
            @Nonnull FDBRecordContext context,
            @Nonnull Tuple primaryKey,
            int incarnationValue) {
        enqueueAndWait(context, newItem(PendingWriteItem.OperationType.DELETE, primaryKey).build(), incarnationValue);
    }

    @Nonnull
    private static PendingWriteItem.Builder newItem(@Nonnull PendingWriteItem.OperationType operationType, @Nonnull Tuple primaryKey) {
        return PendingWriteItem.newBuilder()
                .setOperationType(operationType)
                .setPrimaryKey(ByteString.copyFrom(primaryKey.pack()))
                .setEnqueueTimestamp(System.currentTimeMillis());
    }

    private void enqueueAndWait(@Nonnull FDBRecordContext context, @Nonnull PendingWriteItem item, int incarnationValue) {
        // The index writers that enqueue are synchronous
        LuceneConcurrency.asyncToSync(LuceneEvents.Waits.WAIT_LUCENE_GET_QUEUE_SIZE,
                enqueue(context, item, incarnationValue), context);
    }

    /**
     * Replay the queued operations into the given {@link IndexWriter}, so that a query can see them.
     *
     * @param context the record context to read the queue in
     * @param indexWriter the (ephemeral) writer to apply the operations to
     * @param index the Lucene index
     * @return a future that completes once all the queued operations are applied
     * @throws TooManyPendingWritesException via the returned future if the queue holds more than the maximum
     * number of entries to replay
     */
    @Nonnull
    public CompletableFuture<Void> replayQueuedOperations(FDBRecordContext context, IndexWriter indexWriter, Index index) {
        ScanProperties scanProperties = ScanProperties.FORWARD_SCAN;
        if (maxEntriesToReplay > 0 && maxEntriesToReplay < Integer.MAX_VALUE) {
            // Read one entry more than the limit: a queue with exactly maxEntriesToReplay entries is allowed, and the
            // extra entry is how a longer queue is detected
            scanProperties = ExecuteProperties.newBuilder()
                    .setReturnedRowLimit(maxEntriesToReplay + 1)
                    .build()
                    .asScanProperties(false);
        }

        // There is no need to replay with a continuation as all the replayed items need to make it into the
        // current writer in the given transaction to be queried
        final AtomicInteger entryCount = new AtomicInteger();
        return getQueueCursor(context, scanProperties, null).forEach(entry -> {
            if (maxEntriesToReplay > 0 && entryCount.incrementAndGet() > maxEntriesToReplay) {
                // The queue holds more entries than allowed; fail before replaying the extra one
                throw new TooManyPendingWritesException("Too many entries to replay into IndexWriter", maxEntriesToReplay);
            }
            replayOperation(entry.getPayload(), indexWriter, index);
        });
    }

    private static void replayOperation(@Nonnull PendingWriteItem item, @Nonnull IndexWriter indexWriter, @Nonnull Index index) {
        try {
            final Tuple primaryKey = getPrimaryKey(item);
            switch (item.getOperationType()) {
                case INSERT:
                    LuceneIndexMaintainerHelper.writeDocument(indexWriter, index, primaryKey, getDocumentFields(item));
                    break;
                case DELETE:
                    LuceneIndexMaintainerHelper.deleteDocument(indexWriter, primaryKey, index);
                    break;
                case OPERATION_TYPE_UNSPECIFIED:
                default:
                    throw new RecordCoreInternalException("Unknown queue operation type",
                            LuceneLogMessageKeys.OPERATION_TYPE, item.getOperationType());
            }
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug(KeyValueLogMessage.of("Replayed operation",
                        LuceneLogMessageKeys.OPERATION_TYPE, item.getOperationType(),
                        LogMessageKeys.INDEX_NAME, index.getName()));
            }
        } catch (IOException ex) {
            throw LuceneExceptions.toRecordCoreException("failed to replay message on writer", ex);
        }
    }

    /**
     * Get the primary key of the record a queued operation applies to.
     *
     * @param item a queued operation
     * @return the record's primary key
     */
    @Nonnull
    public static Tuple getPrimaryKey(@Nonnull PendingWriteItem item) {
        return Tuple.fromBytes(item.getPrimaryKey().toByteArray());
    }

    /**
     * Get the document fields of a queued INSERT operation.
     *
     * @param item a queued operation
     * @return the document fields, empty for a DELETE operation
     */
    @Nonnull
    public static List<LuceneDocumentFromRecord.DocumentField> getDocumentFields(@Nonnull PendingWriteItem item) {
        return PendingWritesQueueHelper.fromProtoFields(item.getFieldsList());
    }

    /**
     * The Lucene value format: the serialized {@link PendingWriteItem}, encoded by the {@link LuceneSerializer}.
     */
    private static final class LuceneQueueValueCodec implements PendingWritesQueueCodec<PendingWriteItem> {
        @Nonnull
        private final LuceneSerializer serializer;

        private LuceneQueueValueCodec(@Nonnull LuceneSerializer serializer) {
            this.serializer = serializer;
        }

        @Nonnull
        @Override
        public byte[] encode(@Nonnull FDBRecordContext context, @Nonnull PendingWriteItem payload) {
            final long startTime = System.nanoTime();
            final byte[] value = serializer.encode(payload.toByteArray());
            context.record(LuceneEvents.Waits.WAIT_LUCENE_SERIALIZE, System.nanoTime() - startTime);
            return value;
        }

        @Nonnull
        @Override
        public PendingWritesQueueEntry<PendingWriteItem> decode(@Nonnull FDBRecordContext context, @Nonnull Tuple keyTuple, @Nonnull byte[] value) {
            final PendingWriteItem item;
            try {
                final long startTime = System.nanoTime();
                final byte[] decoded = serializer.decode(value);
                context.record(LuceneEvents.Waits.WAIT_LUCENE_DESERIALIZE, System.nanoTime() - startTime);
                item = PendingWriteItem.parseFrom(decoded);
            } catch (InvalidProtocolBufferException e) {
                throw new RecordCoreStorageException("Failed to parse queue item", e)
                        .addLogInfo(LogMessageKeys.KEY_TUPLE, keyTuple);
            }
            return new PendingWritesQueueEntry<>(keyTuple, item, item.getEnqueueTimestamp());
        }
    }

    /**
     * Thrown when the queue holds more entries than may be replayed for a query.
     */
    @SuppressWarnings("serial")
    public static final class TooManyPendingWritesException extends RecordCoreException {
        TooManyPendingWritesException(final String message, int itemCount) {
            super(message);
            addLogInfo(LuceneLogMessageKeys.MAX_ENTRIES_TO_REPLAY, itemCount);
        }
    }
}
