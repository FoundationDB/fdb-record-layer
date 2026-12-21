/*
 * PendingWriteQueueTest.java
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

import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.MutationType;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.IsolationLevel;
import com.apple.foundationdb.record.RecordCoreArgumentException;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCoreInternalException;
import com.apple.foundationdb.record.RecordCoreStorageException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorContinuation;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.lucene.LuceneDocumentFromRecord;
import com.apple.foundationdb.record.lucene.LuceneEvents;
import com.apple.foundationdb.record.lucene.LuceneIndexExpressions;
import com.apple.foundationdb.record.lucene.LuceneIndexTypes;
import com.apple.foundationdb.record.lucene.LucenePendingWriteQueueProto;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.provider.foundationdb.FDBExceptions;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordVersion;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.SplitHelper;
import com.apple.foundationdb.record.provider.foundationdb.queue.PendingWritesQueueEntry;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.apple.test.BooleanSource;
import com.apple.test.ParameterizedTestUtils;
import com.apple.test.RandomSeedSource;
import com.apple.test.RandomizedTestUtils;
import com.apple.test.Tags;
import com.google.common.collect.Streams;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Tests for {@link PendingWriteQueue} in isolation.
 * These tests assert the functionality of the PendingWriteQueue with no other system components in play.
 */
@Tag(Tags.RequiresFDB)
class PendingWriteQueueTest extends FDBRecordStoreTestBase {
    private static final String CHARACTERS = "abcdefghijklmnopqrstuvwxyz0123456789";

    LuceneSerializer serializer;

    @BeforeEach
    void setup() {
        serializer = new LuceneSerializer(true, false, null, true);
    }

    @ParameterizedTest
    @EnumSource
    void testEnqueueAndIterate(LucenePendingWriteQueueProto.PendingWriteItem.OperationType operationType) {
        // don't deal with the "unspecified" operation type
        Assumptions.assumeFalse(operationType.equals(LucenePendingWriteQueueProto.PendingWriteItem.OperationType.OPERATION_TYPE_UNSPECIFIED));
        int incarnationValue = 0xfffff8;
        List<TestDocument> docs = createTestDocuments();

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            docs.forEach(doc -> {
                switch (operationType) {
                    case INSERT:
                        queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), incarnationValue);
                        break;
                    case DELETE:
                        queue.enqueueDelete(context, doc.getPrimaryKey(), incarnationValue);
                        break;
                    case OPERATION_TYPE_UNSPECIFIED:
                    default:
                        throw new IllegalArgumentException("Unknown operation " + operationType);
                }
            });
            commit(context);
        }

        assertQueueEntries(queue, docs, operationType);
    }

    @Test
    void testEnqueueMultipleTransactions() {
        List<TestDocument> docs = createTestDocuments();
        List<TestDocument> moreDocs = createTestDocuments();
        PendingWriteQueue queue;

        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            docs.forEach(doc -> {
                queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), 0);
            });
            commit(context);
        }

        try (FDBRecordContext context = openContext()) {
            moreDocs.forEach(doc -> {
                queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), 0);
            });
            commit(context);
        }

        assertQueueEntries(queue, Stream.concat(docs.stream(), moreDocs.stream()).collect(Collectors.toList()), LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);
    }

    @Test
    void testEnqueueAndDelete() {
        List<TestDocument> docs = createTestDocuments();
        PendingWriteQueue queue;
        int incarnationValue = 42;

        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            docs.forEach(doc -> {
                queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), incarnationValue);
            });
            assertEquals(docs.size(), context.getTimer().getCount(LuceneEvents.Counts.LUCENE_PENDING_QUEUE_WRITE));
            // the Lucene queue reports under its own events only
            assertEquals(0, context.getTimer().getCount(FDBStoreTimer.Counts.PENDING_WRITES_QUEUE_WRITE));
            commit(context);
        }

        List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries;
        try (FDBRecordContext context = openContext()) {
            entries = queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null)
                    .asList().join();
        }

        // Delete the 3rd entry
        try (FDBRecordContext context = openContext()) {
            queue.clearEntry(context, entries.get(2));
            assertEquals(1, context.getTimer().getCount(LuceneEvents.Counts.LUCENE_PENDING_QUEUE_CLEAR));
            assertEquals(0, context.getTimer().getCount(FDBStoreTimer.Counts.PENDING_WRITES_QUEUE_CLEAR));
            commit(context);
        }

        docs = new ArrayList<>(docs);
        docs.remove(2);
        assertQueueEntries(queue, docs, LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);
    }

    @Test
    void testDeleteAll() {
        List<TestDocument> docs = createTestDocuments();
        PendingWriteQueue queue;

        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            docs.forEach(doc -> {
                queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), 0);
            });
            commit(context);
        }

        List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries;
        try (FDBRecordContext context = openContext()) {
            entries = queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null)
                    .asList().join();
        }

        // Delete All
        try (FDBRecordContext context = openContext()) {
            entries.forEach(entry -> queue.clearEntry(context, entry));
            commit(context);
        }

        assertQueueEntries(queue, Collections.emptyList(), LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);
    }

    @Test
    void testIterateEmptyQueue() {
        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
        }

        assertQueueEntries(queue, Collections.emptyList(), LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);
    }

    @Test
    void testWrongValueType() {
        final LuceneDocumentFromRecord.DocumentField fieldWithWrongType =
                createField("f", 5, LuceneIndexExpressions.DocumentFieldType.STRING, true, true);

        try (FDBRecordContext context = openContext()) {
            PendingWriteQueue queue = getQueue(context);
            Assertions.assertThatThrownBy(() -> queue.enqueueInsert(context, Tuple.from(1), List.of(fieldWithWrongType), 0))
                    .isInstanceOf(ClassCastException.class);
        }
    }

    @Test
    void testUnsupportedFieldConfigType() {
        final LuceneDocumentFromRecord.DocumentField fieldWithWrongConfig =
                createField("f", 5, LuceneIndexExpressions.DocumentFieldType.INT, true, true, Map.of("Double", 5.42D));

        try (FDBRecordContext context = openContext()) {
            PendingWriteQueue queue = getQueue(context);
            Assertions.assertThatThrownBy(() -> queue.enqueueInsert(context, Tuple.from(1), List.of(fieldWithWrongConfig), 0))
                    .isInstanceOf(RecordCoreArgumentException.class);
        }
    }

    /**
     * Structural mirror of the core {@code PendingWritesQueueTest}'s
     * {@code testDrainScanAndClearDoesNotConflictWithConcurrentEnqueue}: a drain transaction
     * that reads via the cursor under {@link IsolationLevel#SNAPSHOT} and clears every observed
     * entry must NOT conflict with a concurrent enqueue. Both transactions commit cleanly and
     * the queue ends up holding only the late-arrival entry.
     *
     * <p>This documents that the Lucene-specific {@link PendingWriteQueue} shares the same
     * conflict-free drain behavior as the generalized core queue — it falls out of the shared
     * versionstamped-key + atomic-counter idioms, not from anything queue-specific.
     */
    @Test
    void testDrainScanAndClearDoesNotConflictWithConcurrentEnqueue() {
        final int incarnation = 0;
        final TestDocument seed1 = new TestDocument(primaryKey("seed-1"),
                List.of(createField("f", "s1", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));
        final TestDocument seed2 = new TestDocument(primaryKey("seed-2"),
                List.of(createField("f", "s2", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));
        final TestDocument seed3 = new TestDocument(primaryKey("seed-3"),
                List.of(createField("f", "s3", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));
        final TestDocument lateArrival = new TestDocument(primaryKey("late-arrival"),
                List.of(createField("f", "late", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            queue.enqueueInsert(context, seed1.getPrimaryKey(), seed1.getFields(), incarnation);
            queue.enqueueInsert(context, seed2.getPrimaryKey(), seed2.getFields(), incarnation);
            queue.enqueueInsert(context, seed3.getPrimaryKey(), seed3.getFields(), incarnation);
            commit(context);
        }

        // Snapshot-isolation scan so the read does NOT install a read-conflict range over the
        // queue subspace. clearEntry only writes the (known, complete) versionstamp keys it
        // already saw — those keys never collide with new versionstamps from another
        // transaction, so no write conflict either.
        ScanProperties snapshotScan = new ScanProperties(ExecuteProperties.newBuilder()
                .setReturnedRowLimit(Integer.MAX_VALUE)
                .setIsolationLevel(IsolationLevel.SNAPSHOT)
                .build());

        try (FDBRecordContext drainTx = openContext()) {
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> drained =
                    queue.getQueueCursor(drainTx, snapshotScan, null).asList().join();
            assertEquals(3, drained.size());
            for (PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem> entry : drained) {
                queue.clearEntry(drainTx, entry);
            }

            // While the drain transaction is still open, another transaction enqueues a fresh
            // entry. It must commit cleanly because enqueue never conflicts with anything.
            try (FDBRecordContext enqueueTx = openContext()) {
                queue.enqueueInsert(enqueueTx, lateArrival.getPrimaryKey(),
                        lateArrival.getFields(), incarnation);
                commit(enqueueTx);
            }

            // The drain commit must ALSO succeed — the snapshot scan installed no conflict
            // range, and clearEntry only touched the three seed keys which the concurrent
            // enqueue didn't touch.
            commit(drainTx);
        }

        // Final state: only the late-arrival entry remains.
        assertQueueEntries(queue, List.of(lateArrival),
                LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);
    }

    /**
     * End-to-end test for non-conflicting drain and enqueue.
     */
    @Test
    void testDrainAndClearMarkerConvergesUnderConcurrentEnqueue() {
        final int incarnation = 0;
        final TestDocument seed1 = new TestDocument(primaryKey("seed-1"),
                List.of(createField("f", "s1", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));
        final TestDocument seed2 = new TestDocument(primaryKey("seed-2"),
                List.of(createField("f", "s2", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));
        final TestDocument seed3 = new TestDocument(primaryKey("seed-3"),
                List.of(createField("f", "s3", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));
        final TestDocument lateArrival = new TestDocument(primaryKey("late-arrival"),
                List.of(createField("f", "late", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));

        // Set the marker (ongoing-merge indicator) and seed the queue.
        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            setMarker(context);
            queue.enqueueInsert(context, seed1.getPrimaryKey(), seed1.getFields(), incarnation);
            queue.enqueueInsert(context, seed2.getPrimaryKey(), seed2.getFields(), incarnation);
            queue.enqueueInsert(context, seed3.getPrimaryKey(), seed3.getFields(), incarnation);
            commit(context);
        }

        // Round 1: drain from queue while a concurrent enqueue commits a late arrival. The drain requests
        // FORWARD_SCAN (SERIALIZABLE), but getQueueCursor forces SNAPSHOT, so the drain commit must NOT conflict
        // with the concurrent enqueue.
        try (FDBRecordContext drainTx = openContext()) {
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> drained =
                    queue.getQueueCursor(drainTx, ScanProperties.FORWARD_SCAN, null).asList().join();
            assertEquals(3, drained.size());
            for (PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem> entry : drained) {
                queue.clearEntry(drainTx, entry);
            }
            try (FDBRecordContext enqueueTx = openContext()) {
                queue.enqueueInsert(enqueueTx, lateArrival.getPrimaryKey(), lateArrival.getFields(), incarnation);
                commit(enqueueTx);
            }
            assertDoesNotThrow(() -> commit(drainTx),
                    "the snapshot drain must commit despite a concurrent enqueue");
        }

        // The three seeds were removed; only the late arrival remains.
        assertQueueEntries(queue, List.of(lateArrival),
                LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);

        // Clearing the marker must fail now: the queue is not empty (the late arrival is still pending).
        try (FDBRecordContext clearTx = openContext()) {
            assertThrows(RecordCoreException.class, () -> clearMarkerIfQueueEmpty(clearTx, queue),
                    "the marker must not be clearable while the queue is non-empty");
        }
        try (FDBRecordContext context = openContext()) {
            assertTrue(markerExists(context), "the marker must still be set after a failed clear");
            commit(context);
        }

        // Round 2: a subsequent drain empties the queue...
        try (FDBRecordContext drainTx = openContext()) {
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> drained =
                    queue.getQueueCursor(drainTx, ScanProperties.FORWARD_SCAN, null).asList().join();
            assertEquals(1, drained.size());
            queue.clearEntry(drainTx, drained.get(0));
            commit(drainTx);
        }

        // ...and now clearing the marker succeeds.
        try (FDBRecordContext clearTx = openContext()) {
            assertDoesNotThrow(() -> clearMarkerIfQueueEmpty(clearTx, queue));
            commit(clearTx);
        }
        try (FDBRecordContext context = openContext()) {
            assertTrue(queue.isQueueEmpty(context).join(), "the queue must be empty after the second drain");
            assertFalse(markerExists(context), "the marker must be cleared once the queue is empty");
            commit(context);
        }
    }

    /** Key backing the marker that models {@code FDBDirectory}'s ongoing-merge indicator (subspace index 2). */
    @Nonnull
    private byte[] markerKey(@Nonnull FDBRecordContext context) {
        return path.toSubspace(context).subspace(Tuple.from(2)).pack();
    }

    private void setMarker(@Nonnull FDBRecordContext context) {
        context.ensureActive().set(markerKey(context), new byte[] {1});
    }

    private boolean markerExists(@Nonnull FDBRecordContext context) {
        return context.ensureActive().get(markerKey(context)).join() != null;
    }

    /**
     * Mirrors {@code FDBDirectory.clearOngoingMergeIndicatorIfQueueEmptyAsync}: clears the marker only if the
     * queue is empty, otherwise throws so the caller drains more and retries.
     */
    private void clearMarkerIfQueueEmpty(@Nonnull FDBRecordContext context, @Nonnull PendingWriteQueue queue) {
        if (!queue.isQueueEmpty(context).join()) {
            throw new RecordCoreException("Cannot clear queue usage indicator: pending write queue is not empty");
        }
        context.ensureActive().clear(markerKey(context));
    }

    /**
     * {@code isQueueEmpty} must conflict with a concurrent enqueue. A transaction that observes an empty queue
     * and then commits a close-out write (here: setting the marker) must fail if another transaction enqueued
     * into that (empty) range in the meantime - otherwise it would wrongly conclude no writes are pending.
     */
    @Test
    void testIsEmptyConflictsConcurrentEnqueue() {
        final int incarnation = 0;
        final List<TestDocument> lateArrivals = createTestDocuments();

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context); // queue starts empty
            commit(context);
        }

        try (FDBRecordContext txA = openContext()) {
            // TX_A observes the queue is empty (installs a read-conflict range over the queue subspace)...
            assertTrue(queue.isQueueEmpty(txA).join());
            // ...and marks the operation complete. A write is required, since a read-only transaction's commit
            // performs no conflict check.
            setMarker(txA);

            // While TX_A is open, TX_B enqueues into the queue and commits.
            try (FDBRecordContext txB = openContext()) {
                for (TestDocument lateArrival : lateArrivals) {
                    queue.enqueueInsert(txB, lateArrival.getPrimaryKey(), lateArrival.getFields(), incarnation);
                }
                commit(txB);
            }

            // TX_A's commit must conflict: the (empty) range it scanned was written into by TX_B.
            assertThrows(FDBExceptions.FDBStoreTransactionConflictException.class, () -> commit(txA));
        }

        // The late-arrival enqueues landed.
        assertQueueEntries(queue, lateArrivals,
                LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);
    }

    /**
     * A drain that clears every visible entry, then asserts the queue is empty and commits a close-out write,
     * must still conflict with a concurrent enqueue - otherwise it would clear the ongoing-merge marker while a
     * write slipped in behind it. The snapshot drain scan alone does not conflict (see
     * {@link #testDrainScanAndClearDoesNotConflictWithConcurrentEnqueue}); the conflict comes from the
     * {@code isQueueEmpty} close-out read.
     */
    @Test
    void testDrainThenIsEmptyConflictsConcurrentEnqueue() {
        final int incarnation = 0;
        final List<TestDocument> seeds = createTestDocuments();
        final List<TestDocument> lateArrivals = createTestDocuments();

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            for (TestDocument seed : seeds) {
                queue.enqueueInsert(context, seed.getPrimaryKey(), seed.getFields(), incarnation);
            }
            commit(context);
        }

        try (FDBRecordContext txA = openContext()) {
            // TX_A drains every entry it can see...
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries =
                    queue.getQueueCursor(txA, ScanProperties.FORWARD_SCAN, null).asList().join();
            assertEquals(seeds.size(), entries.size());
            for (PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem> entry : entries) {
                queue.clearEntry(txA, entry);
            }
            // ...then asserts the queue is now empty (installs a read-conflict range over the queue) and marks
            // the operation complete.
            assertTrue(queue.isQueueEmpty(txA).join());
            setMarker(txA); // This is not strictly necessary but is what production code is doing

            // While TX_A is open, TX_B enqueues a new item and commits.
            try (FDBRecordContext txB = openContext()) {
                for (TestDocument lateArrival : lateArrivals) {
                    queue.enqueueInsert(txB, lateArrival.getPrimaryKey(), lateArrival.getFields(), incarnation);
                }
                commit(txB);
            }

            // TX_A's commit must conflict: the range it scanned in isQueueEmpty was written into by TX_B.
            assertThrows(FDBExceptions.FDBStoreTransactionConflictException.class, () -> commit(txA));
        }

        // TX_A rolled back, so its drain never happened: the seeds plus the late arrivals are all present.
        final List<TestDocument> expected = new ArrayList<>(seeds);
        expected.addAll(lateArrivals);
        assertQueueEntries(queue, expected,
                LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);
    }

    /**
     * The happy path: a single transaction can drain and then assert emptiness.
     */
    @Test
    void testIsEmptyDoesNotConflictWithDrainerInSameTx() {
        final int incarnation = 0;
        final List<TestDocument> docs = createTestDocuments();

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            for (TestDocument document : docs) {
                queue.enqueueInsert(context, document.getPrimaryKey(), document.getFields(), incarnation);
            }
            commit(context);
        }

        try (FDBRecordContext context = openContext()) {
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries =
                    queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null).asList().join();
            assertEquals(docs.size(), entries.size());
            for (PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem> entry : entries) {
                queue.clearEntry(context, entry);
            }
            // Asserting emptiness in the same transaction that drained is fine - there is no other writer.
            assertTrue(queue.isQueueEmpty(context).join());
            commit(context);
        }

        try (FDBRecordContext context = openContext()) {
            assertTrue(queue.isQueueEmpty(context).join());
            commit(context);
        }
    }

    /**
     * Two drains that clear the same entries must not both commit.
     * Both drains clear all entries; the second commit conflicts.
     */
    @Test
    void testConcurrentDrainsOfSameEntriesConflict() {
        final int incarnation = 0;
        final List<TestDocument> seeds = createTestDocuments();

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            for (TestDocument seed : seeds) {
                queue.enqueueInsert(context, seed.getPrimaryKey(), seed.getFields(), incarnation);
            }
            commit(context);
        }

        try (FDBRecordContext txA = openContext();
                FDBRecordContext txB = openContext()) {
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entriesA =
                    queue.getQueueCursor(txA, ScanProperties.FORWARD_SCAN, null).asList().join();
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entriesB =
                    queue.getQueueCursor(txB, ScanProperties.FORWARD_SCAN, null).asList().join();
            assertEquals(seeds.size(), entriesA.size());
            assertEquals(seeds.size(), entriesB.size());

            for (PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem> entry : entriesA) {
                queue.clearEntry(txA, entry);
            }
            for (PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem> entry : entriesB) {
                queue.clearEntry(txB, entry);
            }

            // The first drain commits; the second conflicts on the entry keys it also cleared.
            commit(txA);
            assertThrows(FDBExceptions.FDBStoreTransactionConflictException.class, () -> commit(txB));
        }

        // Exactly one drain took effect: the queue is empty and the size counter did not drift below zero.
        try (FDBRecordContext context = openContext()) {
            assertTrue(queue.isQueueEmpty(context).join());
            final Long size = queue.getQueueSizeNoConflict(context).join();
            assertEquals(0L, size == null ? 0L : (long)size);
            commit(context);
        }
    }

    /**
     * Two drains that clear DISJOINT entries must both commit.
     */
    @Test
    void testConcurrentDrainsOfDisjointEntriesDoNotConflict() {
        final int incarnation = 0;
        final List<TestDocument> seeds = createTestDocuments();

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            for (TestDocument seed : seeds) {
                queue.enqueueInsert(context, seed.getPrimaryKey(), seed.getFields(), incarnation);
            }
            commit(context);
        }

        final List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries;
        try (FDBRecordContext context = openContext()) {
            entries = queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null).asList().join();
            assertEquals(seeds.size(), entries.size());
        }

        // Two drains each clear a DIFFERENT entry; both must commit.
        try (FDBRecordContext txA = openContext();
                FDBRecordContext txB = openContext()) {
            queue.clearEntry(txA, entries.get(0));
            queue.clearEntry(txB, entries.get(1));
            commit(txA);
            assertDoesNotThrow(() -> commit(txB));
        }

        // The two cleared entries are gone; the remaining entries stay.
        assertQueueEntries(queue, seeds.subList(2, seeds.size()),
                LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT);
    }

    @Test
    void testIterateWithContinuations() {
        List<TestDocument> docs = createTestDocuments();
        List<TestDocument> moreDocs = createTestDocuments();
        int incarnationValue = 0xf00ba7;

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            docs.forEach(doc -> {
                queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), incarnationValue);
            });
            moreDocs.forEach(doc -> {
                queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), incarnationValue + 1);
            });
            commit(context);
        }

        // There are 10 documents, reading with limit=4 will create 2 continuations
        List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> allResults = new ArrayList<>();
        RecordCursorContinuation continuation;

        ScanProperties scanProperties = new ScanProperties(ExecuteProperties.newBuilder()
                .setReturnedRowLimit(4)
                .setIsolationLevel(IsolationLevel.SERIALIZABLE)
                .build());

        // First iteration - 4 elements
        try (FDBRecordContext context = openContext()) {
            final RecordCursor<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> cursor = queue.getQueueCursor(context, scanProperties, null);
            final RecordCursorResult<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> lastResult = cursor.forEachResult(result -> {
                allResults.add(result.get());
            }).join();
            continuation = lastResult.getContinuation();
        }
        assertEquals(4, allResults.size());

        // Second iteration - 4 elements
        try (FDBRecordContext context = openContext()) {
            final RecordCursor<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> cursor = queue.getQueueCursor(context, scanProperties, continuation.toBytes());
            final RecordCursorResult<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> lastResult = cursor.forEachResult(result -> {
                allResults.add(result.get());
            }).join();
            continuation = lastResult.getContinuation();
        }
        assertEquals(8, allResults.size());

        // Third iteration - 2 element
        try (FDBRecordContext context = openContext()) {
            final RecordCursor<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> cursor = queue.getQueueCursor(context, scanProperties, continuation.toBytes());
            final RecordCursorResult<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> lastResult = cursor.forEachResult(result -> {
                allResults.add(result.get());
            }).join();
            continuation = lastResult.getContinuation();
        }
        assertEquals(10, allResults.size());

        // Ensure all documents show up in the results
        List<TestDocument> allDocs = Streams.concat(docs.stream(), moreDocs.stream()).collect(Collectors.toList());
        Assertions.assertThat(allResults).zipSatisfy(allDocs, (entry, doc) -> entryEquals(entry, doc, LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT));
    }

    @Test
    void testIncarnationOrdering() {
        // Make sure that the incarnation order precedes the versionStamp order in the queue.
        // This emulates copying the data to a different cluster, which may have an incompatible versionStamp. The order
        // is protected by the incarnation value (which should be higher at the destination cluster)
        PendingWriteQueue queue;

        Tuple pkA = Tuple.from("inc2-a");
        Tuple pkB = Tuple.from("inc2-b");
        Tuple pkC = Tuple.from("inc0-a");
        Tuple pkD = Tuple.from("inc0-b");
        Tuple pkE = Tuple.from("inc1-a");
        Tuple pkF = Tuple.from("inc1-b");

        List<LuceneDocumentFromRecord.DocumentField> fields =
                List.of(createField("f", "v", LuceneIndexExpressions.DocumentFieldType.STRING, false, false));

        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            // incarnation 2
            queue.enqueueInsert(context, pkA, fields, 2);
            queue.enqueueInsert(context, pkB, fields, 2);
            // incarnation 0
            queue.enqueueInsert(context, pkC, fields, 0);
            queue.enqueueInsert(context, pkD, fields, 0);
            // incarnation 1
            queue.enqueueInsert(context, pkE, fields, 1);
            queue.enqueueInsert(context, pkF, fields, 1);
            commit(context);
        }

        // Expected order: incarnation 0 (C, D), incarnation 1 (E, F), incarnation 2 (A, B)
        try (FDBRecordContext context = openContext()) {
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries =
                    queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null).asList().join();
            assertEquals(6, entries.size());
            List<Tuple> actualOrder = entries.stream()
                    .map(entry -> PendingWriteQueue.getPrimaryKey(entry.getPayload()))
                    .collect(Collectors.toList());
            assertEquals(List.of(pkC, pkD, pkE, pkF, pkA, pkB), actualOrder);
        }
    }

    @ParameterizedTest
    @BooleanSource
    void getQueueCursorWithOtherKeyShapeFails(boolean allowIncarnation) {
        // Changing the incarnation option of a non-empty queue fails the read, rather than replaying out of order
        final TestDocument doc = createTestDocuments().get(0);
        try (FDBRecordContext context = openContext()) {
            getQueue(context, serializer, !allowIncarnation).enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), 1);
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            final PendingWriteQueue queue = getQueue(context, serializer, allowIncarnation);
            Assertions.assertThatThrownBy(() -> queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null).asList().join())
                    .hasCauseInstanceOf(RecordCoreStorageException.class)
                    .hasMessageContaining("Unexpected queue key shape");
        }
    }

    @ParameterizedTest
    @BooleanSource
    void getQueueCursorOfLegacyEntriesReadsAndClearsThem(boolean allowIncarnation) {
        // Entries written by the original Lucene queue implementation stay readable and clearable
        final List<TestDocument> docs = createTestDocuments();
        try (FDBRecordContext context = openContext()) {
            docs.forEach(doc -> writeLegacyInsert(context, doc, allowIncarnation));
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            final PendingWriteQueue queue = getQueue(context, serializer, allowIncarnation);
            assertEquals(docs.size(), queue.getQueueSizeNoConflict(context).join());
            final List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries =
                    queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null).asList().join();
            Assertions.assertThat(entries).zipSatisfy(docs,
                    (entry, doc) -> entryEquals(entry, doc, LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT));
            entries.forEach(entry -> queue.clearEntry(context, entry));
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            final PendingWriteQueue queue = getQueue(context, serializer, allowIncarnation);
            assertTrue(queue.isQueueEmpty(context).join());
            assertEquals(0L, queue.getQueueSizeNoConflict(context).join());
        }
    }

    @ParameterizedTest
    @BooleanSource
    void enqueueInsertWritesLegacyFormat(boolean allowIncarnation) {
        // New entries keep the original Lucene layout, so that older versions can still read them
        final TestDocument doc = createTestDocuments().get(0);
        final int incarnation = 3;
        try (FDBRecordContext context = openContext()) {
            getQueue(context, serializer, allowIncarnation).enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), incarnation);
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            final Subspace queueSpace = queueSubspace(context);
            final List<KeyValue> keyValues = context.ensureActive().getRange(queueSpace.range()).asList().join();
            assertEquals(1, keyValues.size());
            // (incarnation?, versionstamp, unsplit record suffix)
            final Tuple key = queueSpace.unpack(keyValues.get(0).getKey());
            assertEquals(allowIncarnation ? List.of((long)incarnation, Versionstamp.class, 0L) : List.of(Versionstamp.class, 0L),
                    key.stream().map(item -> item instanceof Versionstamp ? Versionstamp.class : item).collect(Collectors.toList()));
            final LucenePendingWriteQueueProto.PendingWriteItem item;
            try {
                item = LucenePendingWriteQueueProto.PendingWriteItem.parseFrom(serializer.decode(keyValues.get(0).getValue()));
            } catch (InvalidProtocolBufferException e) {
                throw new AssertionError("stored value is not a serialized PendingWriteItem", e);
            }
            assertEquals(LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT, item.getOperationType());
            assertEquals(doc.getPrimaryKey(), Tuple.fromBytes(item.getPrimaryKey().toByteArray()));
            Assertions.assertThat(item.getFieldsList()).zipSatisfy(doc.getFields(), this::fieldEquals);
            assertEquals(1L, ByteBuffer.wrap(context.ensureActive().get(counterSubspace(context).pack()).join())
                    .order(ByteOrder.LITTLE_ENDIAN).getLong());
        }
    }

    /**
     * Write an INSERT entry exactly the way the original Lucene queue implementation did.
     */
    private void writeLegacyInsert(FDBRecordContext context, TestDocument doc, boolean allowIncarnation) {
        final LucenePendingWriteQueueProto.PendingWriteItem.Builder item = LucenePendingWriteQueueProto.PendingWriteItem.newBuilder()
                .setOperationType(LucenePendingWriteQueueProto.PendingWriteItem.OperationType.INSERT)
                .setPrimaryKey(ByteString.copyFrom(doc.getPrimaryKey().pack()))
                .setEnqueueTimestamp(System.currentTimeMillis());
        doc.getFields().forEach(field -> item.addFields(PendingWritesQueueHelper.toProtoField(field)));
        final Versionstamp versionstamp = FDBRecordVersion.incomplete(context.claimLocalVersion()).toVersionstamp();
        final Tuple key = allowIncarnation ? Tuple.from(5, versionstamp) : Tuple.from(versionstamp);
        SplitHelper.saveWithSplit(context, queueSubspace(context), key, serializer.encode(item.build().toByteArray()),
                null, true, false, false, null, null);
        context.ensureActive().mutate(MutationType.ADD, counterSubspace(context).pack(),
                ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(1).array());
    }

    @ParameterizedTest
    @BooleanSource
    void testIsQueueEmpty(boolean allowIncarnation) {
        List<TestDocument> docs = createTestDocuments();
        PendingWriteQueue queue;
        int incarnationValue = 7;

        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context, serializer, allowIncarnation);
            assertTrue(queue.isQueueEmpty(context).join());
            commit(context);
        }

        docs.forEach(doc -> {
            try (FDBRecordContext context = openContext()) {
                queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), incarnationValue);
                commit(context);
            }
            // the enqueue is finalized only after the commit. Verifying should be done with another context
            try (FDBRecordContext context = openContext()) {
                assertFalse(queue.isQueueEmpty(context).join(), "Expected isQueueEmpty to return false");
                commit(context);
            }
        });

        // clear all entries and assert empty
        List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries;
        try (FDBRecordContext context = openContext()) {
            entries = queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null)
                    .asList().join();
            for (PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem> entry: entries) {
                queue.clearEntry(context, entry);
            }
            commit(context);
        }

        try (FDBRecordContext context = openContext()) {
            assertTrue(queue.isQueueEmpty(context).join());
            commit(context);
        }
    }

    @Test
    void testFailToSerialize() {
        List<TestDocument> docs = createTestDocuments();
        LuceneSerializer failingSerializer = new FailingLuceneSerializer();
        PendingWriteQueue queue;

        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context, failingSerializer);
            final TestDocument doc = docs.get(0);
            Assertions.assertThatThrownBy(() -> queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), 0))
                    .isInstanceOf(RecordCoreInternalException.class)
                    .hasMessageContaining("Failing to encode");

            // Commit here should do nothing as the queue should still be empty
            commit(context);
        }

        try (FDBRecordContext context = openContext()) {
            assertTrue(queue.isQueueEmpty(context).join(), "Expected isQueueEmpty to return true");
            commit(context);
        }
    }

    @Test
    void testFailToDeserialize() {
        List<TestDocument> docs = createTestDocuments();
        LuceneSerializer failingSerializer = new FailingLuceneSerializer();
        PendingWriteQueue queue;
        PendingWriteQueue failingQueue;

        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context);
            failingQueue = getQueue(context, failingSerializer);
            final TestDocument doc = docs.get(0);
            // save a single doc using the good queue
            queue.enqueueInsert(context, doc.getPrimaryKey(), doc.getFields(), 0);
            commit(context);
        }

        try (FDBRecordContext context = openContext()) {
            RecordCursor<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> queueCursor = failingQueue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null);
            Assertions.assertThatThrownBy(() -> queueCursor.asList().get())
                    .hasCauseInstanceOf(RecordCoreInternalException.class)
                    .hasMessageContaining("Failing to decode");
        }
    }

    static Stream<Arguments> seedAndUseCompression() {
        return ParameterizedTestUtils.cartesianProduct(
                RandomizedTestUtils.randomSeeds(476373L, 7768884L),
                ParameterizedTestUtils.booleans("useCompression"));
    }

    @ParameterizedTest
    @MethodSource("seedAndUseCompression")
    void testLargeQueueItem(long seed, boolean useCompression) throws Exception {
        // Test that we can store large queue items with and without compression
        TestDocument docWithHugeString = createHugeDocument(new Random(seed));
        int incarnationValue = 8;

        LuceneSerializer serializerToUse;
        if (useCompression) {
            serializerToUse = serializer;
        } else {
            serializerToUse = new PassThroughLuceneSerializer();
        }
        PendingWriteQueue queue;

        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context, serializerToUse);
            // save a single doc using the appropriate serializer (should succeed since we split the records even for uncompressed)
            queue.enqueueInsert(context, docWithHugeString.getPrimaryKey(), docWithHugeString.getFields(), incarnationValue);
            commit(context);
        }

        try (FDBRecordContext context = openContext()) {
            RecordCursor<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> queueCursor = queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null);
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> list = queueCursor.asList().get();
            assertEquals(1, list.size());
            assertEquals(docWithHugeString.getFields().get(0).getValue(), list.get(0).getPayload().getFieldsList().get(0).getStringValue());
        }
    }

    @ParameterizedTest
    @RandomSeedSource({663377L, 7758893L})
    void testLargeQueueItemDelete(long seed) {
        // A split entry (>100KB) must be fully removed when clearEntry is called
        TestDocument docWithHugeString = createHugeDocument(new Random(seed));
        TestDocument normalDoc = new TestDocument(primaryKey("Normal"),
                List.of(createField("f", "small", LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));

        PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context, new PassThroughLuceneSerializer());
            queue.enqueueInsert(context, docWithHugeString.getPrimaryKey(), docWithHugeString.getFields(), 0);
            queue.enqueueInsert(context, normalDoc.getPrimaryKey(), normalDoc.getFields(), 0);
            commit(context);
        }

        List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries;
        try (FDBRecordContext context = openContext()) {
            entries = queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null).asList().join();
        }
        assertEquals(2, entries.size());

        // Delete the large entry
        try (FDBRecordContext context = openContext()) {
            queue.clearEntry(context, entries.get(0));
            commit(context);
        }

        // Only the normal doc should remain
        try (FDBRecordContext context = openContext()) {
            List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> remaining = queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null).asList().join();
            assertEquals(1, remaining.size());
            assertEquals("small", remaining.get(0).getPayload().getFieldsList().get(0).getStringValue());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void testReplayQueuedOperationsRespectsMaxEntriesToReplay(int entryCount) throws Exception {
        // Replay must succeed while the queue holds at most maxEntriesToReplay entries, and fail only when it holds more
        final int maxEntriesToReplay = 2;
        final Index index = new Index("pendingQueueIndex", field("text"), LuceneIndexTypes.LUCENE);
        final PendingWriteQueue queue;
        try (FDBRecordContext context = openContext()) {
            queue = getQueue(context, maxEntriesToReplay);
            for (int i = 0; i < entryCount; i++) {
                queue.enqueueDelete(context, primaryKey("doc-" + i), 0);
            }
            commit(context);
        }

        try (FDBRecordContext context = openContext();
                ByteBuffersDirectory directory = new ByteBuffersDirectory();
                IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
            if (entryCount > maxEntriesToReplay) {
                Assertions.assertThatThrownBy(() -> queue.replayQueuedOperations(context, writer, index).join())
                        .hasCauseInstanceOf(PendingWriteQueue.TooManyPendingWritesException.class);
            } else {
                assertDoesNotThrow(() -> queue.replayQueuedOperations(context, writer, index).join());
            }
        }
    }

    @Nonnull
    private TestDocument createHugeDocument(Random random) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0 ; i < 500_000 ; i++) {
            builder.append(CHARACTERS.charAt(random.nextInt(CHARACTERS.length())));
        }
        TestDocument docWithHugeString = new TestDocument(primaryKey("Huge"),
                List.of(createField("f", builder.toString(), LuceneIndexExpressions.DocumentFieldType.STRING, false, false)));
        return docWithHugeString;
    }

    private PendingWriteQueue getQueue(FDBRecordContext context) {
        return getQueue(context, serializer);
    }

    private PendingWriteQueue getQueue(FDBRecordContext context, LuceneSerializer serializer) {
        return getQueue(context, serializer, true);
    }

    private PendingWriteQueue getQueue(FDBRecordContext context, LuceneSerializer serializer, boolean allowIncarnation) {
        return getQueue(context, serializer, allowIncarnation, PendingWriteQueue.DEFAULT_MAX_PENDING_ENTRIES_TO_REPLAY);
    }

    private PendingWriteQueue getQueue(FDBRecordContext context, int maxEntriesToReplay) {
        return getQueue(context, serializer, true, maxEntriesToReplay);
    }

    private PendingWriteQueue getQueue(FDBRecordContext context, LuceneSerializer serializer, boolean allowIncarnation,
                                       int maxEntriesToReplay) {
        return new PendingWriteQueue(queueSubspace(context), counterSubspace(context),
                maxEntriesToReplay,
                PendingWriteQueue.DEFAULT_MAX_PENDING_QUEUE_SIZE,
                serializer, allowIncarnation);
    }

    private Subspace queueSubspace(FDBRecordContext context) {
        return path.toSubspace(context).subspace(Tuple.from(0));
    }

    private Subspace counterSubspace(FDBRecordContext context) {
        return path.toSubspace(context).subspace(Tuple.from(1));
    }

    private void assertQueueEntries(final PendingWriteQueue queue, final List<TestDocument> docs, LucenePendingWriteQueueProto.PendingWriteItem.OperationType operationType) {
        List<PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem>> entries;
        try (FDBRecordContext context = openContext()) {
            entries = queue.getQueueCursor(context, ScanProperties.FORWARD_SCAN, null)
                    .asList().join();
        }

        // Ensure the documents read match the given docs
        Assertions.assertThat(entries).zipSatisfy(docs, (entry, doc) -> entryEquals(entry, doc, operationType));
    }

    private void entryEquals(PendingWritesQueueEntry<LucenePendingWriteQueueProto.PendingWriteItem> queueEntry, TestDocument testDocument, LucenePendingWriteQueueProto.PendingWriteItem.OperationType operationType) {
        Versionstamp versionstamp = (Versionstamp)queueEntry.getKeyTuple().get(queueEntry.getKeyTuple().size() - 1);
        assertTrue(versionstamp.isComplete());
        assertTrue(queueEntry.getEnqueueTimestamp() > 0);
        assertEquals(testDocument.getPrimaryKey(), PendingWriteQueue.getPrimaryKey(queueEntry.getPayload()));
        assertEquals(operationType, queueEntry.getPayload().getOperationType());
        if (operationType.equals(LucenePendingWriteQueueProto.PendingWriteItem.OperationType.DELETE)) {
            assertTrue(queueEntry.getPayload().getFieldsList().isEmpty());
        } else {
            Assertions.assertThat(queueEntry.getPayload().getFieldsList()).zipSatisfy(
                    testDocument.getFields(),
                    (entryField, docField) -> fieldEquals(entryField, docField));
        }
    }

    private void fieldEquals(LucenePendingWriteQueueProto.DocumentField entryField, LuceneDocumentFromRecord.DocumentField docField) {
        assertEquals(docField.getFieldName(), entryField.getFieldName());
        Object entryValue = assertType(entryField, docField.getType());
        assertEquals(docField.getValue(), entryValue);
        assertEquals(docField.isSorted(), entryField.getSorted());
        assertEquals(docField.isStored(), entryField.getStored());
        Map<String, Object> entryFieldConfigs = convertToObjects(entryField.getFieldConfigsMap());
        assertEquals(docField.getFieldConfigs(), entryFieldConfigs);
    }

    private Map<String, Object> convertToObjects(Map<String, LucenePendingWriteQueueProto.FieldConfigValue> fieldConfigsMap) {
        Map<String, Object> result = new HashMap<>(fieldConfigsMap.size());
        fieldConfigsMap.forEach((key, value) -> {
            switch (value.getValueCase()) {
                case INT_VALUE:
                    result.put(key, value.getIntValue());
                    break;
                case BOOLEAN_VALUE:
                    result.put(key, value.getBooleanValue());
                    break;
                case STRING_VALUE:
                    result.put(key, value.getStringValue());
                    break;
                default:
                    fail("Unknown type");
            }
        });
        return result;
    }

    private Object assertType(LucenePendingWriteQueueProto.DocumentField entryField, LuceneIndexExpressions.DocumentFieldType type) {
        switch (type) {
            case INT:
                assertTrue(entryField.hasIntValue());
                return entryField.getIntValue();
            case LONG:
                assertTrue(entryField.hasLongValue());
                return entryField.getLongValue();
            case DOUBLE:
                assertTrue(entryField.hasDoubleValue());
                return entryField.getDoubleValue();
            case BOOLEAN:
                assertTrue(entryField.hasBooleanValue());
                return entryField.getBooleanValue();
            case STRING:
                assertTrue(entryField.hasStringValue());
                return entryField.getStringValue();
            case TEXT:
                assertTrue(entryField.hasTextValue());
                return entryField.getTextValue();
            default:
                fail("Unknown type");
        }
        return null;
    }

    private List<TestDocument> createTestDocuments() {
        TestDocument docWithNoFields = new TestDocument(primaryKey("No Fields"),
                Collections.emptyList());

        TestDocument docWithOneFields = new TestDocument(primaryKey("One Field"),
                List.of(createField("f0", 5, LuceneIndexExpressions.DocumentFieldType.INT, true, true)));

        TestDocument docWithMultipleFields = new TestDocument(primaryKey("Multiple Fields"),
                List.of(
                        createField("f1", 5, LuceneIndexExpressions.DocumentFieldType.INT, true, true),
                        createField("f2", "Hello", LuceneIndexExpressions.DocumentFieldType.STRING, false, false),
                        createField("f3", true, LuceneIndexExpressions.DocumentFieldType.BOOLEAN, true, false)));

        Map<String, Object> m1 = Map.of("1", 1);
        Map<String, Object> m2 = Map.of("2", 2, "str", "str");
        Map<String, Object> m3 = Map.of("3", 3, "string", "string", "bool", true);
        TestDocument docWithAllFieldTypes = new TestDocument(primaryKey("Many Fields"),
                List.of(
                        createField("int field", 5, LuceneIndexExpressions.DocumentFieldType.INT, true, true, m1),
                        createField("str field", "Hello", LuceneIndexExpressions.DocumentFieldType.STRING, false, false, m2),
                        createField("bool field", true, LuceneIndexExpressions.DocumentFieldType.BOOLEAN, true, false, m3),
                        createField("text field", "some text", LuceneIndexExpressions.DocumentFieldType.TEXT, false, true, m3),
                        createField("long field", 6L, LuceneIndexExpressions.DocumentFieldType.LONG, true, false),
                        createField("double field", 3.14D, LuceneIndexExpressions.DocumentFieldType.DOUBLE, true, true)));

        Random random = new Random();
        TestDocument hugeDoc = createHugeDocument(random);

        return List.of(docWithNoFields, docWithOneFields, docWithMultipleFields, hugeDoc, docWithAllFieldTypes);
    }

    @Nonnull
    private static Tuple primaryKey(String text) {
        return Tuple.from(text, System.nanoTime());
    }

    private LuceneDocumentFromRecord.DocumentField createField(
            String fieldName, Object fieldValue, LuceneIndexExpressions.DocumentFieldType fieldType,
            boolean stored, boolean sorted) {
        return createField(fieldName, fieldValue, fieldType, stored, sorted, Collections.emptyMap());
    }

    private LuceneDocumentFromRecord.DocumentField createField(
            String fieldName, Object fieldValue, LuceneIndexExpressions.DocumentFieldType fieldType,
            boolean stored, boolean sorted, Map<String, Object> fieldConfigs) {

        return new LuceneDocumentFromRecord.DocumentField(
                fieldName, fieldValue, fieldType,
                stored, sorted, fieldConfigs);
    }

    private static final class TestDocument {
        private final Tuple primaKey;
        private final List<LuceneDocumentFromRecord.DocumentField> fields;

        private TestDocument(Tuple primaKey, final List<LuceneDocumentFromRecord.DocumentField> fields) {
            this.primaKey = primaKey;
            this.fields = fields;
        }

        public Tuple getPrimaryKey() {
            return primaKey;
        }

        public List<LuceneDocumentFromRecord.DocumentField> getFields() {
            return fields;
        }
    }

    private static class FailingLuceneSerializer extends LuceneSerializer {
        public FailingLuceneSerializer() {
            super(true, false, null, true);
        }

        @Nullable
        @Override
        public byte[] encode(@Nullable final byte[] data) {
            throw new RecordCoreInternalException("Failing to encode");
        }

        @Nullable
        @Override
        public byte[] decode(@Nullable final byte[] data) {
            throw new RecordCoreInternalException("Failing to decode");
        }
    }

    private static class PassThroughLuceneSerializer extends LuceneSerializer {
        public PassThroughLuceneSerializer() {
            super(true, false, null, true);
        }

        @Nullable
        @Override
        public byte[] encode(@Nullable final byte[] data) {
            return data;
        }

        @Nullable
        @Override
        public byte[] decode(@Nullable final byte[] data) {
            return data;
        }
    }
}
