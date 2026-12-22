/*
 * AnyPayloadCodec.java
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
import com.apple.foundationdb.record.PendingWritesQueueProto;
import com.apple.foundationdb.record.RecordCoreStorageException;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;

/**
 * The default {@link PendingWritesQueueCodec}: stores each payload in a versioned
 * {@link PendingWritesQueueProto.PendingWriteItem} envelope, wrapped in a {@link Any}.
 *
 * <p>On read, the codec verifies that the stored payload type matches the bound message class, rejecting mismatches
 * with a {@link RecordCoreStorageException}. Entries whose envelope version is newer than {@link #CURRENT_VERSION}
 * are rejected as well, allowing forward migrations to evolve the payload safely.
 *
 * @param <T> the payload message type
 */
@API(API.Status.INTERNAL)
public final class AnyPayloadCodec<T extends Message> implements PendingWritesQueueCodec<T> {
    /**
     * Current version of the on-disk entry envelope. Increment when changing the proto schema in a way readers must
     * distinguish. Readers reject entries whose stored version exceeds this constant.
     */
    public static final int CURRENT_VERSION = 1;

    @Nonnull
    private final Class<T> payloadClass;

    /**
     * Create a codec for the given payload type.
     *
     * @param payloadClass class of the payload message type, used to verify and unpack the payload on read
     */
    public AnyPayloadCodec(@Nonnull Class<T> payloadClass) {
        this.payloadClass = payloadClass;
    }

    @Nonnull
    @Override
    public byte[] encode(@Nonnull FDBRecordContext context, @Nonnull T payload) {
        return PendingWritesQueueProto.PendingWriteItem.newBuilder()
                .setVersion(CURRENT_VERSION)
                .setPayload(Any.pack(payload))
                .setEnqueueTimestamp(System.currentTimeMillis())
                .build()
                .toByteArray();
    }

    @Nonnull
    @Override
    public PendingWritesQueueEntry<T> decode(@Nonnull FDBRecordContext context, @Nonnull Tuple keyTuple, @Nonnull byte[] value) {
        final PendingWritesQueueProto.PendingWriteItem item;
        try {
            item = PendingWritesQueueProto.PendingWriteItem.parseFrom(value);
        } catch (InvalidProtocolBufferException ex) {
            throw new RecordCoreStorageException("Failed to parse pending writes queue entry", ex)
                    .addLogInfo(LogMessageKeys.KEY_TUPLE, keyTuple);
        }
        if (item.getVersion() > CURRENT_VERSION) {
            throw new RecordCoreStorageException("Pending writes queue entry version is newer than this reader supports")
                    .addLogInfo(LogMessageKeys.VERSION, CURRENT_VERSION)
                    .addLogInfo(LogMessageKeys.STORED_VERSION, item.getVersion())
                    .addLogInfo(LogMessageKeys.KEY_TUPLE, keyTuple);
        }
        final Any storedPayload = item.getPayload();
        // Any#is compares the stored type URL to the one derived from the bound class. Reporting both URLs here gives
        // better diagnostics than the failure that unpack would raise.
        if (!storedPayload.is(payloadClass)) {
            throw new RecordCoreStorageException("Pending writes queue entry payload type does not match the queue's bound type")
                    .addLogInfo(LogMessageKeys.KEY_TUPLE, keyTuple)
                    .addLogInfo(LogMessageKeys.EXPECTED_TYPE, payloadClass.getName())
                    .addLogInfo(LogMessageKeys.ACTUAL_TYPE, storedPayload.getTypeUrl());
        }
        final T payload;
        try {
            payload = storedPayload.unpack(payloadClass);
        } catch (InvalidProtocolBufferException ex) {
            throw new RecordCoreStorageException("Failed to unpack pending writes queue entry payload", ex)
                    .addLogInfo(LogMessageKeys.KEY_TUPLE, keyTuple)
                    .addLogInfo(LogMessageKeys.EXPECTED_TYPE, payloadClass.getName());
        }
        return new PendingWritesQueueEntry<>(keyTuple, payload, item.getEnqueueTimestamp());
    }
}
