/*
 * PendingWritesQueueCodec.java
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
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;

/**
 * Converts the payloads of a {@link PendingWritesQueue} to and from the bytes stored for each entry. The codec owns
 * the on-disk value format, which lets queues with different formats share the same storage logic.
 *
 * @param <T> the payload message type
 * @see AnyPayloadCodec
 */
@API(API.Status.INTERNAL)
public interface PendingWritesQueueCodec<T extends Message> {
    /**
     * Encode a payload into the value stored for a new queue entry.
     *
     * @param context the transaction the entry is written in
     * @param payload the payload to encode
     * @return the bytes to store
     */
    @Nonnull
    byte[] encode(@Nonnull FDBRecordContext context, @Nonnull T payload);

    /**
     * Decode a stored value into a queue entry.
     *
     * @param context the transaction the entry is read in
     * @param keyTuple the entry's key within the queue subspace
     * @param value the stored bytes
     * @return the decoded entry
     */
    @Nonnull
    PendingWritesQueueEntry<T> decode(@Nonnull FDBRecordContext context, @Nonnull Tuple keyTuple, @Nonnull byte[] value);
}
