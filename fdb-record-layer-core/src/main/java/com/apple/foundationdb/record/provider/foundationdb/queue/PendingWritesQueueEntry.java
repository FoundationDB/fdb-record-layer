/*
 * PendingWritesQueueEntry.java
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
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * A single entry returned by
 * {@link PendingWritesQueue#getQueueCursor(FDBRecordContext, ScanProperties, byte[])}.
 * Wraps the queue key (needed for {@link PendingWritesQueue#clearEntry}) and the decoded payload.
 *
 * <p>The key is {@code (incarnation, versionstamp)}, or {@code (versionstamp)} for a queue that is not keyed by
 * incarnation.
 *
 * @param <T> the payload message type of the queue that produced this entry
 */
@API(API.Status.INTERNAL)
public final class PendingWritesQueueEntry<T extends Message> {
    @Nonnull
    private final Tuple keyTuple;
    @Nonnull
    private final T payload;
    private final long enqueueTimestamp;

    public PendingWritesQueueEntry(@Nonnull Tuple keyTuple, @Nonnull T payload, long enqueueTimestamp) {
        this.keyTuple = keyTuple;
        this.payload = payload;
        this.enqueueTimestamp = enqueueTimestamp;
    }

    @Nonnull
    public Tuple getKeyTuple() {
        return keyTuple;
    }

    /**
     * Returns the incarnation the entry was enqueued with.
     *
     * @return the incarnation, or {@code null} if the queue is not keyed by incarnation
     */
    @Nullable
    public Integer getIncarnation() {
        return keyTuple.size() == 2 ? (int)keyTuple.getLong(0) : null;
    }

    public long getEnqueueTimestamp() {
        return enqueueTimestamp;
    }

    @Nonnull
    public T getPayload() {
        return payload;
    }
}
