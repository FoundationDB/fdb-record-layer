/*
 * StreamBlockValue.java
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

package com.apple.foundationdb.record.ir.runtime;

import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.ir.fragments.IResolvedStreamBlockFragment;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;

/**
 * The value of a stream block: the stream block fragment and the values of its captures, which the interpreter copies
 * when it evaluates the stream block expression, as for a closure, see {@link ClosureValue}. A variable is immutable,
 * so the copies always have the values of the variables. Each consume of the stream opens a new cursor, see
 * {@link StreamBlockCursor}, which runs the block with these values from its start, or from the position of a
 * continuation, see {@link Activation}. So a stream can be consumed more than once.
 */
final class StreamBlockValue implements StreamValue {
    @Nonnull
    private final IResolvedStreamBlockFragment streamBlock;
    /**
     * The values of the captures, in the order of the captures of the stream block. The list accepts {@code null}.
     */
    @Nonnull
    private final List<Object> captures;

    StreamBlockValue(@Nonnull final IResolvedStreamBlockFragment streamBlock, @Nonnull final List<Object> captures) {
        this.streamBlock = Objects.requireNonNull(streamBlock);
        this.captures = Objects.requireNonNull(captures);
    }

    @Nonnull
    @Override
    public RecordCursor<QueryResult> open(@Nonnull final Execution execution, @Nullable final byte[] continuation) {
        return new StreamBlockCursor(execution,
                Activation.ofStreamBlock(execution, streamBlock, captures, continuation));
    }

    @Nonnull
    @Override
    public String toString() {
        return "StreamBlockValue[streamBlock=" + streamBlock + ", captures=" + captures + "]";
    }
}
