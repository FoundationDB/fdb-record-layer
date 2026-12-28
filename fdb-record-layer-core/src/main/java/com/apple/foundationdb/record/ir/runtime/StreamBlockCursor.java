/*
 * StreamBlockCursor.java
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
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.RecordCursorVisitor;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * A cursor on the stream of a stream block. It runs one activation of the block: each call of {@link #onNext} runs the
 * block to its next yield, to a yield break, or to the end of the block, see {@link Activation#next}.
 * <ul>
 *     <li>A yield gives its value as the next element.</li>
 *     <li>A yield break with a reason stops the stream for that reason, as a cursor stops at a limit.</li>
 *     <li>A yield break without a reason, and the end of the block, end the stream.</li>
 * </ul>
 * After a stop or the end, every call of {@link #onNext} gives that result again, as a cursor of the record layer
 * does. A cursor can be read only once, so each consume of the stream opens a new one, see {@link StreamBlockValue}.
 * The continuation of each result has a byte form, from which a cursor in another run of the program starts after the
 * result, see {@link Activation}.
 */
final class StreamBlockCursor implements RecordCursor<QueryResult> {
    @Nonnull
    private final Execution execution;
    @Nonnull
    private final Activation activation;
    /**
     * The result without an element, once the stream has stopped or ended.
     */
    @Nullable
    private RecordCursorResult<QueryResult> lastResult;
    private boolean closed;

    StreamBlockCursor(@Nonnull final Execution execution, @Nonnull final Activation activation) {
        this.execution = Objects.requireNonNull(execution);
        this.activation = Objects.requireNonNull(activation);
    }

    @Nonnull
    @Override
    public CompletableFuture<RecordCursorResult<QueryResult>> onNext() {
        final RecordCursorResult<QueryResult> last = lastResult;
        if (last != null) {
            return CompletableFuture.completedFuture(last);
        }
        return activation.next().thenApply(next -> {
            if (!next.hasNext()) {
                lastResult = next;
            }
            return next;
        });
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            // the cursors of the consumes that are running when the reader of the stream stops reading it
            activation.closeCursors();
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Nonnull
    @Override
    public Executor getExecutor() {
        return execution.executor();
    }

    @Override
    public boolean accept(@Nonnull final RecordCursorVisitor visitor) {
        // the cursors of the consumes change as the block runs, so the visitor visits this cursor only
        visitor.visitEnter(this);
        return visitor.visitLeave(this);
    }
}
