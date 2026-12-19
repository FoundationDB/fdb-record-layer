/*
 * LazyCursorTest.java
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

package com.apple.foundationdb.record.cursors;

import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link LazyCursor}.
 */
class LazyCursorTest {
    private static final long TIMEOUT_SECONDS = 5L;

    @Test
    void onNextAfterCloseBeforeMaterializeFails() {
        final LazyCursor<Integer> cursor =
                new LazyCursor<>(CompletableFuture.completedFuture(RecordCursor.fromList(List.of(1, 2, 3))));
        cursor.close();

        assertThatThrownBy(() -> cursor.onNext().get(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RecordCoreException.class);
    }

    @Test
    void onNextAfterCloseAfterMaterializeFails() throws Exception {
        final LazyCursor<Integer> cursor =
                new LazyCursor<>(CompletableFuture.completedFuture(RecordCursor.fromList(List.of(1, 2, 3))));
        assertThat(cursor.onNext().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get()).isEqualTo(1);
        cursor.close();

        assertThatThrownBy(() -> cursor.onNext().get(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RecordCoreException.class);
    }

    @Test
    void closeWhileOnNextPendingClosesInnerAndFails() {
        final CompletableFuture<RecordCursor<Integer>> futureCursor = new CompletableFuture<>();
        final RecordCursor<Integer> innerCursor = RecordCursor.fromList(List.of(1, 2, 3));
        final LazyCursor<Integer> cursor = new LazyCursor<>(futureCursor);
        final CompletableFuture<RecordCursorResult<Integer>> pending = cursor.onNext();
        cursor.close();
        futureCursor.complete(innerCursor);

        assertThatThrownBy(() -> pending.get(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RecordCoreException.class);
        assertThat(innerCursor.isClosed()).isTrue();
    }

    @Test
    void closeAfterMaterializeClosesInnerCursor() throws Exception {
        final RecordCursor<Integer> innerCursor = RecordCursor.fromList(List.of(1, 2, 3));
        final LazyCursor<Integer> cursor = new LazyCursor<>(CompletableFuture.completedFuture(innerCursor));
        assertThat(cursor.onNext().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get()).isEqualTo(1);
        cursor.close();

        assertThat(innerCursor.isClosed()).isTrue();
        assertThatThrownBy(() -> cursor.onNext().get(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RecordCoreException.class);
    }

    @Test
    void onNextBeforeCloseStillWorks() throws Exception {
        final LazyCursor<Integer> cursor =
                new LazyCursor<>(CompletableFuture.completedFuture(RecordCursor.fromList(List.of(1, 2, 3))));
        for (int expected = 1; expected <= 3; expected++) {
            final RecordCursorResult<Integer> result = cursor.onNext().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertThat(result.hasNext()).isTrue();
            assertThat(result.get()).isEqualTo(expected);
        }
        cursor.close();

        assertThat(cursor.isClosed()).isTrue();
    }
}
