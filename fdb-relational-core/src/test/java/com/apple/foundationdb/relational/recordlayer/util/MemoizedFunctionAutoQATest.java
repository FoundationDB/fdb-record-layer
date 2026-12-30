/*
 * MemoizedFunctionAutoQATest.java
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

package com.apple.foundationdb.relational.recordlayer.util;

import com.google.common.base.Function;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class MemoizedFunctionAutoQATest {

    @Test
    void concurrentCallsComputeOncePerKey() throws Exception {
        // many threads racing on the same small key set must invoke the underlying function once per key
        final var counts = new ConcurrentHashMap<Integer, AtomicInteger>();
        final Function<Integer, String> memoized = MemoizedFunction.memoize(i -> {
            counts.computeIfAbsent(i, k -> new AtomicInteger()).incrementAndGet();
            return "v" + i;
        });
        final int threads = 16;
        final ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            final var start = new CountDownLatch(1);
            final List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(CompletableFuture.runAsync(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                    for (int i = 0; i < 1000; i++) {
                        assertEquals("v" + (i % 50), memoized.apply(i % 50));
                    }
                }, executor));
            }
            start.countDown();
            CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0])).get(60, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
        assertEquals(50, counts.size());
        counts.forEach((k, v) -> assertEquals(1, v.get(), "key " + k));
    }

    @Test
    void exceptionIsPropagatedAndNotCached() {
        // a failing computation propagates its exception and a later successful call is cached
        final var calls = new AtomicInteger();
        final Function<Integer, Integer> memoized = MemoizedFunction.memoize(i -> {
            if (calls.incrementAndGet() == 1) {
                throw new IllegalArgumentException("first call fails");
            }
            return i + 1;
        });
        final var ex = assertThrows(IllegalArgumentException.class, () -> memoized.apply(1));
        assertEquals("first call fails", ex.getMessage());
        assertEquals(2, memoized.apply(1));
        assertEquals(2, memoized.apply(1));
        assertEquals(2, calls.get());
    }

    @Test
    void separateMemoizationsHaveIndependentCaches() {
        // two memoize() calls on the same function do not share their caches, and cached results are identical objects
        final var calls = new AtomicInteger();
        final Function<Integer, Object> underlying = i -> {
            calls.incrementAndGet();
            return new Object();
        };
        final Function<Integer, Object> first = MemoizedFunction.memoize(underlying);
        final Function<Integer, Object> second = MemoizedFunction.memoize(underlying);
        final Object a = first.apply(7);
        assertSame(a, first.apply(7));
        final Object b = second.apply(7);
        assertSame(b, second.apply(7));
        assertEquals(2, calls.get());
    }
}
