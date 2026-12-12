/*
 * MultiStageCache.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2026 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.recordlayer.query.cache;

import com.apple.foundationdb.annotation.API;
import com.google.common.base.Ticker;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * A cache of caches of caches that employs LRU and TTL expiration policies: a main (primary) cache, secondary caches
 * and tertiary caches, all {@link com.github.benmanes.caffeine.cache.Caffeine} caches.
 *
 * <p>Items stored in the primary cache expire a duration after they were last read (see {@link Builder#setTtl(long)}).
 * Items stored in the secondary and tertiary caches expire a duration after they were written (see
 * {@link Builder#setSecondaryTtl(long)} and {@link Builder#setTertiaryTtl(long)}). If a cache reaches its maximum
 * capacity (see {@link Builder#setSize(int)}, {@link Builder#setSecondarySize(int)} and
 * {@link Builder#setTertiarySize(int)}), an LRU policy evicts the oldest item.
 * <pre>
 * {@code
 *  +---+-------------------+
 *  |   | +---+---+---+---+ |
 *  |   | |   | +---+---+ | |
 *  | K | | S | | T | V | | |
 *  |   | |   | +---+---+ | |
 *  |   | +---+---+---+---+ |
 *  +---+---- ^ ----^-------+
 *     ^      |     |
 *     |      |     +--- Tertiary Cache
 *     |      +--------- Secondary Cache
 *     +---------------- Main Cache
 * }
 * </pre>
 *
 * <p>This is the four-level {@link AvailabilityAwareMultiStageCache} with {@link AvailabilityPolicy#unrestricted()}:
 * every secondary entry has a single availability entry, {@link AvailabilityPolicy.Unrestricted#ANY}, which holds the
 * secondary entry's tertiary cache.
 *
 * @param <K> The type of the primary cache key.
 * @param <S> The type of the secondary cache key.
 * @param <T> The type of the tertiary cache key.
 * @param <V> The value stored in the tertiary cache.
 */
@API(API.Status.EXPERIMENTAL)
public class MultiStageCache<K, S, T, V> extends AvailabilityAwareMultiStageCache<K, S, AvailabilityPolicy.Unrestricted, T, V> {

    /**
     * The availability level of a three-level cache holds a single entry per secondary entry.
     */
    private static final int AVAILABILITY_SIZE = 1;

    @SuppressWarnings("PMD.ExcessiveParameterList") // mirrors the builder, one parameter per setting
    protected MultiStageCache(int size,
                              int secondarySize,
                              int tertiarySize,
                              long ttl,
                              TimeUnit ttlTimeUnit,
                              long secondaryTtl,
                              TimeUnit secondaryTtlTimeUnit,
                              long tertiaryTtl,
                              TimeUnit tertiaryTtlTimeUnit,
                              @Nullable final Executor executor,
                              @Nullable final Executor secondaryExecutor,
                              @Nullable final Executor tertiaryExecutor,
                              @Nullable final Ticker ticker) {
        super(AvailabilityPolicy.unrestricted(), size, secondarySize, AVAILABILITY_SIZE, tertiarySize, ttl, ttlTimeUnit,
                secondaryTtl, secondaryTtlTimeUnit, tertiaryTtl, tertiaryTtlTimeUnit, executor, secondaryExecutor,
                tertiaryExecutor, ticker);
    }

    /**
     * Builder of a {@link MultiStageCache}.
     *
     * @param <K> the type of the primary cache key
     * @param <S> the type of the secondary cache key
     * @param <T> the type of the tertiary cache key
     * @param <V> the type of the cached values
     * @param <B> the type of the builder itself
     */
    public abstract static class Builder<K, S, T, V, B extends Builder<K, S, T, V, B>>
            extends AvailabilityAwareMultiStageCache.Builder<K, S, AvailabilityPolicy.Unrestricted, T, V, B> {

        @Nonnull
        @Override
        public MultiStageCache<K, S, T, V> build() {
            return new MultiStageCache<>(size, secondarySize, tertiarySize, ttl, ttlTimeUnit, secondaryTtl,
                    secondaryTtlTimeUnit, tertiaryTtl, tertiaryTtlTimeUnit, executor, secondaryExecutor,
                    tertiaryExecutor, ticker);
        }
    }

    /**
     * The concrete builder returned by {@link #newMultiStageCacheBuilder()}.
     *
     * @param <K> the type of the primary cache key
     * @param <S> the type of the secondary cache key
     * @param <T> the type of the tertiary cache key
     * @param <V> the type of the cached values
     */
    public static class MultiStageCacheBuilder<K, S, T, V> extends Builder<K, S, T, V, MultiStageCacheBuilder<K, S, T, V>> {
        @Nonnull
        @Override
        protected MultiStageCacheBuilder<K, S, T, V> self() {
            return this;
        }
    }

    @Nonnull
    public static <K, S, T, V> MultiStageCacheBuilder<K, S, T, V> newMultiStageCacheBuilder() {
        return new MultiStageCacheBuilder<>();
    }
}
