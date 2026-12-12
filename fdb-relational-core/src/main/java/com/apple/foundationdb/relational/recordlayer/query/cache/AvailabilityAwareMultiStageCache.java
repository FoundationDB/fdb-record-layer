/*
 * AvailabilityAwareMultiStageCache.java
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

package com.apple.foundationdb.relational.recordlayer.query.cache;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.util.pair.NonnullPair;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.metrics.MetricCollector;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.util.Assert;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.MapMaker;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/**
 * A four-level cache: a main (primary) cache of secondary caches, each secondary entry holding an availability cache
 * whose entries are tertiary caches. All levels are {@link Caffeine} caches with LRU and TTL expiration policies.
 * <pre>
 * {@code
 *  +---+---------------------------+
 *  |   | +---+-------------------+ |
 *  |   | |   | +---+-----------+ | |
 *  | K | | S | | A | +---+---+ | | |
 *  |   | |   | |   | | T | V | | | |
 *  |   | |   | |   | +---+---+ | | |
 *  |   | |   | +---+-----------+ | |
 *  |   | +---+-------------------+ |
 *  +---+---- ^ ----^------^--------+
 *     ^      |     |      |
 *     |      |     |      +--- Tertiary Cache
 *     |      |     +---------- Availability Cache
 *     |      +---------------- Secondary Cache
 *     +----------------------- Main Cache
 * }
 * </pre>
 *
 * <p>The availability level is decided by an {@link AvailabilityPolicy}. A lookup's availability key is its
 * environment restricted to the scope of the secondary entry. When an availability key is looked up for the first
 * time, its tertiary cache is filled with every value already cached under the same secondary entry that may serve
 * it ({@link AvailabilityPolicy#canServe}); and a value produced under one availability key is added to every other
 * existing availability entry it may serve. Values are shared by reference across availability entries. With
 * {@link AvailabilityPolicy#unrestricted()} there is a single availability key and the cache behaves as a
 * three-level cache; see {@link MultiStageCache}.
 *
 * <p>Items in the main cache expire a duration after they were last read ({@link Builder#setTtl(long)}); items in the
 * secondary and tertiary caches expire a duration after they were written ({@link Builder#setSecondaryTtl(long)},
 * {@link Builder#setTertiaryTtl(long)}). Availability entries have no TTL of their own: one is removed once its
 * tertiary cache is empty. When a level reaches its maximum size, an LRU policy evicts the oldest item.
 *
 * @param <K> the type of the primary cache key
 * @param <S> the type of the secondary cache key
 * @param <A> the type of the availability cache key
 * @param <T> the type of the tertiary cache key
 * @param <V> the type of the cached values
 */
@API(API.Status.EXPERIMENTAL)
public class AvailabilityAwareMultiStageCache<K, S, A, T, V> extends AbstractCache<K, S, T, V> {

    @Nonnull
    private final AvailabilityPolicy<A, V> availabilityPolicy;

    @Nonnull
    private final Cache<K, Cache<S, SecondaryEntry<A, T, V>>> mainCache;

    private final AtomicInteger pendingPrimaryLruEvictions = new AtomicInteger(0);
    private final AtomicInteger pendingSecondaryLruEvictions = new AtomicInteger(0);
    private final AtomicInteger pendingAvailabilityLruEvictions = new AtomicInteger(0);
    private final AtomicInteger pendingTertiaryLruEvictions = new AtomicInteger(0);

    private final int secondarySize;
    private final int availabilitySize;
    private final int tertiarySize;

    private final long secondaryTtl;
    private final long tertiaryTtl;

    @Nonnull
    private final TimeUnit secondaryTtlTimeUnit;
    @Nonnull
    private final TimeUnit tertiaryTtlTimeUnit;

    @Nullable
    private final Executor secondaryExecutor;
    @Nullable
    private final Executor tertiaryExecutor;

    @Nullable
    private final Ticker ticker;

    @SuppressWarnings("PMD.ExcessiveParameterList") // mirrors the builder, one parameter per setting
    protected AvailabilityAwareMultiStageCache(@Nonnull final AvailabilityPolicy<A, V> availabilityPolicy,
                                               int size,
                                               int secondarySize,
                                               int availabilitySize,
                                               int tertiarySize,
                                               long ttl,
                                               @Nonnull final TimeUnit ttlTimeUnit,
                                               long secondaryTtl,
                                               @Nonnull final TimeUnit secondaryTtlTimeUnit,
                                               long tertiaryTtl,
                                               @Nonnull final TimeUnit tertiaryTtlTimeUnit,
                                               @Nullable final Executor executor,
                                               @Nullable final Executor secondaryExecutor,
                                               @Nullable final Executor tertiaryExecutor,
                                               @Nullable final Ticker ticker) {
        Assert.thatUnchecked(size > 0, ErrorCode.INTERNAL_ERROR, "Invalid cache size '%d'", size);
        Assert.thatUnchecked(secondarySize > 0, ErrorCode.INTERNAL_ERROR, "Invalid secondary cache size '%d'", secondarySize);
        Assert.thatUnchecked(availabilitySize > 0, ErrorCode.INTERNAL_ERROR, "Invalid availability cache size '%d'", availabilitySize);
        Assert.thatUnchecked(tertiarySize > 0, ErrorCode.INTERNAL_ERROR, "Invalid tertiary cache size '%d'", tertiarySize);
        Assert.thatUnchecked(ttl > 0, ErrorCode.INTERNAL_ERROR, "Invalid cache ttl '%d'", ttl);
        Assert.thatUnchecked(secondaryTtl > 0, ErrorCode.INTERNAL_ERROR, "Invalid secondary cache ttl '%d'", secondaryTtl);
        Assert.thatUnchecked(tertiaryTtl > 0, ErrorCode.INTERNAL_ERROR, "Invalid tertiary cache ttl '%d'", tertiaryTtl);

        this.availabilityPolicy = availabilityPolicy;
        final var mainCacheBuilder = Caffeine.newBuilder().recordStats().maximumSize(size);
        mainCacheBuilder.expireAfterAccess(Duration.of(ttl, ttlTimeUnit.toChronoUnit()));
        mainCacheBuilder.removalListener((RemovalListener<K, Cache<S, SecondaryEntry<A, T, V>>>) (k, v, cause) -> {
            if (cause == RemovalCause.SIZE) {
                pendingPrimaryLruEvictions.incrementAndGet();
            }
        });
        if (executor != null) {
            mainCacheBuilder.executor(executor);
        }
        if (ticker != null) {
            mainCacheBuilder.ticker(ticker::read);
        }
        mainCache = mainCacheBuilder.build();

        this.secondarySize = secondarySize;
        this.secondaryTtl = secondaryTtl;
        this.secondaryTtlTimeUnit = secondaryTtlTimeUnit;
        this.secondaryExecutor = secondaryExecutor;
        this.availabilitySize = availabilitySize;
        this.tertiarySize = tertiarySize;
        this.tertiaryTtl = tertiaryTtl;
        this.tertiaryTtlTimeUnit = tertiaryTtlTimeUnit;
        this.tertiaryExecutor = tertiaryExecutor;
        this.ticker = ticker;
    }

    @Nonnull
    public AvailabilityPolicy<A, V> getAvailabilityPolicy() {
        return availabilityPolicy;
    }

    /**
     * Looks up a value with an unrestricted environment; see
     * {@link #reduce(Object, Object, Object, Object, Supplier, Function, Reducer, MetricCollector)}.
     */
    @Nonnull
    @Override
    public V reduce(@Nonnull final K key,
                    @Nonnull final S secondaryKey,
                    @Nonnull final T tertiaryKey,
                    @Nonnull final Supplier<NonnullPair<T, V>> tertiaryKeyValueSupplier,
                    @Nonnull final Function<V, V> valueWithEnvironmentDecorator,
                    @Nonnull final Reducer<T, V> reducer,
                    @Nonnull final MetricCollector metricCollector) {
        return reduce(key, secondaryKey, null, tertiaryKey, tertiaryKeyValueSupplier, valueWithEnvironmentDecorator,
                reducer, metricCollector);
    }

    /**
     * Gets a value from the cache, or produces and stores one. The primary and secondary keys select a secondary
     * entry; {@code environment}, restricted to that entry's scope, selects its availability entry; and
     * {@code reducer} resolves {@code tertiaryKey} against the availability entry's tertiary cache.
     *
     * @param key the primary key
     * @param secondaryKey the secondary key
     * @param environment the environment of the lookup, or {@code null} for an unrestricted environment
     * @param tertiaryKey the tertiary key
     * @param tertiaryKeyValueSupplier supplies a tertiary key and value when the lookup yields nothing
     * @param valueWithEnvironmentDecorator decorates a value found in the cache, preparing it for execution
     * @param reducer resolves the lookup against the tertiary cache
     * @param metricCollector collects the events of the lookup
     * @return the value the lookup resolves to
     */
    @Nonnull
    public V reduce(@Nonnull final K key,
                    @Nonnull final S secondaryKey,
                    @Nullable final A environment,
                    @Nonnull final T tertiaryKey,
                    @Nonnull final Supplier<NonnullPair<T, V>> tertiaryKeyValueSupplier,
                    @Nonnull final Function<V, V> valueWithEnvironmentDecorator,
                    @Nonnull final Reducer<T, V> reducer,
                    @Nonnull final MetricCollector metricCollector) {
        metricCollector.increment(RelationalMetric.RelationalCount.PLAN_CACHE_PRIMARY_LRU_EVICTION, pendingPrimaryLruEvictions.getAndSet(0));
        metricCollector.increment(RelationalMetric.RelationalCount.PLAN_CACHE_SECONDARY_LRU_EVICTION, pendingSecondaryLruEvictions.getAndSet(0));
        metricCollector.increment(RelationalMetric.RelationalCount.PLAN_CACHE_AVAILABILITY_LRU_EVICTION, pendingAvailabilityLruEvictions.getAndSet(0));
        metricCollector.increment(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_LRU_EVICTION, pendingTertiaryLruEvictions.getAndSet(0));
        final Cache<S, SecondaryEntry<A, T, V>> secondaryCache = mainCache.get(key, newKey -> {
            metricCollector.increment(RelationalMetric.RelationalCount.PLAN_CACHE_PRIMARY_MISS);
            return newSecondaryCache(key);
        });

        SecondaryEntry<A, T, V> secondaryEntry = secondaryCache.getIfPresent(secondaryKey);
        if (secondaryEntry == null) {
            final A fixedScope = availabilityPolicy.fixedScope();
            if (fixedScope == null) {
                return reduceForUnknownScope(secondaryCache, secondaryKey, environment, tertiaryKey,
                        tertiaryKeyValueSupplier, valueWithEnvironmentDecorator, reducer, metricCollector);
            }
            secondaryEntry = secondaryCache.get(secondaryKey, newKey -> {
                metricCollector.increment(RelationalMetric.RelationalCount.PLAN_CACHE_SECONDARY_MISS);
                return new SecondaryEntry<>(fixedScope, newAvailabilityCache(secondaryCache, secondaryKey));
            });
        }

        final SecondaryEntry<A, T, V> entry = secondaryEntry;
        final A availabilityKey = availabilityPolicy.keyOf(environment, entry.scope);
        final Cache<T, V> tertiaryCache = availabilityCache(entry, availabilityKey, metricCollector);

        // The reducer decides whether to produce a value; a produced value is registered once the reducer has stored it.
        final List<NonnullPair<T, V>> produced = new ArrayList<>(1);
        final V result = reducer.reduce(tertiaryCache.asMap(), tertiaryKey, () -> {
            final NonnullPair<T, V> keyAndValue = tertiaryKeyValueSupplier.get();
            produced.add(keyAndValue);
            return keyAndValue;
        }, valueWithEnvironmentDecorator, metricCollector);
        produced.forEach(keyAndValue -> register(entry, keyAndValue.getKey(), keyAndValue.getValue(), availabilityKey));
        return result;
    }

    /**
     * The first lookup of a secondary entry whose scope has to be learned from its first value: the reducer runs
     * against an empty staging map, so its metrics and its decision to store are the same as for any other miss, and
     * the secondary entry is published once its scope is known.
     */
    @Nonnull
    @SuppressWarnings("PMD.ExcessiveParameterList")
    private V reduceForUnknownScope(@Nonnull final Cache<S, SecondaryEntry<A, T, V>> secondaryCache,
                                    @Nonnull final S secondaryKey,
                                    @Nullable final A environment,
                                    @Nonnull final T tertiaryKey,
                                    @Nonnull final Supplier<NonnullPair<T, V>> tertiaryKeyValueSupplier,
                                    @Nonnull final Function<V, V> valueWithEnvironmentDecorator,
                                    @Nonnull final Reducer<T, V> reducer,
                                    @Nonnull final MetricCollector metricCollector) {
        metricCollector.increment(RelationalMetric.RelationalCount.PLAN_CACHE_SECONDARY_MISS);
        final Map<T, V> staging = new ConcurrentHashMap<>();
        final V result = reducer.reduce(staging, tertiaryKey, tertiaryKeyValueSupplier, valueWithEnvironmentDecorator,
                metricCollector);
        if (staging.isEmpty()) {
            return result;
        }
        final A scope = availabilityPolicy.scopeOf(staging.values().iterator().next());
        final SecondaryEntry<A, T, V> created = new SecondaryEntry<>(scope, newAvailabilityCache(secondaryCache, secondaryKey));
        final SecondaryEntry<A, T, V> raced = secondaryCache.asMap().putIfAbsent(secondaryKey, created);
        final SecondaryEntry<A, T, V> entry = raced == null ? created : raced;
        final A availabilityKey = availabilityPolicy.keyOf(environment, entry.scope);
        final Cache<T, V> tertiaryCache = availabilityCache(entry, availabilityKey, metricCollector);
        staging.forEach((stagedKey, stagedValue) -> {
            tertiaryCache.put(stagedKey, stagedValue);
            register(entry, stagedKey, stagedValue, availabilityKey);
        });
        return result;
    }

    /**
     * Returns the tertiary cache of an availability entry. A new one is filled with every value of the secondary entry
     * that may serve its availability key.
     */
    @Nonnull
    private Cache<T, V> availabilityCache(@Nonnull final SecondaryEntry<A, T, V> entry,
                                          @Nonnull final A availabilityKey,
                                          @Nonnull final MetricCollector metricCollector) {
        return entry.availability.get(availabilityKey, newKey -> {
            metricCollector.increment(RelationalMetric.RelationalCount.PLAN_CACHE_AVAILABILITY_MISS);
            final Cache<T, V> filled = newTertiaryCache(entry, availabilityKey);
            entry.values.forEach((value, storedUnder) -> {
                if (availabilityPolicy.canServe(availabilityKey, storedUnder.availabilityKey(), value)) {
                    filled.put(storedUnder.tertiaryKey(), value);
                }
            });
            return filled;
        });
    }

    /**
     * Records a newly produced value, and adds it to every other existing availability entry it may serve, so that an
     * entry created before the value existed still finds it.
     */
    private void register(@Nonnull final SecondaryEntry<A, T, V> entry,
                          @Nonnull final T tertiaryKey,
                          @Nonnull final V value,
                          @Nonnull final A storedUnder) {
        entry.values.put(value, new StoredUnder<>(tertiaryKey, storedUnder));
        entry.availability.asMap().forEach((availabilityKey, tertiaryCache) -> {
            if (!availabilityKey.equals(storedUnder) && availabilityPolicy.canServe(availabilityKey, storedUnder, value)) {
                tertiaryCache.put(tertiaryKey, value);
            }
        });
    }

    @Nonnull
    private Cache<S, SecondaryEntry<A, T, V>> newSecondaryCache(@Nonnull final K key) {
        final var secondaryCacheBuilder = Caffeine.newBuilder()
                .maximumSize(secondarySize)
                .recordStats()
                .removalListener((RemovalListener<S, SecondaryEntry<A, T, V>>) (k, v, cause) -> {
                    if (cause == RemovalCause.SIZE) {
                        pendingSecondaryLruEvictions.incrementAndGet();
                    }
                    final var value = mainCache.getIfPresent(key);
                    if (value != null && value.asMap().isEmpty()) {
                        mainCache.invalidate(key); // best effort
                    }
                });
        if (secondaryTtl > 0) {
            secondaryCacheBuilder.expireAfterWrite(Duration.of(secondaryTtl, secondaryTtlTimeUnit.toChronoUnit()));
        }
        if (secondaryExecutor != null) {
            secondaryCacheBuilder.executor(secondaryExecutor);
        }
        if (ticker != null) {
            secondaryCacheBuilder.ticker(ticker::read);
        }
        return secondaryCacheBuilder.build();
    }

    @Nonnull
    private Cache<A, Cache<T, V>> newAvailabilityCache(@Nonnull final Cache<S, SecondaryEntry<A, T, V>> secondaryCache,
                                                       @Nonnull final S secondaryKey) {
        final var availabilityCacheBuilder = Caffeine.newBuilder()
                .maximumSize(availabilitySize)
                .recordStats()
                .removalListener((RemovalListener<A, Cache<T, V>>) (k, v, cause) -> {
                    if (cause == RemovalCause.SIZE) {
                        pendingAvailabilityLruEvictions.incrementAndGet();
                    }
                    final SecondaryEntry<A, T, V> entry = secondaryCache.getIfPresent(secondaryKey);
                    if (entry == null) {
                        return;
                    }
                    if (v != null) {
                        v.asMap().values().forEach(value -> forgetIfUnreferenced(entry, value));
                    }
                    if (entry.availability.asMap().isEmpty()) {
                        secondaryCache.invalidate(secondaryKey); // best effort
                    }
                });
        if (tertiaryExecutor != null) {
            availabilityCacheBuilder.executor(tertiaryExecutor);
        }
        if (ticker != null) {
            availabilityCacheBuilder.ticker(ticker::read);
        }
        return availabilityCacheBuilder.build();
    }

    @Nonnull
    private Cache<T, V> newTertiaryCache(@Nonnull final SecondaryEntry<A, T, V> entry, @Nonnull final A availabilityKey) {
        final var tertiaryCacheBuilder = Caffeine.newBuilder()
                .maximumSize(tertiarySize)
                .recordStats()
                .removalListener((RemovalListener<T, V>) (k, v, cause) -> {
                    if (cause == RemovalCause.SIZE) {
                        pendingTertiaryLruEvictions.incrementAndGet();
                    }
                    if (v != null) {
                        forgetIfUnreferenced(entry, v);
                    }
                    final Cache<T, V> tertiaryCache = entry.availability.getIfPresent(availabilityKey);
                    if (tertiaryCache != null && tertiaryCache.asMap().isEmpty()) {
                        entry.availability.invalidate(availabilityKey); // best effort
                    }
                });
        if (tertiaryTtl > 0) {
            tertiaryCacheBuilder.expireAfterWrite(Duration.of(tertiaryTtl, tertiaryTtlTimeUnit.toChronoUnit()));
        }
        if (tertiaryExecutor != null) {
            tertiaryCacheBuilder.executor(tertiaryExecutor);
        }
        if (ticker != null) {
            tertiaryCacheBuilder.ticker(ticker::read);
        }
        return tertiaryCacheBuilder.build();
    }

    /**
     * Drops a value from the secondary entry's record of values once no availability entry holds it any more, so an
     * evicted value is not copied into a new availability entry. Runs in removal listeners, off the lookup path.
     */
    @SuppressWarnings("PMD.CompareObjectsWithEquals") // values are tracked by identity
    private void forgetIfUnreferenced(@Nonnull final SecondaryEntry<A, T, V> entry, @Nonnull final V value) {
        final boolean stillHeld = entry.availability.asMap().values().stream()
                .anyMatch(tertiaryCache -> tertiaryCache.asMap().values().stream().anyMatch(held -> held == value));
        if (!stillHeld) {
            entry.values.remove(value);
        }
    }

    @VisibleForTesting
    public void cleanUp() {
        mainCache.asMap().values().forEach(secondaryCache -> secondaryCache.asMap().values().forEach(entry -> {
            entry.availability.asMap().values().forEach(Cache::cleanUp);
            entry.availability.cleanUp();
        }));
        mainCache.asMap().values().forEach(Cache::cleanUp);
        mainCache.cleanUp();
    }

    @Nonnull
    @Override
    public AvailabilityCacheStatistics getStats() {
        return new Statistics();
    }

    /**
     * The value of a secondary cache entry: the entry's scope, its availability cache, and every value it holds with
     * the availability key that value was stored under.
     */
    private static final class SecondaryEntry<A, T, V> {
        @Nonnull
        private final A scope;
        @Nonnull
        private final Cache<A, Cache<T, V>> availability;
        /**
         * Each value once, keyed by identity and held weakly: the tertiary caches hold values strongly, so a value
         * evicted from all of them can be reclaimed even if a removal listener did not drop it.
         */
        @Nonnull
        private final ConcurrentMap<V, StoredUnder<A, T>> values = new MapMaker().weakKeys().makeMap();

        private SecondaryEntry(@Nonnull final A scope, @Nonnull final Cache<A, Cache<T, V>> availability) {
            this.scope = scope;
            this.availability = availability;
        }
    }

    /**
     * Where a value was produced: its tertiary key and the availability key it was stored under.
     */
    private record StoredUnder<A, T>(@Nonnull T tertiaryKey, @Nonnull A availabilityKey) {
    }

    /**
     * Statistics of a four-level cache. The three-level methods inherited from {@link CacheStatistics} report the
     * tertiary level of a secondary entry as a whole, across its availability entries.
     */
    public abstract class AvailabilityCacheStatistics extends CacheStatistics {

        @Nullable
        public abstract Long numAvailabilityEntries(@Nonnull K key, @Nonnull S secondaryKey);

        @Nonnull
        public abstract Set<A> getAllAvailabilityKeys(@Nonnull K key, @Nonnull S secondaryKey);

        @Nonnull
        public abstract Map<T, V> getAllTertiaryMappings(@Nonnull K key, @Nonnull S secondaryKey, @Nonnull A availabilityKey);
    }

    private final class Statistics extends AvailabilityCacheStatistics {
        @Nullable
        private SecondaryEntry<A, T, V> entryOf(@Nonnull final K key, @Nonnull final S secondaryKey) {
            final var secondary = mainCache.getIfPresent(key);
            return secondary == null ? null : secondary.getIfPresent(secondaryKey);
        }

        @Nullable
        private Long sumOverTertiaryCaches(@Nonnull final K key, @Nonnull final S secondaryKey,
                                           @Nonnull final ToLongFunction<Cache<T, V>> measure) {
            final var entry = entryOf(key, secondaryKey);
            if (entry == null) {
                return null;
            }
            return entry.availability.asMap().values().stream().mapToLong(measure).sum();
        }

        private long sumOverTertiaryCachesOrZero(@Nonnull final K key, @Nonnull final S secondaryKey,
                                                 @Nonnull final ToLongFunction<Cache<T, V>> measure) {
            final var entry = entryOf(key, secondaryKey);
            if (entry == null) {
                return 0L;
            }
            return entry.availability.asMap().values().stream().mapToLong(measure).sum();
        }

        @Override
        public long numEntries() {
            return mainCache.estimatedSize();
        }

        @Override
        public long numEntriesSlow() {
            return mainCache.asMap().size();
        }

        @Nullable
        @Override
        public Long numSecondaryEntries(@Nonnull final K key) {
            final var secondary = mainCache.getIfPresent(key);
            return secondary == null ? null : secondary.estimatedSize();
        }

        @Nullable
        @Override
        public Long numTertiaryEntries(@Nonnull final K key, @Nonnull final S secondaryKey) {
            return sumOverTertiaryCaches(key, secondaryKey, Cache::estimatedSize);
        }

        @Nullable
        @Override
        public Long numSecondaryEntriesSlow(@Nonnull final K key) {
            final var secondary = mainCache.getIfPresent(key);
            return secondary == null ? null : (long)secondary.asMap().size();
        }

        @Nullable
        @Override
        public Long numTertiaryEntriesSlow(@Nonnull final K key, @Nonnull final S secondaryKey) {
            return sumOverTertiaryCaches(key, secondaryKey, tertiaryCache -> tertiaryCache.asMap().size());
        }

        @Nonnull
        @Override
        public Set<K> getAllKeys() {
            return mainCache.asMap().keySet();
        }

        @Nonnull
        @Override
        public Set<S> getAllSecondaryKeys(@Nonnull final K key) {
            final var secondary = mainCache.getIfPresent(key);
            return secondary == null ? Set.of() : secondary.asMap().keySet();
        }

        @Nonnull
        @Override
        public Set<T> getAllTertiaryKeys(@Nonnull final K key, @Nonnull final S secondaryKey) {
            return getAllTertiaryMappings(key, secondaryKey).keySet();
        }

        @Nonnull
        @Override
        public Map<K, Set<S>> getAllMappings() {
            final Map<K, Set<S>> result = new HashMap<>();
            mainCache.asMap().forEach((key, secondary) -> result.put(key, secondary.asMap().keySet()));
            return result;
        }

        @Nonnull
        @Override
        public Map<S, Set<T>> getAllSecondaryMappings(@Nonnull final K key) {
            final var secondary = mainCache.getIfPresent(key);
            if (secondary == null) {
                return Map.of();
            }
            final Map<S, Set<T>> result = new HashMap<>();
            secondary.asMap().keySet().forEach(secondaryKey -> result.put(secondaryKey, getAllTertiaryKeys(key, secondaryKey)));
            return result;
        }

        @Nonnull
        @Override
        public Map<T, V> getAllTertiaryMappings(@Nonnull final K key, @Nonnull final S secondaryKey) {
            final var entry = entryOf(key, secondaryKey);
            if (entry == null) {
                return Map.of();
            }
            final Map<T, V> result = new HashMap<>();
            entry.availability.asMap().values().forEach(tertiaryCache -> result.putAll(tertiaryCache.asMap()));
            return result;
        }

        @Override
        public long numHits() {
            return mainCache.stats().hitCount();
        }

        @Nonnull
        @Override
        public Long numSecondaryHits(@Nonnull final K key) {
            final var secondary = mainCache.getIfPresent(key);
            return secondary == null ? 0L : secondary.stats().hitCount();
        }

        @Nonnull
        @Override
        public Long numTertiaryHits(@Nonnull final K key, @Nonnull final S secondaryKey) {
            return sumOverTertiaryCachesOrZero(key, secondaryKey, tertiaryCache -> tertiaryCache.stats().hitCount());
        }

        @Override
        public long numMisses() {
            return mainCache.stats().missCount();
        }

        @Nonnull
        @Override
        public Long numSecondaryMisses(@Nonnull final K key) {
            final var secondary = mainCache.getIfPresent(key);
            return secondary == null ? 0L : secondary.stats().missCount();
        }

        @Nonnull
        @Override
        public Long numTertiaryMisses(@Nonnull final K key, @Nonnull final S secondaryKey) {
            return sumOverTertiaryCachesOrZero(key, secondaryKey, tertiaryCache -> tertiaryCache.stats().missCount());
        }

        @Override
        public long numWrites() {
            return mainCache.stats().loadCount();
        }

        @Nonnull
        @Override
        public Long numSecondaryWrites(@Nonnull final K key) {
            final var secondary = mainCache.getIfPresent(key);
            return secondary == null ? 0L : secondary.stats().loadCount();
        }

        @Nonnull
        @Override
        public Long numTertiaryWrites(@Nonnull final K key, @Nonnull final S secondaryKey) {
            return sumOverTertiaryCachesOrZero(key, secondaryKey, tertiaryCache -> tertiaryCache.stats().loadCount());
        }

        @Override
        public long numReads() {
            return mainCache.stats().requestCount();
        }

        @Nonnull
        @Override
        public Long numSecondaryReads(@Nonnull final K key) {
            final var secondary = mainCache.getIfPresent(key);
            return secondary == null ? 0L : secondary.stats().requestCount();
        }

        @Nonnull
        @Override
        public Long numTertiaryReads(@Nonnull final K key, @Nonnull final S secondaryKey) {
            return sumOverTertiaryCachesOrZero(key, secondaryKey, tertiaryCache -> tertiaryCache.stats().requestCount());
        }

        @Nullable
        @Override
        public Long numAvailabilityEntries(@Nonnull final K key, @Nonnull final S secondaryKey) {
            final var entry = entryOf(key, secondaryKey);
            return entry == null ? null : entry.availability.estimatedSize();
        }

        @Nonnull
        @Override
        public Set<A> getAllAvailabilityKeys(@Nonnull final K key, @Nonnull final S secondaryKey) {
            final var entry = entryOf(key, secondaryKey);
            return entry == null ? Set.of() : new HashSet<>(entry.availability.asMap().keySet());
        }

        @Nonnull
        @Override
        public Map<T, V> getAllTertiaryMappings(@Nonnull final K key, @Nonnull final S secondaryKey,
                                                @Nonnull final A availabilityKey) {
            final var entry = entryOf(key, secondaryKey);
            if (entry == null) {
                return Map.of();
            }
            final Cache<T, V> tertiaryCache = entry.availability.getIfPresent(availabilityKey);
            return tertiaryCache == null ? Map.of() : tertiaryCache.asMap();
        }
    }

    /**
     * Builder of an {@link AvailabilityAwareMultiStageCache}.
     *
     * @param <K> the type of the primary cache key
     * @param <S> the type of the secondary cache key
     * @param <A> the type of the availability cache key
     * @param <T> the type of the tertiary cache key
     * @param <V> the type of the cached values
     * @param <B> the type of the builder itself
     */
    public abstract static class Builder<K, S, A, T, V, B extends Builder<K, S, A, T, V, B>> {

        private static final int DEFAULT_SIZE = 256;

        private static final int DEFAULT_SECONDARY_SIZE = 256;

        private static final int DEFAULT_AVAILABILITY_SIZE = 8;

        private static final int DEFAULT_TERTIARY_SIZE = 8;

        private static final int DEFAULT_TTL_MS = 5000;

        private static final int DEFAULT_SECONDARY_TTL_MS = 5000;

        private static final int DEFAULT_TERTIARY_TTL_MS = 2000;

        @Nonnull
        private static final TimeUnit DEFAULT_TTL_TIME_UNIT = TimeUnit.MILLISECONDS;

        @Nonnull
        private static final TimeUnit DEFAULT_SECONDARY_TTL_TIME_UNIT = TimeUnit.MILLISECONDS;

        @Nonnull
        private static final TimeUnit DEFAULT_TERTIARY_TTL_TIME_UNIT = TimeUnit.MILLISECONDS;

        protected int size;

        protected int secondarySize;

        protected int availabilitySize;

        protected int tertiarySize;

        protected long ttl;

        protected long secondaryTtl;

        protected long tertiaryTtl;

        @Nonnull
        protected TimeUnit ttlTimeUnit;

        @Nonnull
        protected TimeUnit secondaryTtlTimeUnit;

        @Nonnull
        protected TimeUnit tertiaryTtlTimeUnit;

        @Nullable
        protected Executor executor;

        @Nullable
        protected Executor secondaryExecutor;

        @Nullable
        protected Executor tertiaryExecutor;

        @Nullable
        protected Ticker ticker;

        protected Builder() {
            size = DEFAULT_SIZE;
            secondarySize = DEFAULT_SECONDARY_SIZE;
            availabilitySize = DEFAULT_AVAILABILITY_SIZE;
            tertiarySize = DEFAULT_TERTIARY_SIZE;
            ttl = DEFAULT_TTL_MS;
            secondaryTtl = DEFAULT_SECONDARY_TTL_MS;
            tertiaryTtl = DEFAULT_TERTIARY_TTL_MS;
            ttlTimeUnit = DEFAULT_TTL_TIME_UNIT;
            secondaryTtlTimeUnit = DEFAULT_SECONDARY_TTL_TIME_UNIT;
            tertiaryTtlTimeUnit = DEFAULT_TERTIARY_TTL_TIME_UNIT;
            executor = null;
            secondaryExecutor = null;
            tertiaryExecutor = null;
            ticker = null;
        }

        @Nonnull
        protected abstract B self();

        @Nonnull
        public abstract AvailabilityAwareMultiStageCache<K, S, A, T, V> build();

        @Nonnull
        public B setSize(int size) {
            Assert.thatUnchecked(size > 0, ErrorCode.INTERNAL_ERROR, "Invalid cache size '%d'", size);
            this.size = size;
            return self();
        }

        @Nonnull
        public B setSecondarySize(int secondarySize) {
            Assert.thatUnchecked(secondarySize > 0, ErrorCode.INTERNAL_ERROR, "Invalid secondary cache size '%d'", secondarySize);
            this.secondarySize = secondarySize;
            return self();
        }

        @Nonnull
        public B setAvailabilitySize(int availabilitySize) {
            Assert.thatUnchecked(availabilitySize > 0, ErrorCode.INTERNAL_ERROR, "Invalid availability cache size '%d'", availabilitySize);
            this.availabilitySize = availabilitySize;
            return self();
        }

        @Nonnull
        public B setTertiarySize(int tertiarySize) {
            Assert.thatUnchecked(tertiarySize > 0, ErrorCode.INTERNAL_ERROR, "Invalid tertiary cache size '%d'", tertiarySize);
            this.tertiarySize = tertiarySize;
            return self();
        }

        @Nonnull
        public B setTtl(long ttlMillis) {
            return setTtl(ttlMillis, TimeUnit.MILLISECONDS);
        }

        @Nonnull
        public B setTtl(long ttl, @Nonnull final TimeUnit timeUnit) {
            Assert.thatUnchecked(ttl > 0, ErrorCode.INTERNAL_ERROR, "Invalid cache ttl '%d'", ttl);
            this.ttl = ttl;
            this.ttlTimeUnit = timeUnit;
            return self();
        }

        @Nonnull
        public B setSecondaryTtl(long secondaryTtlMillis) {
            return setSecondaryTtl(secondaryTtlMillis, TimeUnit.MILLISECONDS);
        }

        @Nonnull
        public B setSecondaryTtl(long secondaryTtl, @Nonnull final TimeUnit timeUnit) {
            Assert.thatUnchecked(secondaryTtl > 0, ErrorCode.INTERNAL_ERROR, "Invalid cache secondaryTtl '%d'", secondaryTtl);
            this.secondaryTtl = secondaryTtl;
            this.secondaryTtlTimeUnit = timeUnit;
            return self();
        }

        @Nonnull
        public B setTertiaryTtl(long tertiaryTtlMillis) {
            return setTertiaryTtl(tertiaryTtlMillis, TimeUnit.MILLISECONDS);
        }

        @Nonnull
        public B setTertiaryTtl(long tertiaryTtl, @Nonnull final TimeUnit timeUnit) {
            Assert.thatUnchecked(tertiaryTtl > 0, ErrorCode.INTERNAL_ERROR, "Invalid cache tertiaryTtl '%d'", tertiaryTtl);
            this.tertiaryTtl = tertiaryTtl;
            this.tertiaryTtlTimeUnit = timeUnit;
            return self();
        }

        @Nonnull
        public B setTicker(@Nonnull final Ticker ticker) {
            this.ticker = ticker;
            return self();
        }

        @Nonnull
        public B setExecutor(@Nonnull final Executor executor) {
            this.executor = executor;
            return self();
        }

        @Nonnull
        public B setSecondaryExecutor(@Nonnull final Executor secondaryExecutor) {
            this.secondaryExecutor = secondaryExecutor;
            return self();
        }

        /**
         * Sets the executor of the tertiary caches, which also runs the availability caches' removal listeners.
         *
         * @param tertiaryExecutor the executor
         * @return this builder
         */
        @Nonnull
        public B setTertiaryExecutor(@Nonnull final Executor tertiaryExecutor) {
            this.tertiaryExecutor = tertiaryExecutor;
            return self();
        }
    }

    /**
     * The concrete builder returned by {@link #newAvailabilityAwareMultiStageCacheBuilder(AvailabilityPolicy)}.
     *
     * @param <K> the type of the primary cache key
     * @param <S> the type of the secondary cache key
     * @param <A> the type of the availability cache key
     * @param <T> the type of the tertiary cache key
     * @param <V> the type of the cached values
     */
    public static class AvailabilityAwareMultiStageCacheBuilder<K, S, A, T, V>
            extends Builder<K, S, A, T, V, AvailabilityAwareMultiStageCacheBuilder<K, S, A, T, V>> {
        @Nonnull
        private final AvailabilityPolicy<A, V> availabilityPolicy;

        private AvailabilityAwareMultiStageCacheBuilder(@Nonnull final AvailabilityPolicy<A, V> availabilityPolicy) {
            this.availabilityPolicy = availabilityPolicy;
        }

        @Nonnull
        @Override
        protected AvailabilityAwareMultiStageCacheBuilder<K, S, A, T, V> self() {
            return this;
        }

        @Nonnull
        @Override
        public AvailabilityAwareMultiStageCache<K, S, A, T, V> build() {
            return new AvailabilityAwareMultiStageCache<>(availabilityPolicy, size, secondarySize, availabilitySize,
                    tertiarySize, ttl, ttlTimeUnit, secondaryTtl, secondaryTtlTimeUnit, tertiaryTtl, tertiaryTtlTimeUnit,
                    executor, secondaryExecutor, tertiaryExecutor, ticker);
        }
    }

    @Nonnull
    public static <K, S, A, T, V> AvailabilityAwareMultiStageCacheBuilder<K, S, A, T, V> newAvailabilityAwareMultiStageCacheBuilder(
            @Nonnull final AvailabilityPolicy<A, V> availabilityPolicy) {
        return new AvailabilityAwareMultiStageCacheBuilder<>(availabilityPolicy);
    }
}
