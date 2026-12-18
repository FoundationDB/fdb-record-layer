/*
 * ConcurrentAvailabilityCacheTests.java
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

import com.apple.foundationdb.record.util.pair.NonnullPair;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs many concurrent lookups against an {@link AvailabilityAwareMultiStageCache} with an index-availability policy,
 * with sizes small enough that evictions and removal listeners run throughout, and checks every result against the
 * reuse rules: the plan is for the requested literal, it uses only readable indexes, and it was planned with at least
 * the indexes the lookup has.
 */
class ConcurrentAvailabilityCacheTests {

    private static final String TEMPLATE = "template";

    /** Each query reads its own tables, so each could use its own indexes; {@code z} is outside every query's scope. */
    private static final Map<String, Set<String>> POSSIBLY_USED_INDEXES = Map.of(
            "q1", Set.of("a", "b", "c"),
            "q2", Set.of("b", "c", "d"),
            "q3", Set.of("a", "d"),
            "q4", Set.of("a", "b", "c", "d"));

    private static final List<String> QUERIES = ImmutableList.copyOf(POSSIBLY_USED_INDEXES.keySet());

    private static final List<String> ALL_INDEXES = List.of("a", "b", "c", "d", "z");

    private static final List<String> LITERALS = List.of("x", "y", "w");

    private static final int THREADS = 8;

    private static final int LOOKUPS_PER_THREAD = 20_000;

    /**
     * A plan: the query and literal it is for, the indexes its query could use (its scope), the indexes it uses, and
     * the indexes of its scope that were readable when it was made.
     */
    private record Plan(@Nonnull String query, @Nonnull String literal, @Nonnull Set<String> possiblyUsedIndexes,
                        @Nonnull Set<String> usedIndexes, @Nonnull Set<String> plannedWith) {
    }

    private static final AvailabilityPolicy<Set<String>, Plan> INDEX_AVAILABILITY = new AvailabilityPolicy<>() {
        @Nonnull
        @Override
        public Set<String> scopeOf(@Nonnull final Plan value) {
            return value.possiblyUsedIndexes();
        }

        @Nonnull
        @Override
        public Set<String> keyOf(@Nullable final Set<String> requested, @Nonnull final Set<String> scope) {
            return requested == null ? scope : Sets.intersection(requested, scope).immutableCopy();
        }

        @Override
        public boolean canServe(@Nonnull final Set<String> servedUnder, @Nonnull final Set<String> producedUnder,
                                @Nonnull final Plan value) {
            return producedUnder.containsAll(servedUnder) && servedUnder.containsAll(value.usedIndexes());
        }
    };

    /**
     * The planner stand-in: a literal prefers one index; the plan uses it if readable and in scope, otherwise none.
     */
    @Nonnull
    private static Plan planFor(@Nonnull final String query, @Nonnull final String literal,
                                @Nonnull final Set<String> readable) {
        final Set<String> possiblyUsedIndexes = POSSIBLY_USED_INDEXES.get(query);
        final String preferred = ALL_INDEXES.get(Math.floorMod((query + literal).hashCode(), ALL_INDEXES.size()));
        final Set<String> usedIndexes = possiblyUsedIndexes.contains(preferred) && readable.contains(preferred)
                                        ? Set.of(preferred) : Set.of();
        return new Plan(query, literal, possiblyUsedIndexes, usedIndexes,
                Sets.intersection(readable, possiblyUsedIndexes).immutableCopy());
    }

    @ParameterizedTest(name = "listeners on the calling thread: {0}")
    @ValueSource(booleans = {true, false})
    void concurrentLookupsKeepTheReuseRules(boolean directExecutor) throws InterruptedException {
        final var builder = AvailabilityAwareMultiStageCache.<String, String, Set<String>, String, Plan>newAvailabilityAwareMultiStageCacheBuilder(INDEX_AVAILABILITY)
                .setSize(2)
                .setSecondarySize(3)
                .setAvailabilitySize(3)
                .setTertiarySize(2)
                .setTtl(60_000)
                .setSecondaryTtl(60_000)
                .setTertiaryTtl(60_000);
        if (directExecutor) {
            builder.setExecutor(Runnable::run).setSecondaryExecutor(Runnable::run).setTertiaryExecutor(Runnable::run);
        }
        final var cache = builder.build();

        final var violations = new ConcurrentLinkedQueue<String>();
        final var failures = new ConcurrentLinkedQueue<Throwable>();
        final var lookups = new AtomicLong();
        final var start = new CountDownLatch(1);
        final ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        for (int t = 0; t < THREADS; t++) {
            final long seed = 0x5eedL + t;
            pool.submit(() -> {
                final var random = new Random(seed);
                try {
                    start.await();
                    for (int i = 0; i < LOOKUPS_PER_THREAD; i++) {
                        final String query = QUERIES.get(random.nextInt(QUERIES.size()));
                        final String literal = LITERALS.get(random.nextInt(LITERALS.size()));
                        final Set<String> readable = randomSubset(random);
                        final Plan plan = cache.reduce(TEMPLATE, query, readable, literal,
                                () -> NonnullPair.of(literal, planFor(query, literal, readable)),
                                value -> value,
                                Reducer.of(plans -> plans.findFirst().orElse(null)),
                                NoOpMetricCollector.INSTANCE);
                        lookups.incrementAndGet();
                        check(plan, query, literal, readable).ifPresent(violations::add);
                    }
                } catch (Throwable throwable) {
                    failures.add(throwable);
                }
            });
        }
        start.countDown();
        pool.shutdown();
        assertThat(pool.awaitTermination(2, TimeUnit.MINUTES)).isTrue();

        assertThat(failures).isEmpty();
        assertThat(violations).isEmpty();
        assertThat(lookups).hasValue((long)THREADS * LOOKUPS_PER_THREAD);
    }

    @Nonnull
    private static Set<String> randomSubset(@Nonnull final Random random) {
        final List<String> readable = new ArrayList<>();
        for (final String index : ALL_INDEXES) {
            if (random.nextInt(4) != 0) {
                readable.add(index);
            }
        }
        return ImmutableSet.copyOf(readable);
    }

    @Nonnull
    private static Optional<String> check(@Nonnull final Plan plan, @Nonnull final String query,
                                                    @Nonnull final String literal, @Nonnull final Set<String> readable) {
        final Set<String> available = Sets.intersection(readable, POSSIBLY_USED_INDEXES.get(query));
        if (!plan.query().equals(query) || !plan.literal().equals(literal)) {
            return Optional.of("wrong plan " + plan + " for " + query + "/" + literal);
        }
        if (!readable.containsAll(plan.usedIndexes())) {
            return Optional.of("plan " + plan + " uses an unreadable index under " + readable);
        }
        if (!plan.plannedWith().containsAll(available)) {
            return Optional.of("plan " + plan + " was planned with fewer indexes than " + available);
        }
        return Optional.empty();
    }
}
