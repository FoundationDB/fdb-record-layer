/*
 * AvailabilityAwareMultiStageCacheTests.java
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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of the availability level of {@link AvailabilityAwareMultiStageCache}, using a policy shaped like the plan
 * cache's index availability: an availability key is a set of readable indexes, the scope of a secondary entry is
 * every index its query could use, and a plan made while some indexes were readable may serve a lookup with fewer
 * readable indexes, as long as it uses none of the missing ones.
 */
class AvailabilityAwareMultiStageCacheTests {

    private static final String TEMPLATE = "template";
    private static final String QUERY = "query";
    private static final Set<String> POSSIBLY_USED_INDEXES = Set.of("a", "b", "c");

    /**
     * A cached value: a named plan, the indexes its query could use (its scope, as
     * {@code PhysicalQueryPlan.getPossiblyUsedIndexes()}) and the indexes it uses (as
     * {@code RecordQueryPlan.getUsedIndexes()}).
     */
    private record Plan(@Nonnull String name, @Nonnull Set<String> possiblyUsedIndexes, @Nonnull Set<String> usedIndexes) {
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

    @Nonnull
    private static AvailabilityAwareMultiStageCache<String, String, Set<String>, String, Plan> newCache(int tertiarySize) {
        return AvailabilityAwareMultiStageCache.<String, String, Set<String>, String, Plan>newAvailabilityAwareMultiStageCacheBuilder(INDEX_AVAILABILITY)
                .setTertiarySize(tertiarySize)
                .setTtl(60_000)
                .setSecondaryTtl(60_000)
                .setTertiaryTtl(60_000)
                .setExecutor(Runnable::run)
                .setSecondaryExecutor(Runnable::run)
                .setTertiaryExecutor(Runnable::run)
                .build();
    }

    /**
     * Looks a plan up under {@code readable} indexes, planning {@code plan} on a miss.
     */
    @Nonnull
    private static Plan lookUp(@Nonnull final AvailabilityAwareMultiStageCache<String, String, Set<String>, String, Plan> cache,
                               @Nullable final Set<String> readable,
                               @Nonnull final String literal,
                               @Nonnull final Plan plan,
                               @Nonnull final AtomicInteger plannings) {
        return cache.reduce(TEMPLATE, QUERY, readable, literal,
                () -> {
                    plannings.incrementAndGet();
                    return NonnullPair.of(literal, plan);
                },
                value -> value,
                Reducer.of(plans -> plans.findFirst().orElse(null)),
                NoOpMetricCollector.INSTANCE);
    }

    @Nonnull
    private static Plan plan(@Nonnull final String name, @Nonnull final String... used) {
        return new Plan(name, POSSIBLY_USED_INDEXES, ImmutableSet.copyOf(used));
    }

    @Test
    void sameAvailabilityReusesThePlan() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        final Plan p1 = plan("p1", "a");
        lookUp(cache, Set.of("a", "b"), "x", p1, plannings);
        assertThat(lookUp(cache, Set.of("a", "b"), "x", plan("other"), plannings)).isSameAs(p1);
        assertThat(plannings).hasValue(1);
    }

    @Test
    void fewerIndexesReuseAPlanThatDoesNotNeedTheMissingOne() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        final Plan p1 = plan("p1", "a");
        lookUp(cache, Set.of("a", "b"), "x", p1, plannings);
        assertThat(lookUp(cache, Set.of("a"), "x", plan("other"), plannings)).isSameAs(p1);
        assertThat(plannings).hasValue(1);
        assertThat(cache.getStats().getAllAvailabilityKeys(TEMPLATE, QUERY))
                .containsExactlyInAnyOrder(Set.of("a", "b"), Set.of("a"));
    }

    @Test
    void fewerIndexesReplanWhenThePlanNeedsTheMissingOne() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a", "b"), "x", plan("p1", "b"), plannings);
        final Plan p2 = plan("p2", "a");
        assertThat(lookUp(cache, Set.of("a"), "x", p2, plannings)).isSameAs(p2);
        assertThat(plannings).hasValue(2);
    }

    @Test
    void moreIndexesReplan() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a"), "x", plan("p1", "a"), plannings);
        final Plan p2 = plan("p2", "b");
        assertThat(lookUp(cache, Set.of("a", "b"), "x", p2, plannings)).isSameAs(p2);
        assertThat(plannings).hasValue(2);
    }

    @Test
    void incomparableIndexesReplan() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a"), "x", plan("p1"), plannings);
        final Plan p2 = plan("p2");
        assertThat(lookUp(cache, Set.of("b"), "x", p2, plannings)).isSameAs(p2);
        assertThat(plannings).hasValue(2);
    }

    @Test
    void indexesOutsideTheScopeDoNotChangeTheKey() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        final Plan p1 = plan("p1", "a");
        lookUp(cache, Set.of("a", "b", "c"), "x", p1, plannings);
        assertThat(lookUp(cache, Set.of("a", "b", "c", "unrelated"), "x", plan("other"), plannings)).isSameAs(p1);
        assertThat(plannings).hasValue(1);
        assertThat(cache.getStats().numAvailabilityEntries(TEMPLATE, QUERY)).isEqualTo(1L);
    }

    @Test
    void unrestrictedLookupUsesTheWholeScope() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        final Plan p1 = plan("p1", "c");
        lookUp(cache, null, "x", p1, plannings);
        assertThat(cache.getStats().getAllAvailabilityKeys(TEMPLATE, QUERY)).containsExactly(POSSIBLY_USED_INDEXES);
        assertThat(lookUp(cache, Set.of("a", "b", "c"), "x", plan("other"), plannings)).isSameAs(p1);
        assertThat(plannings).hasValue(1);
    }

    /**
     * The entry for {@code {a}} exists before the plan for literal {@code y} is made under {@code {a, b}}; the new plan
     * is added to it, so a lookup under {@code {a}} finds it without planning.
     */
    @Test
    void newPlanReachesExistingAvailabilityEntriesItCanServe() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a"), "x", plan("p1", "a"), plannings);
        final Plan p2 = plan("p2", "a");
        lookUp(cache, Set.of("a", "b"), "y", p2, plannings);
        assertThat(cache.getStats().getAllTertiaryMappings(TEMPLATE, QUERY, Set.of("a"))).containsKey("y");
        assertThat(lookUp(cache, Set.of("a"), "y", plan("other"), plannings)).isSameAs(p2);
        assertThat(plannings).hasValue(2);
    }

    @Test
    void newPlanDoesNotReachEntriesItCannotServe() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a"), "x", plan("p1", "a"), plannings);
        lookUp(cache, Set.of("a", "b"), "y", plan("p2", "b"), plannings);
        assertThat(cache.getStats().getAllTertiaryMappings(TEMPLATE, QUERY, Set.of("a"))).doesNotContainKey("y");
    }

    /**
     * With room for one plan per availability entry, one of the two plans is evicted (Caffeine decides which). A new
     * availability entry is filled with the survivor only: the evicted plan has to be planned again.
     */
    @Test
    void anEvictedPlanIsNotCopiedIntoANewAvailabilityEntry() {
        final var cache = newCache(1);
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a", "b"), "x", plan("p1", "a"), plannings);
        lookUp(cache, Set.of("a", "b"), "y", plan("p2", "a"), plannings);
        cache.cleanUp();
        final Set<String> survivors = cache.getStats().getAllTertiaryKeys(TEMPLATE, QUERY);
        assertThat(survivors).hasSize(1);
        final String survivor = survivors.iterator().next();
        final String evicted = "x".equals(survivor) ? "y" : "x";

        lookUp(cache, Set.of("a"), survivor, plan("other"), plannings);
        assertThat(plannings).hasValue(2);
        final Plan replanned = plan("p3", "a");
        assertThat(lookUp(cache, Set.of("a"), evicted, replanned, plannings)).isSameAs(replanned);
        assertThat(plannings).hasValue(3);
    }

    @Test
    void threeLevelStatisticsCoverAllAvailabilityEntries() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a", "b"), "x", plan("p1", "a"), plannings);
        lookUp(cache, Set.of("b"), "y", plan("p2", "b"), plannings);
        assertThat(cache.getStats().numAvailabilityEntries(TEMPLATE, QUERY)).isEqualTo(2L);
        assertThat(cache.getStats().getAllTertiaryKeys(TEMPLATE, QUERY)).containsExactlyInAnyOrder("x", "y");
        assertThat(cache.getStats().numTertiaryEntriesSlow(TEMPLATE, QUERY)).isEqualTo(2L);
    }

    /**
     * A query counts one secondary miss and one secondary write when it is first planned, and a hit afterwards: the
     * marker it awaits its scope under is replaced without being counted again.
     */
    @Test
    void learnedScopeCountsOneSecondaryMissAndOneWrite() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        final Plan usesA = plan("p1", "a");
        lookUp(cache, Set.of("a", "b"), "x", usesA, plannings);
        assertThat(cache.getStats().numSecondaryMisses(TEMPLATE)).isEqualTo(1L);
        assertThat(cache.getStats().numSecondaryWrites(TEMPLATE)).isEqualTo(1L);
        assertThat(cache.getStats().numSecondaryHits(TEMPLATE)).isZero();

        assertThat(lookUp(cache, Set.of("a", "b"), "x", plan("other"), plannings)).isSameAs(usesA);
        assertThat(plannings).hasValue(1);
        assertThat(cache.getStats().numSecondaryMisses(TEMPLATE)).isEqualTo(1L);
        assertThat(cache.getStats().numSecondaryHits(TEMPLATE)).isEqualTo(1L);
    }

    /**
     * Learning a query's scope replaces its marker in the secondary cache. The replacement is not a removal: the
     * schema template and the query stay cached.
     */
    @Test
    void learningTheScopeKeepsTheSecondaryEntry() {
        final var cache = newCache(8);
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a"), "x", plan("p1", "a"), plannings);
        cache.cleanUp();
        assertThat(cache.getStats().getAllKeys()).containsExactly(TEMPLATE);
        assertThat(cache.getStats().getAllSecondaryKeys(TEMPLATE)).containsExactly(QUERY);
        assertThat(cache.getStats().numAvailabilityEntries(TEMPLATE, QUERY)).isEqualTo(1L);
        assertThat(cache.getStats().getAllTertiaryKeys(TEMPLATE, QUERY)).containsExactly("x");
    }

    /**
     * A value whose availability entry is evicted while the value is being produced still lands in that entry: registering
     * it creates the entry again. Here a lookup under another availability key, made while the value is planned, evicts
     * it, since the cache keeps one availability entry per query.
     */
    @Test
    void valueLandsInItsAvailabilityEntryEvenIfTheEntryIsEvictedDuringPlanning() {
        final var cache = AvailabilityAwareMultiStageCache.<String, String, Set<String>, String, Plan>newAvailabilityAwareMultiStageCacheBuilder(INDEX_AVAILABILITY)
                .setAvailabilitySize(1)
                .setTtl(60_000)
                .setSecondaryTtl(60_000)
                .setTertiaryTtl(60_000)
                .setExecutor(Runnable::run)
                .setSecondaryExecutor(Runnable::run)
                .setTertiaryExecutor(Runnable::run)
                .build();
        final var plannings = new AtomicInteger();
        lookUp(cache, Set.of("a"), "x", plan("p1", "a"), plannings);

        final Plan usesA = plan("p2", "a");
        final Plan result = cache.reduce(TEMPLATE, QUERY, Set.of("a"), "y",
                () -> {
                    lookUp(cache, Set.of("b"), "z", plan("p3", "b"), plannings);
                    cache.cleanUp();
                    assertThat(cache.getStats().getAllAvailabilityKeys(TEMPLATE, QUERY)).containsExactly(Set.of("b"));
                    return NonnullPair.of("y", usesA);
                },
                value -> value,
                Reducer.of(plans -> plans.findFirst().orElse(null)),
                NoOpMetricCollector.INSTANCE);

        assertThat(result).isSameAs(usesA);
        cache.cleanUp();
        assertThat(cache.getStats().getAllTertiaryMappings(TEMPLATE, QUERY, Set.of("a"))).containsEntry("y", usesA);
    }
}
