/*
 * RelationalPlanCache.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2025 Apple Inc. and the FoundationDB project authors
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
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.recordlayer.query.Plan;
import com.apple.foundationdb.relational.recordlayer.query.QueryPlan;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * The plan cache: an {@link AvailabilityAwareMultiStageCache} with concrete types specific to plan caching. Its
 * availability keys are sets of index names, and it works in one of two modes, chosen when it is built (see
 * {@link RelationalCacheBuilder#setIndexAvailability(boolean)} and {@link Options.Name#PLAN_CACHE_INDEX_AVAILABILITY}):
 * <ul>
 *     <li><b>By readable indexes</b> (the default): the readable indexes of the record store are part of the query key,
 *     each query key has a single availability entry, and the cache behaves as a three-level cache.</li>
 *     <li><b>By index availability</b>: the query key leaves the readable indexes out. A plan is kept under the
 *     readable indexes its query could use ({@link QueryPlan.PhysicalQueryPlan#getPossiblyUsedIndexes()}), and it
 *     serves a lookup whose record store has the same or fewer of those indexes readable, as long as it uses none of
 *     the missing ones.</li>
 * </ul>
 */
@API(API.Status.EXPERIMENTAL)
public final class RelationalPlanCache extends AvailabilityAwareMultiStageCache<String, QueryCacheKey, Set<String>, PhysicalPlanEquivalence, Plan<?>> {

    @Nonnull
    private static final TimeUnit DEFAULT_TTL_TIME_UNIT = TimeUnit.MILLISECONDS;

    @Nonnull
    private static final TimeUnit DEFAULT_SECONDARY_TTL_TIME_UNIT = TimeUnit.MILLISECONDS;

    @Nonnull
    private static final TimeUnit DEFAULT_TERTIARY_TTL_TIME_UNIT = TimeUnit.MILLISECONDS;

    /**
     * The policy of the default mode: a single availability key, the empty set, so that the readable indexes in the
     * query key alone decide which plans a lookup sees.
     */
    @Nonnull
    private static final AvailabilityPolicy<Set<String>, Plan<?>> ONLY_READABLE_INDEXES_POLICY =
            AvailabilityPolicy.singleKey(ImmutableSet.of());

    private final boolean indexAvailability;

    @SuppressWarnings("PMD.ExcessiveParameterList") // mirrors the builder, one parameter per setting
    private RelationalPlanCache(boolean indexAvailability,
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
        super(indexAvailability ? IndexAvailabilityPolicy.INSTANCE : ONLY_READABLE_INDEXES_POLICY,
                size, secondarySize, indexAvailability ? availabilitySize : 1, tertiarySize, ttl, ttlTimeUnit,
                secondaryTtl, secondaryTtlTimeUnit, tertiaryTtl, tertiaryTtlTimeUnit, executor, secondaryExecutor,
                tertiaryExecutor, ticker);
        this.indexAvailability = indexAvailability;
    }

    /**
     * Returns whether this cache keys plans by index availability rather than by the record store's readable indexes.
     *
     * @return {@code true} if plans are keyed by index availability
     */
    public boolean isKeyedByIndexAvailability() {
        return indexAvailability;
    }

    /**
     * The policy of the index-availability mode. The scope of a query is every index its query could use; a lookup's
     * availability key is the record store's readable indexes restricted to that scope; and a plan produced under one key
     * may be served under another if no index is readable under it that was not readable when the plan was made, and
     * every index the plan uses is readable under it.
     */
    private static final class IndexAvailabilityPolicy implements AvailabilityPolicy<Set<String>, Plan<?>> {
        @Nonnull
        static final IndexAvailabilityPolicy INSTANCE = new IndexAvailabilityPolicy();

        @Nonnull
        @Override
        public Set<String> scopeOf(@Nonnull final Plan<?> value) {
            if (value instanceof QueryPlan.PhysicalQueryPlan) {
                return ((QueryPlan.PhysicalQueryPlan)value).getPossiblyUsedIndexes();
            }
            return ImmutableSet.of();
        }

        @Nonnull
        @Override
        public Set<String> keyOf(@Nullable final Set<String> requested, @Nonnull final Set<String> scope) {
            return requested == null ? ImmutableSet.copyOf(scope) : Sets.intersection(requested, scope).immutableCopy();
        }

        /**
         * Returns whether a plan produced under {@code producedUnder} may be served under {@code servedUnder}. Both keys
         * are readable indexes restricted to the query's scope, so only indexes the query could use count.
         * <ul>
         *     <li>{@code producedUnder.containsAll(servedUnder)} (optimality): every index readable now was readable when
         *     the plan was made, so the planner already considered every plan available now and chose this one.
         *     Planning again would find nothing better, given the same planner configuration and cost model.</li>
         *     <li>{@code servedUnder.containsAll(usedIndexes(value))} (correctness): every index the plan reads is
         *     readable now, so the plan can run.</li>
         * </ul>
         * Dropping the first condition would only cost plan quality; dropping the second would serve plans that fail.
         */
        @Override
        public boolean canServe(@Nonnull final Set<String> servedUnder, @Nonnull final Set<String> producedUnder,
                                @Nonnull final Plan<?> plan) {
            return producedUnder.containsAll(servedUnder) && servedUnder.containsAll(usedIndexes(plan));
        }

        @Nonnull
        private static Set<String> usedIndexes(@Nonnull final Plan<?> plan) {
            if (plan instanceof QueryPlan.PhysicalQueryPlan physicalQueryPlan) {
                return physicalQueryPlan.getRecordQueryPlan().getUsedIndexes();
            }
            return ImmutableSet.of();
        }
    }

    /**
     * Builder of a {@link RelationalPlanCache}, with defaults taken from {@link Options#defaultOptions()}.
     */
    public static final class RelationalCacheBuilder
            extends AvailabilityAwareMultiStageCache.Builder<String, QueryCacheKey, Set<String>, PhysicalPlanEquivalence, Plan<?>, RelationalCacheBuilder> {

        private boolean indexAvailability;

        public RelationalCacheBuilder() {
            size = (Integer) (Options.defaultOptions().get(Options.Name.PLAN_CACHE_PRIMARY_MAX_ENTRIES));
            secondarySize = (Integer) (Options.defaultOptions().get(Options.Name.PLAN_CACHE_SECONDARY_MAX_ENTRIES));
            tertiarySize = (Integer) (Options.defaultOptions().get(Options.Name.PLAN_CACHE_TERTIARY_MAX_ENTRIES));
            ttl = (Long) (Options.defaultOptions().get(Options.Name.PLAN_CACHE_PRIMARY_TIME_TO_LIVE_MILLIS));
            ttlTimeUnit = DEFAULT_TTL_TIME_UNIT;
            secondaryTtl = (Long) (Options.defaultOptions().get(Options.Name.PLAN_CACHE_SECONDARY_TIME_TO_LIVE_MILLIS));
            secondaryTtlTimeUnit = DEFAULT_SECONDARY_TTL_TIME_UNIT;
            tertiaryTtl = (Long) (Options.defaultOptions().get(Options.Name.PLAN_CACHE_TERTIARY_TIME_TO_LIVE_MILLIS));
            tertiaryTtlTimeUnit = DEFAULT_TERTIARY_TTL_TIME_UNIT;
            indexAvailability = (Boolean) (Options.defaultOptions().get(Options.Name.PLAN_CACHE_INDEX_AVAILABILITY));
            executor = null;
            secondaryExecutor = null;
            tertiaryExecutor = null;
            ticker = null;
        }

        /**
         * Sets whether the cache keys plans by index availability rather than by the record store's readable indexes.
         * See {@link Options.Name#PLAN_CACHE_INDEX_AVAILABILITY}.
         *
         * @param indexAvailability {@code true} to key plans by index availability
         * @return this builder
         */
        @Nonnull
        public RelationalCacheBuilder setIndexAvailability(boolean indexAvailability) {
            this.indexAvailability = indexAvailability;
            return this;
        }

        @Nonnull
        @Override
        public RelationalPlanCache build() {
            return new RelationalPlanCache(indexAvailability, size, secondarySize, availabilitySize, tertiarySize, ttl,
                    ttlTimeUnit, secondaryTtl, secondaryTtlTimeUnit, tertiaryTtl, tertiaryTtlTimeUnit, executor,
                    secondaryExecutor, tertiaryExecutor, ticker);
        }

        @Nonnull
        @Override
        protected RelationalCacheBuilder self() {
            return this;
        }
    }

    @Nonnull
    public static RelationalCacheBuilder newRelationalCacheBuilder() {
        return new RelationalCacheBuilder();
    }

    @Nonnull
    public static RelationalPlanCache buildWithDefaults() {
        return newRelationalCacheBuilder().build();
    }
}
