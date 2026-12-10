/*
 * StoredQueryPlans.java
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
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.RecordStoreState;
import com.apple.foundationdb.record.logging.KeyValueLogMessage;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.metrics.MetricCollector;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Plans warmed for stored queries, looked up before the plan cache. Warm-up adds plans, possibly while queries run;
 * nothing is evicted. Safe for concurrent use.
 *
 * <p>Warm-up plans with every index readable. A plan fits a record store if every index it uses is readable there and its
 * constraint holds for the bound values.
 */
@API(API.Status.EXPERIMENTAL)
public final class StoredQueryPlans {

    private static final String LOG_KEY = "storedQueryPlans";

    @Nonnull
    private final ConcurrentHashMap<String, TemplateEntry> byTemplate = new ConcurrentHashMap<>();

    /**
     * Adds a plan unless a plan with an equal constraint is already stored under the key.
     *
     * @param templateName the schema template name
     * @param key the cache key of the query, planned with every index readable
     * @param plan the plan
     * @param metricCollector counts the plan if it is added
     */
    public void add(@Nonnull final String templateName, @Nonnull final QueryCacheKey key, @Nonnull final StoredQueryPlan plan,
                    @Nonnull final MetricCollector metricCollector) {
        Assert.thatUnchecked(key.getPlannerConfiguration().getReadableIndexes().isEmpty(), ErrorCode.INTERNAL_ERROR,
                "stored-query plan was not planned with every index readable");
        final var entry = byTemplate.computeIfAbsent(templateName, name -> new TemplateEntry());
        entry.plansByKey.compute(key, (k, plans) -> {
            if (plans != null && plans.stream().anyMatch(stored -> stored.getConstraint().equals(plan.getConstraint()))) {
                return plans;
            }
            metricCollector.increment(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED);
            return plans == null
                    ? List.of(plan)
                    : ImmutableList.<StoredQueryPlan>builder().addAll(plans).add(plan).build();
        });
        entry.keysByQuery.computeIfAbsent(key.getCanonicalQueryString(), query -> ConcurrentHashMap.newKeySet()).add(key);
    }

    /**
     * Finds the cheapest stored-query plan that fits the record store and the bound values.
     *
     * @param templateName the schema template name
     * @param key the cache key of the query
     * @param evaluationContext the bound values
     * @param storeState the state of the record store the query runs on
     * @param costModel orders plans from cheapest to most expensive
     * @param metricCollector counts the hit or the reason for the miss
     * @param message gets the hit or the reason for the miss; a query that is not a stored query adds nothing
     * @return the plan, or empty if none fits
     */
    @Nonnull
    public Optional<StoredQueryPlan> lookup(@Nonnull final String templateName,
                                            @Nonnull final QueryCacheKey key,
                                            @Nonnull final EvaluationContext evaluationContext,
                                            @Nonnull final RecordStoreState storeState,
                                            @Nonnull final Comparator<RecordQueryPlan> costModel,
                                            @Nonnull final MetricCollector metricCollector,
                                            @Nonnull final KeyValueLogMessage message) {
        final var entry = byTemplate.get(templateName);
        if (entry == null) {
            return Optional.empty();
        }
        final var keyAllIndexesReadable = key.withAllIndexesReadable();
        final var candidates = entry.plansByKey.get(keyAllIndexesReadable);
        if (candidates == null) {
            final var reason = queryCacheKeyMiss(entry, keyAllIndexesReadable);
            return reason == null ? Optional.empty() : publishMiss(reason, metricCollector, message);
        }
        storeState.beginRead();
        try {
            StoredQueryPlan best = null;
            boolean anyIndexesReadable = false;
            for (final StoredQueryPlan candidate : candidates) {
                if (!candidate.matchesIndexes(storeState)) {
                    continue;
                }
                anyIndexesReadable = true;
                if (candidate.matchesConstraint(evaluationContext)
                        && (best == null || costModel.compare(candidate.getRecordQueryPlan(), best.getRecordQueryPlan()) < 0)) {
                    best = candidate;
                }
            }
            if (best == null) {
                return publishMiss(anyIndexesReadable
                            ? RelationalMetric.RelationalCount.STORED_QUERY_PLANS_MISS_CONSTRAINT
                            : RelationalMetric.RelationalCount.STORED_QUERY_PLANS_MISS_INDEX_NOT_READABLE,
                        metricCollector, message);
            }
            metricCollector.increment(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT);
            message.addKeyAndValue(LOG_KEY, RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT.name());
            message.addKeyAndValue("planCache", "storedQuery");
            message.addKeyAndValue("storedQueryName", best.getStoredQueryName());
            message.addKeyAndValue("preparedCase", best.getPreparedCase());
            return Optional.of(best);
        } finally {
            storeState.endRead();
        }
    }

    @Nonnull
    private static Optional<StoredQueryPlan> publishMiss(@Nonnull final RelationalMetric.RelationalCount reason,
                                                  @Nonnull final MetricCollector metricCollector,
                                                  @Nonnull final KeyValueLogMessage message) {
        metricCollector.increment(reason);
        message.addKeyAndValue(LOG_KEY, reason.name());
        return Optional.empty();
    }

    /**
     * Why no key matched, or {@code null} if this is not a stored query. The parts of the key are compared in turn:
     * version, temporary functions, planner options.
     */
    @Nullable
    private static RelationalMetric.RelationalCount queryCacheKeyMiss(@Nonnull final TemplateEntry entry, @Nonnull final QueryCacheKey key) {
        final var sameQuery = entry.keysByQuery.get(key.getCanonicalQueryString());
        if (sameQuery == null || sameQuery.isEmpty()) {
            return null;
        }
        boolean sameVersion = false;
        for (final QueryCacheKey stored : sameQuery) {
            if (stored.getSchemaTemplateVersion() == key.getSchemaTemplateVersion()) {
                if (stored.getAuxiliaryMetadata().equals(key.getAuxiliaryMetadata())) {
                    return RelationalMetric.RelationalCount.STORED_QUERY_PLANS_MISS_PLANNER_CONFIGURATION;
                }
                sameVersion = true;
            }
        }
        return sameVersion
               ? RelationalMetric.RelationalCount.STORED_QUERY_PLANS_MISS_TEMPORARY_FUNCTIONS
               : RelationalMetric.RelationalCount.STORED_QUERY_PLANS_MISS_VERSION;
    }

    @VisibleForTesting
    @Nonnull
    public List<StoredQueryPlan> getPlans(@Nonnull final String templateName) {
        final var entry = byTemplate.get(templateName);
        return entry == null
                ? List.of()
                : entry.plansByKey.values().stream().flatMap(List::stream).collect(ImmutableList.toImmutableList());
    }

    private static final class TemplateEntry {
        /**
         * Lists are immutable and replaced on each add, so a reader sees a whole list.
         */
        @Nonnull
        private final ConcurrentHashMap<QueryCacheKey, List<StoredQueryPlan>> plansByKey = new ConcurrentHashMap<>();

        /**
         * The keys of each warmed query by its canonical text, of all versions. Only tells why a stored query missed.
         * A key is added after its plan, so every key here has a plan.
         */
        @Nonnull
        private final ConcurrentHashMap<String, Set<QueryCacheKey>> keysByQuery = new ConcurrentHashMap<>();
    }
}
