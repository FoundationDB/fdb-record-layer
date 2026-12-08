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
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

    /**
     * Plans by template name, then by cache key with every index readable. The lists are immutable and replaced on
     * each add, so a reader sees a whole list.
     */
    @Nonnull
    private final ConcurrentHashMap<String, ConcurrentHashMap<QueryCacheKey, List<StoredQueryPlan>>> byTemplate =
            new ConcurrentHashMap<>();

    /**
     * Adds a plan unless a plan with an equal constraint is already stored under the key.
     *
     * @param templateName the schema template name
     * @param key the cache key of the query, planned with every index readable
     * @param plan the plan
     */
    public void add(@Nonnull final String templateName, @Nonnull final QueryCacheKey key, @Nonnull final StoredQueryPlan plan) {
        Assert.thatUnchecked(key.getPlannerConfiguration().getReadableIndexes().isEmpty(), ErrorCode.INTERNAL_ERROR,
                "stored-query plan was not planned with every index readable");
        byTemplate.computeIfAbsent(templateName, name -> new ConcurrentHashMap<>())
                .compute(key, (k, plans) -> {
                    if (plans != null && plans.stream().anyMatch(stored -> stored.getConstraint().equals(plan.getConstraint()))) {
                        return plans;
                    }
                    return plans == null
                            ? List.of(plan)
                            : ImmutableList.<StoredQueryPlan>builder().addAll(plans).add(plan).build();
                });
    }

    /**
     * Finds the cheapest stored-query plan that fits the record store and the bound values.
     *
     * @param templateName the schema template name
     * @param key the cache key of the query
     * @param evaluationContext the bound values
     * @param storeState the state of the record store the query runs on
     * @param costModel orders plans from cheapest to most expensive
     * @return the plan, or empty if none fits
     */
    @Nonnull
    public Optional<StoredQueryPlan> lookup(@Nonnull final String templateName,
                                       @Nonnull final QueryCacheKey key,
                                       @Nonnull final EvaluationContext evaluationContext,
                                       @Nonnull final RecordStoreState storeState,
                                       @Nonnull final Comparator<RecordQueryPlan> costModel) {
        final var plansByKey = byTemplate.get(templateName);
        if (plansByKey == null) {
            return Optional.empty();
        }
        final var candidates = plansByKey.get(key.withAllIndexesReadable());
        if (candidates == null) {
            return Optional.empty();
        }
        storeState.beginRead();
        try {
            StoredQueryPlan best = null;
            for (final StoredQueryPlan candidate : candidates) {
                if (candidate.fits(storeState, evaluationContext)
                        && (best == null || costModel.compare(candidate.getRecordQueryPlan(), best.getRecordQueryPlan()) < 0)) {
                    best = candidate;
                }
            }
            return Optional.ofNullable(best);
        } finally {
            storeState.endRead();
        }
    }

    @VisibleForTesting
    @Nonnull
    public List<StoredQueryPlan> getPlans(@Nonnull final String templateName) {
        final Map<QueryCacheKey, List<StoredQueryPlan>> plansByKey = byTemplate.getOrDefault(templateName, new ConcurrentHashMap<>());
        return plansByKey.values().stream().flatMap(List::stream).collect(ImmutableList.toImmutableList());
    }
}
