/*
 * StoredQueryPlan.java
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
import com.apple.foundationdb.record.query.plan.QueryPlanConstraint;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.relational.api.metadata.StoredQuery;
import com.apple.foundationdb.relational.recordlayer.query.QueryPlan;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.Map;
import java.util.Set;

/**
 * A plan warmed for one case of a stored query. It was planned with every index readable.
 */
@API(API.Status.EXPERIMENTAL)
public final class StoredQueryPlan {

    @Nonnull
    private final QueryPlan.PhysicalQueryPlan plan;

    /**
     * Computed once: the plan does not change, and getting the used indexes walks the whole plan.
     */
    @Nonnull
    private final Set<String> usedIndexes;

    @Nonnull
    private final String storedQueryName;

    @Nonnull
    private final Map<String, StoredQuery.ParameterState> preparedCase;

    private StoredQueryPlan(@Nonnull final QueryPlan.PhysicalQueryPlan plan,
                            @Nonnull final String storedQueryName,
                            @Nonnull final Map<String, StoredQuery.ParameterState> preparedCase) {
        this.plan = plan;
        this.usedIndexes = ImmutableSet.copyOf(plan.getRecordQueryPlan().getUsedIndexes());
        this.storedQueryName = storedQueryName;
        this.preparedCase = ImmutableMap.copyOf(preparedCase);
    }

    /**
     * Whether every index the plan uses is readable in the record store.
     */
    boolean matchesIndexes(@Nonnull final RecordStoreState storeState) {
        for (final String index : usedIndexes) {
            if (!storeState.isReadable(index)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the plan's constraint holds for the bound values.
     */
    boolean matchesConstraint(@Nonnull final EvaluationContext evaluationContext) {
        return plan.getConstraint().compileTimeEval(evaluationContext);
    }

    @Nonnull
    public QueryPlan.PhysicalQueryPlan getPlan() {
        return plan;
    }

    @Nonnull
    QueryPlanConstraint getConstraint() {
        return plan.getConstraint();
    }

    @Nonnull
    RecordQueryPlan getRecordQueryPlan() {
        return plan.getRecordQueryPlan();
    }

    @Nonnull
    public String getStoredQueryName() {
        return storedQueryName;
    }

    /**
     * The prepared case this plan was warmed for; empty if the stored query declares no parameters.
     */
    @Nonnull
    public Map<String, StoredQuery.ParameterState> getPreparedCase() {
        return preparedCase;
    }

    @Override
    public String toString() {
        return storedQueryName + preparedCase + "||" + plan.getRecordQueryPlan();
    }

    @Nonnull
    public static StoredQueryPlan of(@Nonnull final QueryPlan.PhysicalQueryPlan plan,
                                     @Nonnull final String storedQueryName,
                                     @Nonnull final Map<String, StoredQuery.ParameterState> preparedCase) {
        return new StoredQueryPlan(plan, storedQueryName, preparedCase);
    }
}
