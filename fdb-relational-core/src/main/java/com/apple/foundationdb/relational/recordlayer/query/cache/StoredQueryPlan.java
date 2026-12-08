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
import com.apple.foundationdb.relational.recordlayer.query.QueryPlan;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.Set;

/**
 * A plan warmed for a stored query. It was planned with every index readable.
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

    private StoredQueryPlan(@Nonnull final QueryPlan.PhysicalQueryPlan plan) {
        this.plan = plan;
        this.usedIndexes = ImmutableSet.copyOf(plan.getRecordQueryPlan().getUsedIndexes());
    }

    /**
     * Whether this plan can run on a record store with the given state and the given bound values.
     */
    boolean fits(@Nonnull final RecordStoreState storeState, @Nonnull final EvaluationContext evaluationContext) {
        for (final String index : usedIndexes) {
            if (!storeState.isReadable(index)) {
                return false;
            }
        }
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

    @Override
    public String toString() {
        return plan.getRecordQueryPlan().toString();
    }

    @Nonnull
    public static StoredQueryPlan of(@Nonnull final QueryPlan.PhysicalQueryPlan plan) {
        return new StoredQueryPlan(plan);
    }
}
