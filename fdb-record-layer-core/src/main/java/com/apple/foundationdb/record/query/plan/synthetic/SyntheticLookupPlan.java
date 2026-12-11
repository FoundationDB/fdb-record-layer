/*
 * SyntheticLookupPlan.java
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

package com.apple.foundationdb.record.query.plan.synthetic;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.ObjectPlanHash;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.provider.foundationdb.FDBIndexableRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.query.expressions.QueryComponent;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Objects;

/**
 * Look up the records of a synthetic constituent type by generating them from the records they are made of. A seed
 * lookup finds the records of one constituent of the synthetic type, a plan generates the synthetic records from each
 * of those, and a filter keeps the ones that satisfy the join conditions. The seed lookup can itself be one of these,
 * so the lookup reaches down to stored records.
 *
 * <p>The seed lookup only uses the join conditions that can be expressed on the seed constituent, and a condition
 * through a repeated field only requires that some element matches. The filter checks every join condition on each
 * generated record, so the result is exact. Each synthetic record is generated from exactly one seed record, so the
 * result has no duplicates as long as the seed lookup has none.</p>
 */
@API(API.Status.INTERNAL)
class SyntheticLookupPlan implements ConstituentLookupPlan {
    private static final ObjectPlanHash BASE_HASH = new ObjectPlanHash("Synthetic-Lookup-Plan");

    @Nonnull
    private final ConstituentLookupPlan seed;
    @Nonnull
    private final SyntheticRecordFromStoredRecordPlan plan;
    @Nullable
    private final QueryComponent filter;

    SyntheticLookupPlan(@Nonnull ConstituentLookupPlan seed,
                        @Nonnull SyntheticRecordFromStoredRecordPlan plan,
                        @Nullable QueryComponent filter) {
        this.seed = seed;
        this.plan = plan;
        this.filter = filter;
    }

    @Nonnull
    public ConstituentLookupPlan getSeed() {
        return seed;
    }

    @Nonnull
    public SyntheticRecordFromStoredRecordPlan getPlan() {
        return plan;
    }

    @Nullable
    public QueryComponent getFilter() {
        return filter;
    }

    @Nonnull
    @Override
    public RecordCursor<FDBIndexableRecord<Message>> execute(@Nonnull FDBRecordStore store,
                                                            @Nonnull EvaluationContext context,
                                                            @Nullable byte[] continuation,
                                                            @Nonnull ExecuteProperties executeProperties) {
        return SyntheticRecordCursors.generateFromEach(store,
                        (seedContinuation, properties) -> seed.execute(store, context, seedContinuation, properties),
                        (seedRecord, generatedContinuation, properties) -> plan.execute(store, seedRecord, generatedContinuation, properties),
                        filter == null ? null : record -> Boolean.TRUE.equals(filter.eval(store, context, record)),
                        continuation, executeProperties)
                .map(syntheticRecord -> (FDBIndexableRecord<Message>)syntheticRecord);
    }

    @Override
    public String toString() {
        return "(" + seed + " => " + plan + (filter == null ? "" : " | " + filter) + ")";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final SyntheticLookupPlan that = (SyntheticLookupPlan)o;
        return seed.equals(that.seed) && plan.equals(that.plan) && Objects.equals(filter, that.filter);
    }

    @Override
    public int hashCode() {
        return Objects.hash(seed, plan, filter);
    }

    @Override
    public int planHash(@Nonnull PlanHashMode mode) {
        return PlanHashable.objectsPlanHash(mode, BASE_HASH, seed, plan, filter);
    }
}
