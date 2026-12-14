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
 * Look up the records of a synthetic constituent type. A seed lookup finds the records of one constituent, a plan
 * generates the synthetic records from each of those, and a filter keeps the ones that satisfy the join conditions.
 */
@API(API.Status.INTERNAL)
record SyntheticLookupPlan(@Nonnull ConstituentLookupPlan seed, @Nonnull SyntheticRecordFromStoredRecordPlan plan,
                           @Nullable QueryComponent filter) implements ConstituentLookupPlan {
    private static final ObjectPlanHash BASE_HASH = new ObjectPlanHash("Synthetic-Lookup-Plan");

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

    @Nonnull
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
    public int planHash(@Nonnull PlanHashMode mode) {
        return PlanHashable.objectsPlanHash(mode, BASE_HASH, seed, plan, filter);
    }
}
