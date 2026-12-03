/*
 * SyntheticRecordChainPlan.java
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
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.ObjectPlanHash;
import com.apple.foundationdb.record.PipelineOperation;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.provider.foundationdb.FDBIndexableRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBSyntheticRecord;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Objects;
import java.util.Set;

/**
 * A plan that generates synthetic records of a type with a synthetic constituent in two steps: an inner plan generates
 * the records of the constituent's synthetic type from a record, and an outer plan then generates records of the
 * outer type from each of those.
 *
 * <p>For example, records of a joined type whose constituent is an unnested type are generated from a stored record
 * by unnesting it into records of the unnested type, and then joining each of those to the other constituents.</p>
 */
@API(API.Status.INTERNAL)
class SyntheticRecordChainPlan implements SyntheticRecordFromStoredRecordPlan {
    private static final ObjectPlanHash BASE_HASH = new ObjectPlanHash("Synthetic-Record-Chain-Plan");

    @Nonnull
    private final SyntheticRecordFromStoredRecordPlan innerPlan;
    @Nonnull
    private final SyntheticRecordFromStoredRecordPlan outerPlan;

    SyntheticRecordChainPlan(@Nonnull SyntheticRecordFromStoredRecordPlan innerPlan,
                             @Nonnull SyntheticRecordFromStoredRecordPlan outerPlan) {
        this.innerPlan = innerPlan;
        this.outerPlan = outerPlan;
    }

    @Nonnull
    public SyntheticRecordFromStoredRecordPlan getInnerPlan() {
        return innerPlan;
    }

    @Nonnull
    public SyntheticRecordFromStoredRecordPlan getOuterPlan() {
        return outerPlan;
    }

    @Nonnull
    @Override
    public Set<String> getStoredRecordTypes() {
        return innerPlan.getStoredRecordTypes();
    }

    @Nonnull
    @Override
    public Set<String> getSyntheticRecordTypes() {
        return outerPlan.getSyntheticRecordTypes();
    }

    @Nonnull
    @Override
    @SuppressWarnings("PMD.CloseResource")
    public <M extends Message> RecordCursor<FDBSyntheticRecord> execute(@Nonnull FDBRecordStore store,
                                                                        @Nonnull FDBIndexableRecord<M> record,
                                                                        @Nullable byte[] continuation,
                                                                        @Nonnull ExecuteProperties executeProperties) {
        // Distinct inner records produce outer records with distinct primary keys, as the outer primary key contains
        // the inner one, so the result needs no duplicate elimination.
        final ExecuteProperties baseProperties = executeProperties.clearSkipAndLimit();
        return RecordCursor.flatMapPipelined(
                        innerContinuation -> innerPlan.execute(store, record, innerContinuation, baseProperties),
                        (innerRecord, outerContinuation) -> outerPlan.execute(store, innerRecord, outerContinuation, baseProperties),
                        continuation,
                        store.getPipelineSize(PipelineOperation.SYNTHETIC_RECORD_JOIN))
                .skipThenLimit(executeProperties.getSkip(), executeProperties.getReturnedRowLimit());
    }

    @Override
    public String toString() {
        return innerPlan + " => " + outerPlan;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final SyntheticRecordChainPlan that = (SyntheticRecordChainPlan)o;
        return innerPlan.equals(that.innerPlan) && outerPlan.equals(that.outerPlan);
    }

    @Override
    public int hashCode() {
        return Objects.hash(innerPlan, outerPlan);
    }

    @Override
    public int planHash(@Nonnull final PlanHashMode mode) {
        return PlanHashable.objectsPlanHash(mode, BASE_HASH, innerPlan, outerPlan);
    }
}
