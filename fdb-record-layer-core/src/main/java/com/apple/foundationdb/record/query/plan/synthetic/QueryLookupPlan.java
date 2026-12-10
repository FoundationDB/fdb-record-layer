/*
 * QueryLookupPlan.java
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
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.provider.foundationdb.FDBIndexableRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBQueriedRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Look up the records of a stored constituent type with a query. The plan hash, equality and string form are those of
 * the query, so a join of stored record types plans and hashes the same as when it held the queries directly.
 */
@API(API.Status.INTERNAL)
class QueryLookupPlan implements ConstituentLookupPlan {
    @Nonnull
    private final RecordQueryPlan query;

    QueryLookupPlan(@Nonnull RecordQueryPlan query) {
        this.query = query;
    }

    @Nonnull
    public RecordQueryPlan getQuery() {
        return query;
    }

    @Nonnull
    @Override
    public RecordCursor<FDBIndexableRecord<Message>> execute(@Nonnull FDBRecordStore store,
                                                            @Nonnull EvaluationContext context,
                                                            @Nullable byte[] continuation,
                                                            @Nonnull ExecuteProperties executeProperties) {
        return query.execute(store, context, continuation, executeProperties).map(FDBQueriedRecord::getStoredRecord);
    }

    @Override
    public String toString() {
        return query.toString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        return query.equals(((QueryLookupPlan)o).query);
    }

    @Override
    public int hashCode() {
        return query.hashCode();
    }

    @Override
    public int planHash(@Nonnull PlanHashMode mode) {
        return query.planHash(mode);
    }
}
