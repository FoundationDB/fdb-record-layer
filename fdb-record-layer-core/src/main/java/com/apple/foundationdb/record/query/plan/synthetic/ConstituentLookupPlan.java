/*
 * ConstituentLookupPlan.java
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
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.provider.foundationdb.FDBIndexableRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * A plan that looks up the records of one constituent of a {@link com.apple.foundationdb.record.metadata.JoinedRecordType}
 * that match the join conditions bound in an {@link EvaluationContext}. The records of a stored constituent type are
 * queried directly ({@link QueryLookupPlan}). Those of a synthetic constituent type are generated from the stored
 * records they are made of ({@link SyntheticLookupPlan}), so that a lookup only ever reads stored records and indexes
 * on stored record types.
 */
@API(API.Status.INTERNAL)
interface ConstituentLookupPlan extends PlanHashable {
    /**
     * Look up the records of the constituent that match the join conditions bound in the given context.
     *
     * @param store the record store to look up records in
     * @param context the context that binds the values of the join conditions
     * @param continuation the continuation from a previous execution of this plan
     * @param executeProperties the properties of the execution
     * @return a cursor over the matching records of the constituent
     */
    @Nonnull
    RecordCursor<FDBIndexableRecord<Message>> execute(@Nonnull FDBRecordStore store,
                                                     @Nonnull EvaluationContext context,
                                                     @Nullable byte[] continuation,
                                                     @Nonnull ExecuteProperties executeProperties);
}
