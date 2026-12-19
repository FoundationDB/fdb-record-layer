/*
 * Scan.java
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

package com.apple.foundationdb.record.runtime.frlir;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.ir.cascades.CascadesTypeConverter;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.ir.runtime.StreamValue;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.ScanComparisons;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The Java side of the module {@code Scan} of the runtime library: the scan of the records of a record store, as
 * {@link com.apple.foundationdb.record.query.plan.plans.RecordQueryScanPlan#executePlan} runs it.
 */
@API(API.Status.EXPERIMENTAL)
public final class Scan {
    private Scan() {
    }

    /**
     * Returns the call site of
     * {@code scan<T>(comparisons: Comparisons.comparisons, reverse: boolean, shape: meta<T>) -> stream<T>}. A call
     * gives a stream that reads nothing yet. Each cursor on the stream scans the records of the store of its run:
     * <ol>
     *     <li>The comparisons give a range of primary keys, see {@link ScanComparisons#toTupleRange}.</li>
     *     <li>The store scans the range from the continuation of the cursor, in the order of the primary keys or in
     *     the reverse order, within the limits of the execute properties of the run.</li>
     *     <li>Each record becomes a query result of the type that the token stands for, the flowed type of the plan,
     *     see {@link QueryResult#fromQueriedRecord}. The specialization gives that type.</li>
     * </ol>
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite scan(@Nonnull final Specialization specialization) {
        final Type flowedType = CascadesTypeConverter.toCascades(
                ((IStreamType)specialization.reference().type().resultType()).elementType());
        return (execution, arguments) -> {
            final ScanComparisons comparisons = (ScanComparisons)Objects.requireNonNull(arguments.get(0));
            final boolean reverse = (Boolean)Objects.requireNonNull(arguments.get(1));
            final StreamValue stream = (run, continuation) -> scanRecords(run.store(), run.evaluationContext(),
                    run.executeProperties(), comparisons, reverse, flowedType, continuation);
            return CompletableFuture.completedFuture(stream);
        };
    }

    @Nonnull
    private static <M extends Message> RecordCursor<QueryResult> scanRecords(
            @Nonnull final FDBRecordStoreBase<M> store, @Nonnull final EvaluationContext context,
            @Nonnull final ExecuteProperties executeProperties, @Nonnull final ScanComparisons comparisons,
            final boolean reverse, @Nonnull final Type flowedType, @Nullable final byte[] continuation) {
        final TupleRange range = comparisons.toTupleRange(store, context);
        return store.scanRecords(range.getLow(), range.getHigh(), range.getLowEndpoint(), range.getHighEndpoint(),
                        continuation, executeProperties.asScanProperties(reverse))
                .map(store::queriedRecord)
                .map(queriedRecord -> QueryResult.fromQueriedRecord(flowedType, context, queriedRecord));
    }
}
