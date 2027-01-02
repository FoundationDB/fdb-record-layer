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
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.ir.runtime.StreamValue;
import com.apple.foundationdb.record.ir.runtime.UnionValue;
import com.apple.foundationdb.record.provider.foundationdb.FDBQueriedRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.ScanComparisons;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Objects;
import java.util.Optional;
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
     * The type can be a record type or a union of record types. A record type has no name, so the scan converts
     * every record into it, whatever its record type is. A union of record types must be a tagged union whose tags
     * are the names of record types. The scan converts a record into the member type of the tag with the name of
     * its record type, and gives a union value of that tag and the converted record. The union value keeps the parts
     * of the query result, the queried record and the primary key. The scan skips a record of a record type that the
     * union does not name: the union states which record types the plan reads, as the record types of a
     * {@code RecordQueryTypeFilterPlan} do.
     *
     * @param specialization the specialization
     * @return the call site
     * @throws IllegalArgumentException if the type is a union that is not a tagged union of record types
     */
    @Nonnull
    public static CallSite scan(@Nonnull final Specialization specialization) {
        final IType elementType = ((IStreamType)specialization.reference().type().resultType()).elementType();
        final Shape shape = elementType instanceof IUnionType union
                ? unionShape(union)
                : recordShape(CascadesTypeConverter.toCascades(elementType));
        return (execution, arguments) -> {
            final ScanComparisons comparisons = (ScanComparisons)Objects.requireNonNull(arguments.get(0));
            final boolean reverse = (Boolean)Objects.requireNonNull(arguments.get(1));
            final StreamValue stream = (run, continuation) -> scanRecords(run.store(), run.evaluationContext(),
                    run.executeProperties(), comparisons, reverse, shape, continuation);
            return CompletableFuture.completedFuture(stream);
        };
    }

    /**
     * Returns the shape that converts every record into one record type.
     */
    @Nonnull
    private static Shape recordShape(@Nonnull final Type flowedType) {
        return (context, queriedRecord) -> QueryResult.fromQueriedRecord(flowedType, context, queriedRecord);
    }

    /**
     * Returns the shape of a tagged union of record types. For each tag, it holds the number of the tag and the
     * Cascades type of the member, by the name of the tag, which is the name of a record type.
     */
    @Nonnull
    private static Shape unionShape(@Nonnull final IUnionType union) {
        final IEnumType discriminator = union.discriminator().orElseThrow(() -> new IllegalArgumentException(
                "a scan gives a union only if the union is tagged by the names of record types"));
        final ImmutableMap.Builder<String, UnionMember> builder = ImmutableMap.builder();
        for (final IEnumType.Value tag : discriminator.values()) {
            final IType member = union.memberType(tag).orElseThrow();
            Preconditions.checkArgument(member instanceof IRecordType && !member.isNullable(),
                    "a member of a union that a scan gives must be a record type that is not nullable");
            builder.put(tag.name(), new UnionMember(tag.number(), CascadesTypeConverter.toCascades(member)));
        }
        final ImmutableMap<String, UnionMember> members = builder.build();
        return (context, queriedRecord) -> {
            final UnionMember member = members.get(queriedRecord.getRecordType().getName());
            if (member == null) {
                return null;
            }
            final QueryResult result = QueryResult.fromQueriedRecord(member.type(), context, queriedRecord);
            return result.withComputed(new UnionValue(member.tag(), result.getDatum()));
        };
    }

    @Nonnull
    private static <M extends Message> RecordCursor<QueryResult> scanRecords(
            @Nonnull final FDBRecordStoreBase<M> store, @Nonnull final EvaluationContext context,
            @Nonnull final ExecuteProperties executeProperties, @Nonnull final ScanComparisons comparisons,
            final boolean reverse, @Nonnull final Shape shape, @Nullable final byte[] continuation) {
        final TupleRange range = comparisons.toTupleRange(store, context);
        return store.scanRecords(range.getLow(), range.getHigh(), range.getLowEndpoint(), range.getHighEndpoint(),
                        continuation, executeProperties.asScanProperties(reverse))
                .map(store::queriedRecord)
                .map(queriedRecord -> Optional.ofNullable(shape.result(context, queriedRecord)))
                .filter(Optional::isPresent)
                .map(Optional::get);
    }

    /**
     * How a scan turns a queried record into an element of its stream.
     */
    @FunctionalInterface
    private interface Shape {
        /**
         * Returns the element of a queried record.
         *
         * @param context the evaluation context of the run
         * @param queriedRecord the queried record
         * @return the element, or null if the scan skips the record
         */
        @Nullable
        QueryResult result(@Nonnull EvaluationContext context, @Nonnull FDBQueriedRecord<?> queriedRecord);
    }

    /**
     * A member of a tagged union of record types: the number of its tag and its Cascades type.
     *
     * @param tag the number of the tag
     * @param type the Cascades type of the member
     */
    private record UnionMember(long tag, @Nonnull Type type) {
    }
}
