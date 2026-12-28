/*
 * Fetch.java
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
import com.apple.foundationdb.record.ExecuteState;
import com.apple.foundationdb.record.PipelineOperation;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.ir.cascades.CascadesTypeConverter;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.Execution;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.apple.foundationdb.record.ir.runtime.RecordValues;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.ir.runtime.StreamValue;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoredRecord;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The Java side of the module {@code Fetch} of the runtime library: the load of records by their primary keys, as
 * {@code RecordQueryFetchFromPartialRecordPlan} and {@code RecordQueryLoadByKeysPlan} run it. The result of each key
 * is an outcome of the module {@code Try}, so that the code that uses it decides what a missing record means.
 */
@API(API.Status.EXPERIMENTAL)
public final class Fetch {
    /**
     * The message of the failure for a primary key that has no record. The primary key goes into the log information.
     */
    @Nonnull
    private static final String MISSING_RECORD = "no record has the primary key";

    private Fetch() {
    }

    /**
     * Returns the call site of
     * {@code fetch<K, R>(_ upstream: stream<K>, shape: meta<R>) -> stream<Try.of<R>>}. A call gives a stream that
     * reads nothing yet. Each cursor on the stream opens a cursor on the upstream, from the same continuation, and
     * loads the record of each of its keys:
     * <ol>
     *     <li>A key becomes the tuple of the primary key, see {@link RecordValues#toTuple}.</li>
     *     <li>The store loads the record, with the execute state of the run, so that the loads count against its
     *     limits. The loads run in parallel, with the pipeline size of {@link PipelineOperation#KEY_TO_RECORD}, and
     *     the results keep the order of the keys.</li>
     *     <li>A record becomes a value of the type that the token stands for, see
     *     {@link QueryResult#fromQueriedRecord}, in a success. The result keeps the queried record and the primary
     *     key. A primary key without a record gives a failure, with the primary key in its log information.</li>
     * </ol>
     * The continuation of a result is the continuation of its key in the upstream.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite fetch(@Nonnull final Specialization specialization) {
        final IFunctionType type = specialization.reference().type();
        final Shapes shapes = new Shapes(((IStreamType)type.parameterTypes().get(0)).elementType(),
                (IRecordType)((IStreamType)type.resultType()).elementType());
        return (execution, arguments) -> {
            final StreamValue upstream = (StreamValue)Objects.requireNonNull(arguments.get(0));
            final StreamValue fetched = (run, continuation) ->
                    loadRecords(run.store(), run, upstream.open(run, continuation), shapes);
            return CompletableFuture.completedFuture(fetched);
        };
    }

    @Nonnull
    private static <M extends Message> RecordCursor<QueryResult> loadRecords(
            @Nonnull final FDBRecordStoreBase<M> store, @Nonnull final Execution run,
            @Nonnull final RecordCursor<QueryResult> keys, @Nonnull final Shapes shapes) {
        final ExecutableProgram program = run.program();
        final ExecuteState state = run.executeProperties().getState();
        return keys.mapPipelined(key -> {
            final Tuple primaryKey =
                    RecordValues.toTuple(program, shapes.keyType(), Objects.requireNonNull(key.getDatum()));
            return store.loadRecordInternal(primaryKey, state, false).thenApply(record -> record == null
                    ? QueryResult.ofComputed(missing(program, shapes, primaryKey))
                    : loaded(store, run, shapes, record));
        }, store.getPipelineSize(PipelineOperation.KEY_TO_RECORD));
    }

    /**
     * Returns the success of a record that the store loaded, with the queried record and the primary key of the
     * record.
     */
    @Nonnull
    private static <M extends Message> QueryResult loaded(@Nonnull final FDBRecordStoreBase<M> store,
                                                          @Nonnull final Execution run, @Nonnull final Shapes shapes,
                                                          @Nonnull final FDBStoredRecord<M> record) {
        final QueryResult result = QueryResult.fromQueriedRecord(shapes.recordType(), run.evaluationContext(),
                store.queriedRecord(record));
        return result.withComputed(RecordValues.record(run.program(), shapes.outcomeType(),
                Arrays.asList(result.getDatum(), null)));
    }

    /**
     * Returns the failure of a primary key that has no record.
     */
    @Nonnull
    private static Message missing(@Nonnull final ExecutableProgram program, @Nonnull final Shapes shapes,
                                   @Nonnull final Tuple primaryKey) {
        final Message info = RecordValues.record(program, shapes.infoType(),
                Arrays.asList(LogMessageKeys.PRIMARY_KEY.toString(), primaryKey.toString()));
        final Message failure = RecordValues.record(program, shapes.failureType(),
                Arrays.asList(MISSING_RECORD, ImmutableList.of(info)));
        return RecordValues.record(program, shapes.outcomeType(), Arrays.asList(null, failure));
    }

    /**
     * The types of a specialization of the fetch: the type of a key, and the type of an outcome, {@code Try.of<R>},
     * with the parts that the fetch builds.
     */
    private static final class Shapes {
        @Nonnull
        private final IType keyType;
        @Nonnull
        private final IRecordType outcomeType;
        @Nonnull
        private final Type recordType;
        @Nonnull
        private final IRecordType failureType;
        @Nonnull
        private final IRecordType infoType;

        private Shapes(@Nonnull final IType keyType, @Nonnull final IRecordType outcomeType) {
            this.keyType = keyType;
            this.outcomeType = outcomeType;
            // the fields of Try.of<R> are the value, a nullable R, and the failure
            this.recordType =
                    CascadesTypeConverter.toCascades(outcomeType.fields().get(0).type().withNullability(false));
            // the failure field is a nullable record, and linking registers the record types as the program has them
            this.failureType = (IRecordType)outcomeType.fields().get(1).type();
            this.infoType = (IRecordType)((IArrayType)failureType.fields().get(1).type()).elementType();
        }

        @Nonnull
        IType keyType() {
            return keyType;
        }

        @Nonnull
        IRecordType outcomeType() {
            return outcomeType;
        }

        @Nonnull
        Type recordType() {
            return recordType;
        }

        @Nonnull
        IRecordType failureType() {
            return failureType;
        }

        @Nonnull
        IRecordType infoType() {
            return infoType;
        }
    }
}
