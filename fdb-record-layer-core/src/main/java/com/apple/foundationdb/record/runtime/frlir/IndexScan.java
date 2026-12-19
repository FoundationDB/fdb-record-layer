/*
 * IndexScan.java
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
import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.Execution;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.apple.foundationdb.record.ir.runtime.RecordValues;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.ir.runtime.StreamValue;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.provider.foundationdb.IndexScanRange;
import com.apple.foundationdb.record.query.plan.ScanComparisons;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The Java side of the module {@code IndexScan} of the runtime library: the scans of indexes over a range of their
 * keys, as {@link com.apple.foundationdb.record.query.plan.plans.RecordQueryIndexPlan} runs them, without the fetch of
 * the records. There is one function for each scan type, and each function accepts the index types whose maintainers
 * scan with that type over a plain range of keys, an {@link IndexScanRange}. The maintainer of the index, which the
 * store chooses by the index type, does the work that differs between the index types.
 */
@API(API.Status.EXPERIMENTAL)
public final class IndexScan {
    /**
     * The index types of a scan with the type {@link IndexScanType#BY_VALUE}.
     */
    @Nonnull
    private static final ImmutableSet<String> BY_VALUE_INDEX_TYPES = ImmutableSet.of(IndexTypes.VALUE,
            IndexTypes.VERSION, IndexTypes.PERMUTED_MIN, IndexTypes.PERMUTED_MAX);

    /**
     * The index types of a scan with the type {@link IndexScanType#BY_GROUP}: the aggregate indexes of
     * {@code AtomicMutationIndexMaintainer}, the group side of the permuted indexes, and the bitmap index.
     */
    @Nonnull
    @SuppressWarnings("deprecation") // the deprecated MIN_EVER and MAX_EVER indexes can still be scanned
    private static final ImmutableSet<String> BY_GROUP_INDEX_TYPES = ImmutableSet.of(IndexTypes.COUNT,
            IndexTypes.COUNT_NOT_NULL, IndexTypes.COUNT_UPDATES, IndexTypes.SUM, IndexTypes.MIN_EVER_LONG,
            IndexTypes.MAX_EVER_LONG, IndexTypes.MIN_EVER_TUPLE, IndexTypes.MAX_EVER_TUPLE, IndexTypes.MAX_EVER_VERSION,
            IndexTypes.MIN_EVER, IndexTypes.MAX_EVER, IndexTypes.PERMUTED_MIN, IndexTypes.PERMUTED_MAX,
            IndexTypes.BITMAP_VALUE);

    private IndexScan() {
    }

    /**
     * Returns the call site of {@code byValue<E>(index: string, comparisons: Comparisons.comparisons,
     * reverse: boolean, shape: meta<E>) -> stream<E>}, the scan with the type {@link IndexScanType#BY_VALUE} of an
     * index of the type value, version, permuted_min, or permuted_max, see {@link #scan}.
     *
     * @param specialization the specialization
     * @return the call site
     * @throws IllegalArgumentException if the type that the token stands for is not a record of two records
     */
    @Nonnull
    public static CallSite byValue(@Nonnull final Specialization specialization) {
        return scan(specialization, IndexScanType.BY_VALUE, BY_VALUE_INDEX_TYPES);
    }

    /**
     * Returns the call site of {@code byGroup<E>(index: string, comparisons: Comparisons.comparisons,
     * reverse: boolean, shape: meta<E>) -> stream<E>}, the scan with the type {@link IndexScanType#BY_GROUP} of an
     * aggregate index, see {@link #scan}. Its entries have no primary keys.
     *
     * @param specialization the specialization
     * @return the call site
     * @throws IllegalArgumentException if the type that the token stands for is not a record of two records
     */
    @Nonnull
    public static CallSite byGroup(@Nonnull final Specialization specialization) {
        return scan(specialization, IndexScanType.BY_GROUP, BY_GROUP_INDEX_TYPES);
    }

    /**
     * Returns the call site of a scan with a scan type. A call gives a stream that reads nothing yet. Each cursor on
     * the stream scans the entries of the index in the store of its run:
     * <ol>
     *     <li>The metadata of the store gives the index of the name, which must be of one of the index types.</li>
     *     <li>The comparisons give a range of keys, see {@link ScanComparisons#toTupleRange}.</li>
     *     <li>The store scans the range with the scan type from the continuation of the cursor, in the order of the
     *     keys or in the reverse order, within the limits of the execute properties of the run.</li>
     *     <li>Each entry becomes a value of the type that the token stands for: a record of two records, whose fields
     *     are the items of the key and of the value of the entry, see {@link RecordValues#fromTuple}.</li>
     * </ol>
     */
    @Nonnull
    private static CallSite scan(@Nonnull final Specialization specialization, @Nonnull final IndexScanType scanType,
                                 @Nonnull final ImmutableSet<String> indexTypes) {
        final IRecordType entryType =
                (IRecordType)((IStreamType)specialization.reference().type().resultType()).elementType();
        Preconditions.checkArgument(entryType.fields().size() == 2
                        && entryType.fields().stream().allMatch(field -> field.type() instanceof IRecordType
                                && !field.type().isNullable()),
                "the shape of an index entry is a record of two records, the key and the value of the entry");
        return (execution, arguments) -> {
            final String indexName = (String)Objects.requireNonNull(arguments.get(0));
            final ScanComparisons comparisons = (ScanComparisons)Objects.requireNonNull(arguments.get(1));
            final boolean reverse = (Boolean)Objects.requireNonNull(arguments.get(2));
            final StreamValue entries = (run, continuation) -> scanIndex(run.store(), run, scanType, indexTypes,
                    indexName, comparisons, reverse, entryType, continuation);
            return CompletableFuture.completedFuture(entries);
        };
    }

    @Nonnull
    private static <M extends Message> RecordCursor<QueryResult> scanIndex(
            @Nonnull final FDBRecordStoreBase<M> store, @Nonnull final Execution run,
            @Nonnull final IndexScanType scanType, @Nonnull final ImmutableSet<String> indexTypes,
            @Nonnull final String indexName, @Nonnull final ScanComparisons comparisons, final boolean reverse,
            @Nonnull final IRecordType entryType, @Nullable final byte[] continuation) {
        final Index index = store.getRecordMetaData().getIndex(indexName);
        if (!indexTypes.contains(index.getType())) {
            throw new RecordCoreException("the scan type of an index scan must fit the type of the index")
                    .addLogInfo(LogMessageKeys.INDEX_NAME, indexName)
                    .addLogInfo(LogMessageKeys.INDEX_TYPE, index.getType())
                    .addLogInfo(LogMessageKeys.SCAN_TYPE, scanType);
        }
        final TupleRange range = comparisons.toTupleRange(store, run.evaluationContext());
        final ExecutableProgram program = run.program();
        return store.scanIndex(index, new IndexScanRange(scanType, range), continuation,
                        run.executeProperties().asScanProperties(reverse))
                .map(entry -> QueryResult.ofComputed(RecordValues.fromTuple(program, entryType,
                        Tuple.from(entry.getKey(), entry.getValue()))));
    }
}
