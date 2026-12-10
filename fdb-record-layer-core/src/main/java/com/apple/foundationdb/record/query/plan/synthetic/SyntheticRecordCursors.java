/*
 * SyntheticRecordCursors.java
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
import com.apple.foundationdb.record.PipelineOperation;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBSyntheticRecord;
import com.apple.foundationdb.tuple.Tuple;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.HashSet;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Predicate;

/**
 * Helpers for the plans that generate synthetic records from each of a cursor of seed values: the records generated
 * by a constituent's plan ({@link SyntheticRecordChainPlan}), the sub-plans to run on one record
 * ({@link SyntheticRecordConcatPlan}), the stored records of a scan ({@link SyntheticRecordScanPlan}), or the records
 * found by a lookup ({@link SyntheticLookupPlan}).
 */
@API(API.Status.INTERNAL)
final class SyntheticRecordCursors {
    private SyntheticRecordCursors() {
    }

    /**
     * A function that generates the synthetic records for one seed value.
     *
     * @param <T> the type of the seed values
     */
    @FunctionalInterface
    interface Generator<T> {
        @Nonnull
        RecordCursor<FDBSyntheticRecord> generate(@Nonnull T seed, @Nullable byte[] continuation,
                                                  @Nonnull ExecuteProperties executeProperties);
    }

    /**
     * Generate synthetic records from each seed value, in the order of the seeds, pipelining the generation for
     * several seeds at once. The seeds and the generation run without the skip and limit of the execute properties,
     * which are applied to the records that pass the given filter.
     *
     * @param store the record store to execute in
     * @param seeds a function from a continuation and execute properties to the cursor of seed values
     * @param generator the function that generates the synthetic records for a seed value
     * @param predicate a filter on the generated records, or {@code null} to keep every record
     * @param continuation the continuation from a previous execution
     * @param executeProperties the properties of the execution
     * @param <T> the type of the seed values
     * @return a cursor over the generated records
     */
    @Nonnull
    @SuppressWarnings("PMD.CloseResource")
    static <T> RecordCursor<FDBSyntheticRecord> generateFromEach(@Nonnull FDBRecordStore store,
                                                                 @Nonnull BiFunction<byte[], ExecuteProperties, RecordCursor<T>> seeds,
                                                                 @Nonnull Generator<T> generator,
                                                                 @Nullable Predicate<FDBSyntheticRecord> predicate,
                                                                 @Nullable byte[] continuation,
                                                                 @Nonnull ExecuteProperties executeProperties) {
        final ExecuteProperties unlimitedProperties = executeProperties.clearSkipAndLimit();
        RecordCursor<FDBSyntheticRecord> cursor = RecordCursor.flatMapPipelined(
                seedContinuation -> seeds.apply(seedContinuation, unlimitedProperties),
                (seed, generatedContinuation) -> generator.generate(seed, generatedContinuation, unlimitedProperties),
                continuation,
                store.getPipelineSize(PipelineOperation.SYNTHETIC_RECORD_JOIN));
        if (predicate != null) {
            cursor = cursor.filter(predicate::test);
        }
        return cursor.skipThenLimit(executeProperties.getSkip(), executeProperties.getReturnedRowLimit());
    }

    /**
     * Get a filter that keeps only the first record with each primary key. It remembers the primary keys it has seen,
     * so each execution needs a new one, and it does not remember them across continuations.
     *
     * @return a new filter that removes records with repeated primary keys
     */
    @Nonnull
    static Predicate<FDBSyntheticRecord> distinctPrimaryKeys() {
        final Set<Tuple> seen = new HashSet<>();
        return record -> seen.add(record.getPrimaryKey());
    }
}
