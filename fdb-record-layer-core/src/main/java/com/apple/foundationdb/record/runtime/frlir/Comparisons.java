/*
 * Comparisons.java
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
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.RecordValues;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.query.expressions.Comparisons.Comparison;
import com.apple.foundationdb.record.query.expressions.Comparisons.NullComparison;
import com.apple.foundationdb.record.query.expressions.Comparisons.SimpleComparison;
import com.apple.foundationdb.record.query.expressions.Comparisons.Type;
import com.apple.foundationdb.record.query.plan.ScanComparisons;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The Java side of the module {@code Comparisons} of the runtime library: the comparisons of a scan of primary keys,
 * see {@link Scan}. A value of the extern type {@code comparison} is a {@link Comparison} of the record layer, and a
 * value of the extern type {@code comparisons} is a {@link ScanComparisons}. Each function that makes a comparison
 * makes the comparison of its {@link Type}, with the argument as the comparand, which a scan compares with a field of
 * the primary key.
 */
@API(API.Status.EXPERIMENTAL)
public final class Comparisons {
    private Comparisons() {
    }

    /**
     * Returns the call site of {@code of(equals: [comparison], inequals: [comparison]) -> comparisons}:
     * {@code new ScanComparisons(equals, inequals)}. The equality comparisons are one for each field of the primary
     * key, in order, and the inequality comparisons are of the next field. {@link ScanComparisons} rejects a
     * comparison of the other kind in either list.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite of(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(new ScanComparisons(
                comparisons(arguments.get(0)), ImmutableSet.copyOf(comparisons(arguments.get(1)))));
    }

    /**
     * Returns the call site of {@code eq<V>(_ comparand: V) -> comparison}, a comparison of the type
     * {@link Type#EQUALS}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite eq(@Nonnull final Specialization specialization) {
        return comparison(Type.EQUALS);
    }

    /**
     * Returns the call site of {@code notDistinctFrom<V>(_ comparand: V) -> comparison}, a comparison of the type
     * {@link Type#NOT_DISTINCT_FROM}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite notDistinctFrom(@Nonnull final Specialization specialization) {
        return comparison(Type.NOT_DISTINCT_FROM);
    }

    /**
     * Returns the call site of {@code isNull() -> comparison}, a comparison of the type {@link Type#IS_NULL}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite isNull(@Nonnull final Specialization specialization) {
        return nullComparison(Type.IS_NULL);
    }

    /**
     * Returns the call site of {@code lt<V>(_ comparand: V) -> comparison}, a comparison of the type
     * {@link Type#LESS_THAN}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite lt(@Nonnull final Specialization specialization) {
        return comparison(Type.LESS_THAN);
    }

    /**
     * Returns the call site of {@code lte<V>(_ comparand: V) -> comparison}, a comparison of the type
     * {@link Type#LESS_THAN_OR_EQUALS}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite lte(@Nonnull final Specialization specialization) {
        return comparison(Type.LESS_THAN_OR_EQUALS);
    }

    /**
     * Returns the call site of {@code gt<V>(_ comparand: V) -> comparison}, a comparison of the type
     * {@link Type#GREATER_THAN}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite gt(@Nonnull final Specialization specialization) {
        return comparison(Type.GREATER_THAN);
    }

    /**
     * Returns the call site of {@code gte<V>(_ comparand: V) -> comparison}, a comparison of the type
     * {@link Type#GREATER_THAN_OR_EQUALS}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite gte(@Nonnull final Specialization specialization) {
        return comparison(Type.GREATER_THAN_OR_EQUALS);
    }

    /**
     * Returns the call site of {@code startsWith(_ prefix: string) -> comparison}, a comparison of the type
     * {@link Type#STARTS_WITH}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite startsWith(@Nonnull final Specialization specialization) {
        return comparison(Type.STARTS_WITH);
    }

    /**
     * Returns the call site of {@code notNull() -> comparison}, a comparison of the type {@link Type#NOT_NULL}.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite notNull(@Nonnull final Specialization specialization) {
        return nullComparison(Type.NOT_NULL);
    }

    /**
     * Returns a call site that makes a comparison of a type with the argument as the comparand. A comparison with
     * {@code null} is {@code isNull()} or {@code notNull()}, so the comparand cannot be {@code null}.
     */
    @Nonnull
    private static CallSite comparison(@Nonnull final Type type) {
        return (execution, arguments) -> {
            final Object comparand = RecordValues.datum(arguments.get(0));
            if (comparand == null) {
                return CompletableFuture.failedFuture(new RecordCoreException("the comparand of a comparison cannot "
                        + "be null; isNull and notNull compare with null"));
            }
            return CompletableFuture.completedFuture(new SimpleComparison(type, comparand));
        };
    }

    /**
     * Returns a call site that gives a comparison of a type without a comparand. The comparison is immutable, so every
     * call gives the same one.
     */
    @Nonnull
    private static CallSite nullComparison(@Nonnull final Type type) {
        final Comparison comparison = new NullComparison(type);
        return (execution, arguments) -> CompletableFuture.completedFuture(comparison);
    }

    /**
     * Returns the comparisons of an array of the extern type {@code comparison}.
     */
    @Nonnull
    private static List<Comparison> comparisons(@Nonnull final Object array) {
        final ImmutableList.Builder<Comparison> comparisons = ImmutableList.builder();
        for (final Object comparison : (List<?>)Objects.requireNonNull(RecordValues.datum(array))) {
            comparisons.add((Comparison)comparison);
        }
        return comparisons.build();
    }
}
