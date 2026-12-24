/*
 * IndexPredicateExpansionTest.java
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

package com.apple.foundationdb.record.query.plan.cascades;

import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.cascades.predicates.AndPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.OrPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.RangeConstraints;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ValuePredicate;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link IndexPredicateExpansion}.
 */
class IndexPredicateExpansionTest {
    @Nonnull
    private static final Value NUM_VALUE_2 = field("num_value_2");
    @Nonnull
    private static final Value NUM_VALUE_3 = field("num_value_3_indexed");

    @Test
    void singleComparison() {
        assertThat(rangesOfNumValue2(greaterThan(NUM_VALUE_2, 42)))
                .containsExactly(List.of(comparison(Comparisons.Type.GREATER_THAN, 42)));
    }

    @Test
    void orOverSameValue() {
        assertThat(rangesOfNumValue2(OrPredicate.or(
                AndPredicate.and(greaterThan(NUM_VALUE_2, 3), lessThan(NUM_VALUE_2, 10)),
                greaterThan(NUM_VALUE_2, 42))))
                .containsExactly(
                        List.of(comparison(Comparisons.Type.GREATER_THAN, 3), comparison(Comparisons.Type.LESS_THAN, 10)),
                        List.of(comparison(Comparisons.Type.GREATER_THAN, 42)));
    }

    @Test
    void orOverDifferentValues() {
        assertThat(IndexPredicateExpansion.dnfPredicateToRanges(OrPredicate.or(
                lessThan(NUM_VALUE_2, 10),
                greaterThan(NUM_VALUE_3, 42)))).isEmpty();
        assertThat(IndexPredicateExpansion.dnfPredicateToRanges(OrPredicate.or(
                AndPredicate.and(greaterThan(NUM_VALUE_2, 3), lessThan(NUM_VALUE_2, 10)),
                greaterThan(NUM_VALUE_3, 42)))).isEmpty();
        assertThat(IndexPredicateExpansion.dnfPredicateToRanges(OrPredicate.or(
                lessThan(NUM_VALUE_2, 10),
                greaterThan(NUM_VALUE_2, 20),
                greaterThan(NUM_VALUE_3, 42)))).isEmpty();
    }

    @Nonnull
    private static List<List<Comparisons.Comparison>> rangesOfNumValue2(@Nonnull final QueryPredicate predicate) {
        final var ranges = IndexPredicateExpansion.dnfPredicateToRanges(predicate).orElseThrow();
        assertThat(ranges.keySet()).containsExactly(NUM_VALUE_2);
        return ranges.get(NUM_VALUE_2).stream()
                .map(RangeConstraints::getComparisons)
                .collect(ImmutableList.toImmutableList());
    }

    @Nonnull
    private static Value field(@Nonnull final String fieldName) {
        final var recordType = Type.Record.fromDescriptor(TestRecords1Proto.MySimpleRecord.getDescriptor());
        return FieldValue.ofFieldName(QuantifiedObjectValue.of(Quantifier.current(), recordType), fieldName);
    }

    @Nonnull
    private static QueryPredicate lessThan(@Nonnull final Value value, final int comparand) {
        return new ValuePredicate(value, comparison(Comparisons.Type.LESS_THAN, comparand));
    }

    @Nonnull
    private static QueryPredicate greaterThan(@Nonnull final Value value, final int comparand) {
        return new ValuePredicate(value, comparison(Comparisons.Type.GREATER_THAN, comparand));
    }

    @Nonnull
    private static Comparisons.Comparison comparison(@Nonnull final Comparisons.Type type, final int comparand) {
        return new Comparisons.SimpleComparison(type, comparand);
    }
}
