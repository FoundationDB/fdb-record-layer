/*
 * OrderingPropertyExplodeTest.java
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

package com.apple.foundationdb.record.query.plan.cascades.properties;

import com.apple.foundationdb.record.query.plan.cascades.Ordering;
import com.apple.foundationdb.record.query.plan.cascades.OrderingPart.ProvidedSortOrder;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.ArraySortValue;
import com.apple.foundationdb.record.query.plan.cascades.values.ExplodeValue;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryTableFunctionPlan;
import com.apple.foundationdb.tuple.TupleOrdering.Direction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of the ordering {@link OrderingProperty} derives for an explode (a {@link RecordQueryTableFunctionPlan} over an
 * {@link ExplodeValue}): an explode of an {@link ArraySortValue} produces its elements in the order of the sort keys,
 * so it is ordered by them, and a streaming aggregate can group them by any prefix of the keys. Any other explode is
 * not known to be ordered.
 */
class OrderingPropertyExplodeTest {
    @Nonnull
    private static final Type.Record ELEMENT_TYPE = Type.Record.fromFields(false, List.of(
            Type.Record.Field.of(Type.primitiveType(Type.TypeCode.STRING), Optional.of("k")),
            Type.Record.Field.of(Type.primitiveType(Type.TypeCode.LONG), Optional.of("v")),
            Type.Record.Field.of(Type.primitiveType(Type.TypeCode.LONG), Optional.of("w"))));

    @Nonnull
    private static final Type.Array RECORD_ARRAY_TYPE = new Type.Array(ELEMENT_TYPE);

    @Nonnull
    private static final Type.Array LONG_ARRAY_TYPE = new Type.Array(Type.primitiveType(Type.TypeCode.LONG, false));

    @Nonnull
    private static FieldValue.FieldPath path(@Nonnull final String fieldName) {
        return FieldValue.resolveFieldPath(ELEMENT_TYPE, List.of(new FieldValue.Accessor(fieldName, -1)));
    }

    @Nonnull
    private static ArraySortValue.SortKey sortKey(@Nonnull final String fieldName, @Nonnull final Direction direction) {
        return new ArraySortValue.SortKey(path(fieldName), direction);
    }

    @Nonnull
    private static Value records() {
        return new LiteralValue<>(RECORD_ARRAY_TYPE, List.of());
    }

    @Nonnull
    private static Value longs() {
        return new LiteralValue<>(LONG_ARRAY_TYPE, List.of());
    }

    @Nonnull
    private static Ordering orderingOf(@Nonnull final ExplodeValue explodeValue) {
        return OrderingProperty.ordering().evaluate(new RecordQueryTableFunctionPlan(explodeValue));
    }

    /**
     * The element of the explode's current row, as the ordering refers to it.
     */
    @Nonnull
    private static Value element(@Nonnull final ExplodeValue explodeValue) {
        return ExplodeValue.elementValue(QuantifiedObjectValue.of(Quantifier.current(), explodeValue.getResultType()));
    }

    @Nonnull
    private static Value field(@Nonnull final ExplodeValue explodeValue, @Nonnull final String fieldName) {
        return FieldValue.ofFieldsAndFuseIfPossible(element(explodeValue), path(fieldName));
    }

    @Nonnull
    private static ProvidedSortOrder sortOrderOf(@Nonnull final Ordering ordering, @Nonnull final Value value) {
        return Ordering.sortOrder(ordering.getBindingMap().get(value));
    }

    @Test
    void evaluateExplodeOfPrimitiveArraySortIsOrderedByElement() {
        final ExplodeValue explodeValue = new ExplodeValue(new ArraySortValue(longs(), List.of()));
        final Ordering ordering = orderingOf(explodeValue);
        assertThat(ordering.isEmpty()).isFalse();
        assertThat(sortOrderOf(ordering, element(explodeValue))).isEqualTo(ProvidedSortOrder.ASCENDING);
        assertThat(ordering.satisfiesGroupingValues(Set.of(element(explodeValue)))).isTrue();
        assertThat(ordering.isDistinct()).isFalse();
    }

    /**
     * Each direction of a sort key is the direction of the ordering on that key.
     */
    @ParameterizedTest
    @EnumSource(Direction.class)
    void evaluateExplodeOfArraySortIsOrderedInKeyDirection(@Nonnull final Direction direction) {
        final ExplodeValue explodeValue = new ExplodeValue(new ArraySortValue(records(), List.of(sortKey("v", direction))));
        final Ordering ordering = orderingOf(explodeValue);
        assertThat(sortOrderOf(ordering, field(explodeValue, "v"))).isEqualTo(ProvidedSortOrder.fromDirection(direction));
        assertThat(ordering.satisfiesGroupingValues(Set.of(field(explodeValue, "v")))).isTrue();
    }

    /**
     * With several keys, the elements can be grouped by any prefix of the keys, in any direction of each, but not by a
     * set of fields that is not a prefix.
     */
    @Test
    void evaluateExplodeOfArraySortGroupsByKeyPrefixOnly() {
        final ExplodeValue explodeValue = new ExplodeValue(new ArraySortValue(records(),
                List.of(sortKey("k", Direction.ASC_NULLS_FIRST), sortKey("v", Direction.DESC_NULLS_LAST))));
        final Ordering ordering = orderingOf(explodeValue);
        final Value k = field(explodeValue, "k");
        final Value v = field(explodeValue, "v");
        final Value w = field(explodeValue, "w");

        assertThat(sortOrderOf(ordering, k)).isEqualTo(ProvidedSortOrder.ASCENDING);
        assertThat(sortOrderOf(ordering, v)).isEqualTo(ProvidedSortOrder.fromDirection(Direction.DESC_NULLS_LAST));
        assertThat(ordering.getOrderingSet().getSet()).containsExactlyInAnyOrder(k, v);

        assertThat(ordering.satisfiesGroupingValues(Set.of(k))).isTrue();
        assertThat(ordering.satisfiesGroupingValues(Set.of(k, v))).isTrue();
        assertThat(ordering.satisfiesGroupingValues(Set.of(v))).isFalse();
        assertThat(ordering.satisfiesGroupingValues(Set.of(w))).isFalse();
        assertThat(ordering.satisfiesGroupingValues(Set.of(k, w))).isFalse();
    }

    /**
     * A sort key that repeats an earlier one does not change the order, so only its first occurrence counts.
     */
    @Test
    void evaluateExplodeOfArraySortWithRepeatedKeyIsOrderedByFirstOccurrence() {
        final ExplodeValue explodeValue = new ExplodeValue(new ArraySortValue(records(), List.of(
                sortKey("k", Direction.ASC_NULLS_FIRST), sortKey("v", Direction.DESC_NULLS_LAST),
                sortKey("k", Direction.DESC_NULLS_LAST))));
        final Ordering ordering = orderingOf(explodeValue);
        final Value k = field(explodeValue, "k");
        final Value v = field(explodeValue, "v");

        assertThat(sortOrderOf(ordering, k)).isEqualTo(ProvidedSortOrder.ASCENDING);
        assertThat(ordering.satisfiesGroupingValues(Set.of(k, v))).isTrue();
        assertThat(ordering.satisfiesGroupingValues(Set.of(v))).isFalse();
    }

    /**
     * An explode of an array that is not the direct result of {@code ARRAY_SORT()} is not known to be ordered, even if
     * the sort is further down: the explode's collection is what decides.
     */
    @Test
    void evaluateExplodeOfUnsortedArrayIsUnordered() {
        assertThat(orderingOf(new ExplodeValue(records())).isEmpty()).isTrue();
        assertThat(orderingOf(new ExplodeValue(longs())).isEmpty()).isTrue();
    }

    /**
     * An explode that sorts by itself does not take the order of its collection, and is not reported as ordered by the
     * sort keys of an {@code ARRAY_SORT()} collection. Neither is a distinct explode, which only a match candidate has.
     */
    @Test
    void evaluateSortedOrDistinctExplodeOfArraySortIsUnordered() {
        final ArraySortValue sorted = new ArraySortValue(longs(), List.of());
        assertThat(orderingOf(new ExplodeValue(sorted, false, true, false)).isEmpty()).isTrue();
        assertThat(orderingOf(new ExplodeValue(sorted, false, true, true)).isEmpty()).isTrue();
        assertThat(orderingOf(new ExplodeValue(sorted, false, false, false, true)).isEmpty()).isTrue();
    }

    /**
     * An explode that preserves the order of its collection produces the elements of the sorted array in that order
     * too, so it is ordered by the sort keys as well.
     */
    @Test
    void evaluateOrderPreservingExplodeOfArraySortIsOrderedBySortKeys() {
        final ExplodeValue explodeValue = new ExplodeValue(
                new ArraySortValue(records(), List.of(sortKey("k", Direction.DESC_NULLS_FIRST))), true);
        final Ordering ordering = orderingOf(explodeValue);
        assertThat(sortOrderOf(ordering, field(explodeValue, "k")))
                .isEqualTo(ProvidedSortOrder.fromDirection(Direction.DESC_NULLS_FIRST));
    }
}
