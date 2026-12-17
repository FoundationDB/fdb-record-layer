/*
 * ArraySortValueTest.java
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

package com.apple.foundationdb.record.query.plan.cascades.values;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteOrderingPart;
import com.apple.foundationdb.record.query.plan.cascades.OrderingPart;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.SemanticException;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.tuple.TupleOrdering.Direction;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Tests of {@link ArraySortValue}, which has to order the elements of an array exactly as an index orders its
 * entries, that is, by the tuple encoding of the sort keys in their directions.
 */
class ArraySortValueTest {
    @Nonnull
    private static final Type.Record ELEMENT_TYPE = Type.Record.fromFields(false, List.of(
            Type.Record.Field.of(Type.primitiveType(Type.TypeCode.STRING), Optional.of("k")),
            Type.Record.Field.of(Type.primitiveType(Type.TypeCode.LONG), Optional.of("v"))));

    @Nonnull
    private static final Descriptors.Descriptor ELEMENT_DESCRIPTOR = TypeRepository.newBuilder()
            .addTypeIfNeeded(ELEMENT_TYPE).build().getMessageDescriptor(ELEMENT_TYPE);

    /**
     * The elements of {@link #evalSortsByKeyInDirection}, by whose indexes the expected orders are given.
     */
    @Nonnull
    private static final List<Message> ELEMENTS =
            List.of(element("b", 2L), element(null, 1L), element("a", null), element("c", 3L));

    @Nonnull
    private static Message element(@Nullable final String k, @Nullable final Long v) {
        final DynamicMessage.Builder builder = DynamicMessage.newBuilder(ELEMENT_DESCRIPTOR);
        if (k != null) {
            builder.setField(ELEMENT_DESCRIPTOR.findFieldByName("k"), k);
        }
        if (v != null) {
            builder.setField(ELEMENT_DESCRIPTOR.findFieldByName("v"), v);
        }
        return builder.build();
    }

    @Nonnull
    private static ArraySortValue.SortKey sortKey(@Nonnull final String fieldName, @Nonnull final Direction direction) {
        return new ArraySortValue.SortKey(
                FieldValue.resolveFieldPath(ELEMENT_TYPE, List.of(new FieldValue.Accessor(fieldName, -1))), direction);
    }

    @Nonnull
    private static ArraySortValue arraySort(@Nonnull final Type elementType, @Nullable final List<?> array,
                                            @Nonnull final ArraySortValue.SortKey... sortKeys) {
        return new ArraySortValue(new LiteralValue<>(new Type.Array(elementType), array), List.of(sortKeys));
    }

    @Nullable
    private static Object eval(@Nonnull final ArraySortValue value) {
        return value.evalWithoutStore(EvaluationContext.empty());
    }

    /**
     * Arrays of a primitive type, each with its elements sorted in tuple order. Under {@link String#compareTo}, which
     * compares UTF-16 code units, {@code "😀"} (U+1F600, a surrogate pair starting with U+D83D) would come before
     * {@code "ｚ"} (U+FF5A), whereas their UTF-8 bytes order them the other way around. Likewise, byte strings compare
     * unsigned.
     */
    @Nonnull
    static Stream<Arguments> primitiveArrays() {
        return Stream.of(
                arguments(Type.TypeCode.LONG, List.of(3L, -1L, 0L, -10L, 2L), List.of(-10L, -1L, 0L, 2L, 3L)),
                arguments(Type.TypeCode.STRING, List.of("b", "😀", "ｚ", "a", "B"), List.of("B", "a", "b", "ｚ", "😀")),
                arguments(Type.TypeCode.BOOLEAN, List.of(true, false, true), List.of(false, true, true)),
                arguments(Type.TypeCode.BYTES,
                        List.of(ByteString.copyFrom(new byte[] {(byte)0x80}), ByteString.copyFrom(new byte[] {0x7f}),
                                ByteString.copyFrom(new byte[] {0x7f, 0x00})),
                        List.of(ByteString.copyFrom(new byte[] {0x7f}), ByteString.copyFrom(new byte[] {0x7f, 0x00}),
                                ByteString.copyFrom(new byte[] {(byte)0x80}))));
    }

    @ParameterizedTest
    @MethodSource("primitiveArrays")
    void evalSortsPrimitiveElementsInTupleOrder(@Nonnull final Type.TypeCode typeCode, @Nonnull final List<?> array,
                                                @Nonnull final List<?> expected) {
        assertThat(eval(arraySort(Type.primitiveType(typeCode, false), array))).isEqualTo(expected);
    }

    @Nonnull
    static Stream<Arguments> directions() {
        return Stream.of(
                arguments(Direction.ASC_NULLS_FIRST, List.of(2, 1, 0, 3)),
                arguments(Direction.ASC_NULLS_LAST, List.of(1, 0, 3, 2)),
                arguments(Direction.DESC_NULLS_FIRST, List.of(2, 3, 0, 1)),
                arguments(Direction.DESC_NULLS_LAST, List.of(3, 0, 1, 2)));
    }

    @ParameterizedTest
    @MethodSource("directions")
    void evalSortsByKeyInDirection(@Nonnull final Direction direction, @Nonnull final List<Integer> expectedOrder) {
        assertThat(eval(arraySort(ELEMENT_TYPE, ELEMENTS, sortKey("v", direction))))
                .isEqualTo(expectedOrder.stream().map(ELEMENTS::get).toList());
    }

    /**
     * Tests that a second key orders the elements that the first one does not tell apart, and that elements that no key
     * tells apart keep their order.
     */
    @Test
    void evalSortsByKeysInTurnAndIsStable() {
        final List<Message> elements = List.of(element("b", 1L), element("a", 2L), element("b", 3L), element("a", 4L));

        assertThat(eval(arraySort(ELEMENT_TYPE, elements, sortKey("k", Direction.ASC_NULLS_FIRST))))
                .isEqualTo(List.of(elements.get(1), elements.get(3), elements.get(0), elements.get(2)));
        assertThat(eval(arraySort(ELEMENT_TYPE, elements,
                sortKey("k", Direction.ASC_NULLS_FIRST), sortKey("v", Direction.DESC_NULLS_LAST))))
                .isEqualTo(List.of(elements.get(3), elements.get(1), elements.get(2), elements.get(0)));
    }

    @Test
    void evalOfNullOrEmptyArrayReturnsItUnchanged() {
        assertThat(eval(arraySort(ELEMENT_TYPE, null, sortKey("v", Direction.ASC_NULLS_FIRST)))).isNull();
        assertThat(eval(arraySort(ELEMENT_TYPE, List.of(), sortKey("v", Direction.ASC_NULLS_FIRST)))).isEqualTo(List.of());
        assertThat(eval(arraySort(Type.primitiveType(Type.TypeCode.LONG), null))).isNull();
    }

    @Test
    void equalsAndPlanHashIncludeSortKeys() {
        final ArraySortValue value = arraySort(ELEMENT_TYPE, null, sortKey("k", Direction.ASC_NULLS_FIRST));
        final List<ArraySortValue> others = List.of(
                arraySort(ELEMENT_TYPE, null, sortKey("k", Direction.DESC_NULLS_LAST)),
                arraySort(ELEMENT_TYPE, null, sortKey("v", Direction.ASC_NULLS_FIRST)),
                arraySort(ELEMENT_TYPE, null, sortKey("k", Direction.ASC_NULLS_FIRST), sortKey("v", Direction.ASC_NULLS_FIRST)));

        final ArraySortValue same = arraySort(ELEMENT_TYPE, null, sortKey("k", Direction.ASC_NULLS_FIRST));
        assertThat(same).isEqualTo(value).hasSameHashCodeAs(value);
        assertThat(same.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isEqualTo(value.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
        for (final ArraySortValue other : others) {
            assertThat(other).isNotEqualTo(value);
            assertThat(other.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                    .isNotEqualTo(value.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
        }
    }

    /**
     * Tests the round trip through a fresh context, as a plan read from a continuation is: a record type is written in
     * full where it first occurs and by reference after that, so it must be read back in the same order.
     */
    @Test
    void serializationRoundTripPreservesValue() {
        final Type.Record nestedType = Type.Record.fromFields(false, List.of(
                Type.Record.Field.of(ELEMENT_TYPE, Optional.of("e")),
                Type.Record.Field.of(Type.primitiveType(Type.TypeCode.LONG), Optional.of("w"))));
        final ArraySortValue.SortKey nestedKey = new ArraySortValue.SortKey(
                FieldValue.resolveFieldPath(nestedType,
                        List.of(new FieldValue.Accessor("e", -1), new FieldValue.Accessor("k", -1))),
                Direction.DESC_NULLS_LAST);
        final ArraySortValue.SortKey topLevelKey = new ArraySortValue.SortKey(
                FieldValue.resolveFieldPath(nestedType, List.of(new FieldValue.Accessor("w", -1))),
                Direction.ASC_NULLS_FIRST);
        for (final ArraySortValue value : List.of(
                arraySort(Type.primitiveType(Type.TypeCode.LONG), null),
                arraySort(ELEMENT_TYPE, null, sortKey("k", Direction.DESC_NULLS_FIRST), sortKey("v", Direction.ASC_NULLS_LAST)),
                arraySort(nestedType, null, nestedKey, topLevelKey))) {
            final Value deserialized = Value.fromValueProto(PlanSerializationContext.newForCurrentMode(),
                    value.toValueProto(PlanSerializationContext.newForCurrentMode()));

            assertThat(deserialized).isEqualTo(value);
            assertThat(deserialized.getResultType()).isEqualTo(value.getResultType());
            assertThat(deserialized.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                    .isEqualTo(value.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
        }
    }

    @Nonnull
    private static Value encapsulate(@Nonnull final CallSiteArguments arguments) {
        return (Value)new ArraySortValue.ArraySortFn().encapsulate(arguments);
    }

    @Nonnull
    private static CallSiteOrderingPart orderingPart(@Nonnull final Type arrayType, @Nonnull final String fieldName,
                                                     @Nonnull final OrderingPart.RequestedSortOrder sortOrder) {
        return new CallSiteOrderingPart(ArraySortValue.sortKeyValue(arrayType, List.of(fieldName)), sortOrder);
    }

    @Nonnull
    static Stream<Arguments> sortOrders() {
        return Stream.of(
                arguments(OrderingPart.RequestedSortOrder.ASCENDING, Direction.ASC_NULLS_FIRST),
                arguments(OrderingPart.RequestedSortOrder.ASCENDING_NULLS_LAST, Direction.ASC_NULLS_LAST),
                arguments(OrderingPart.RequestedSortOrder.DESCENDING, Direction.DESC_NULLS_LAST),
                arguments(OrderingPart.RequestedSortOrder.DESCENDING_NULLS_FIRST, Direction.DESC_NULLS_FIRST));
    }

    /**
     * Tests that each ordering part of the call site becomes a sort key, in the tuple direction of its sort order.
     */
    @ParameterizedTest
    @MethodSource("sortOrders")
    void encapsulateTurnsOrderingPartsIntoSortKeys(@Nonnull final OrderingPart.RequestedSortOrder sortOrder,
                                                   @Nonnull final Direction direction) {
        final Value array = new LiteralValue<>(new Type.Array(ELEMENT_TYPE), ELEMENTS);
        final CallSiteArguments arguments = CallSiteArguments.ofPositional(array).withOrderingParts(List.of(
                orderingPart(array.getResultType(), "k", sortOrder),
                orderingPart(array.getResultType(), "v", OrderingPart.RequestedSortOrder.ASCENDING)));

        assertThat(encapsulate(arguments)).isEqualTo(new ArraySortValue(array,
                List.of(sortKey("k", direction), sortKey("v", Direction.ASC_NULLS_FIRST))));
    }

    @Test
    void encapsulateWithoutOrderingPartsSortsAPrimitiveArray() {
        final Value array =
                new LiteralValue<>(new Type.Array(Type.primitiveType(Type.TypeCode.LONG, false)), List.of(2L, 1L));
        assertThat(encapsulate(CallSiteArguments.ofPositional(array))).isEqualTo(new ArraySortValue(array, List.of()));
    }

    @Test
    void sortKeyValueIsAFieldOfTheCurrentElement() {
        final Value sortKey = ArraySortValue.sortKeyValue(new Type.Array(ELEMENT_TYPE), List.of("v"));
        assertThat(sortKey).isInstanceOf(FieldValue.class);
        assertThat(sortKey.getCorrelatedTo()).containsExactly(Quantifier.current());
        assertThat(((FieldValue)sortKey).getFieldPath()).isEqualTo(sortKey("v", Direction.ASC_NULLS_FIRST).fieldPath());
    }

    @Nonnull
    static Stream<Arguments> invalidSortKeys() {
        return Stream.of(
                arguments(new Type.Array(ELEMENT_TYPE), "missing"),
                arguments(new Type.Array(Type.primitiveType(Type.TypeCode.LONG, false)), "v"),
                arguments(Type.primitiveType(Type.TypeCode.LONG), "v"));
    }

    /**
     * Tests that a sort key that is not a field of the elements, of an array that is not an array of structs, or of
     * something that is not an array, is rejected as an invalid argument.
     */
    @ParameterizedTest
    @MethodSource("invalidSortKeys")
    void sortKeyValueRejectsAnInvalidSortKey(@Nonnull final Type type, @Nonnull final String fieldName) {
        assertThatThrownBy(() -> ArraySortValue.sortKeyValue(type, List.of(fieldName)))
                .isInstanceOfSatisfying(SemanticException.class, e -> assertThat(e.getErrorCode())
                        .isEqualTo(SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES));
    }
}
