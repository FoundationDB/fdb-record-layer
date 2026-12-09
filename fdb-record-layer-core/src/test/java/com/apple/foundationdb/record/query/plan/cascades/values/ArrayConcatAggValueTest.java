/*
 * ArrayConcatAggValueTest.java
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
import com.apple.foundationdb.record.RecordCursorProto;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.SemanticException;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests of {@link ArrayConcatAggValue} and of its {@link ArrayConcatAggValue.ArrayConcatAccumulator}. Like
 * {@code ARRAY_AGG()}, the accumulator keeps a growing list as its partial state, which it has to serialize into, and
 * restore from, a continuation. Unlike {@code ARRAY_AGG()}, a group that has seen rows may still aggregate to
 * {@code NULL}, which the partial state has to carry as well.
 */
class ArrayConcatAggValueTest {
    @Nonnull
    private static final Type LONG_TYPE = Type.primitiveType(Type.TypeCode.LONG, false);

    /**
     * A value together with the type repository its accumulators resolve descriptors against, as in
     * {@code ArrayAggValueTest}.
     */
    private static final class Fixture {
        @Nonnull
        private final ArrayConcatAggValue value;
        @Nonnull
        private final TypeRepository typeRepository;

        private Fixture(@Nonnull final Type elementType) {
            this.value = new ArrayConcatAggValue(new LiteralValue<>(new Type.Array(true, elementType), null));
            this.typeRepository = TypeRepository.newBuilder().addTypeIfNeeded(value.getResultType()).build();
        }

        @Nonnull
        private Accumulator accumulator() {
            return value.createAccumulatorWithInitialState(typeRepository, null);
        }

        /**
         * Restores a new accumulator from the partial state of the given one, in the way a continuation would.
         */
        @Nonnull
        private Accumulator restore(@Nonnull final Accumulator accumulator) {
            final List<RecordCursorProto.AccumulatorState> states = accumulator.getAccumulatorStates();
            assertThat(states).hasSize(1);
            return value.createAccumulatorWithInitialState(typeRepository, states);
        }

        @Nonnull
        private Message record(@Nonnull final Type.Record recordType, final long a, final long b) {
            final Descriptors.Descriptor descriptor = typeRepository.getMessageDescriptor(recordType);
            assertThat(descriptor).isNotNull();
            return DynamicMessage.newBuilder(descriptor)
                    .setField(descriptor.findFieldByName("a"), a)
                    .setField(descriptor.findFieldByName("b"), b)
                    .build();
        }
    }

    @Nonnull
    @SuppressWarnings("unchecked")
    private static List<Object> finish(@Nonnull final Accumulator accumulator) {
        return (List<Object>)accumulator.finish();
    }

    @Nonnull
    private static Type.Record recordElementType() {
        return Type.Record.fromFields(false, List.of(
                Type.Record.Field.of(LONG_TYPE, Optional.of("a")),
                Type.Record.Field.of(LONG_TYPE, Optional.of("b"))));
    }

    /**
     * Input sequences of {@code BIGINT} arrays (with {@code null} standing for a {@code NULL} array), each with the
     * expected concatenation, or {@code null} if the group aggregates to {@code NULL}.
     */
    @Nonnull
    static Stream<Object[]> folds() {
        return Stream.of(
                new Object[] {List.of(List.of(1L, 2L), List.of(3L)), List.of(1L, 2L, 3L)},
                new Object[] {Arrays.asList(null, List.of(4L, 5L), null), List.of(4L, 5L)},
                new Object[] {Arrays.asList(List.of(1L), List.of(), List.of(2L)), List.of(1L, 2L)},
                new Object[] {List.of(List.of(6L, 6L), List.of(6L)), List.of(6L, 6L, 6L)},
                new Object[] {List.of(List.of(), List.of()), List.of()},
                new Object[] {Arrays.asList(null, List.of()), List.of()},
                new Object[] {Arrays.asList(null, null), null},
                new Object[] {Arrays.asList((Object)null), null});
    }

    @ParameterizedTest
    @MethodSource("folds")
    void accumulateConcatenatesNonNullArraysInOrder(@Nonnull final List<List<Long>> inputs,
                                                    @Nullable final Object expected) {
        final Accumulator accumulator = new Fixture(LONG_TYPE).accumulator();
        inputs.forEach(accumulator::accumulate);
        assertThat(accumulator.finish()).isEqualTo(expected);
    }

    /**
     * Saves the state after every input and resumes from it, as a continuation does across pages, and checks that the
     * outcome is that of the uninterrupted fold. This includes saving a group that has seen only {@code NULL} arrays.
     */
    @ParameterizedTest
    @MethodSource("folds")
    void accumulateAfterRestoringStateAfterEachInputMatchesUninterruptedFold(@Nonnull final List<List<Long>> inputs,
                                                                           @Nullable final Object expected) {
        final Fixture fixture = new Fixture(LONG_TYPE);
        Accumulator accumulator = fixture.accumulator();
        for (final List<Long> input : inputs) {
            accumulator.accumulate(input);
            accumulator = fixture.restore(accumulator);
        }
        assertThat(accumulator.finish()).isEqualTo(expected);
    }

    /**
     * Tests that a group which saw no rows at all reports no state, which is how {@code AggregateCursor} recognizes an
     * empty scan, and aggregates to {@code NULL}.
     */
    @Test
    void finishWithoutRowsReturnsNullAndNoState() {
        final Accumulator accumulator = new Fixture(LONG_TYPE).accumulator();

        assertThat(accumulator.finish()).isNull();
        assertThat(accumulator.getAccumulatorStates()).isEmpty();
    }

    /**
     * Tests that a group of only {@code NULL} arrays aggregates to {@code NULL}, but still reports a state (one without
     * values), so that the group is not dropped on resume. The restored group still finishes to {@code NULL}, and picks
     * up the arrays seen after resuming.
     */
    @Test
    void groupWithOnlyNullArraysSurvivesStateRoundTrip() {
        final Fixture fixture = new Fixture(LONG_TYPE);
        final Accumulator accumulator = fixture.accumulator();
        accumulator.accumulate(null);

        assertThat(accumulator.finish()).isNull();
        final List<RecordCursorProto.AccumulatorState> states = accumulator.getAccumulatorStates();
        assertThat(states).hasSize(1);
        assertThat(states.get(0).getStateList()).isEmpty();

        final Accumulator restored = fixture.restore(accumulator);
        assertThat(restored.finish()).isNull();
        assertThat(restored.getAccumulatorStates()).isEqualTo(states);

        restored.accumulate(List.of(7L));
        assertThat(finish(restored)).containsExactly(7L);
    }

    /**
     * Tests that a composite of {@code MAX()} and {@code ARRAY_CONCAT_AGG()}, saved at a point where only {@code MAX()}
     * has a value, still yields one state per child, so that the composite can be restored from it and resumes both
     * children correctly. This is the scenario of
     * <a href="https://github.com/FoundationDB/fdb-record-layer/issues/4573">#4573</a>, which still fails if the child
     * without a value is {@code MAX()}.
     */
    @Test
    void compositeWithMaxResumesWhenArrayConcatAggHasOnlySeenNullArrays() {
        final ArrayConcatAggValue arrayConcatAgg =
                new ArrayConcatAggValue(new LiteralValue<>(new Type.Array(true, LONG_TYPE), null));
        final RecordConstructorValue composite = RecordConstructorValue.ofUnnamed(ImmutableList.of(
                new NumericAggregationValue.Max(NumericAggregationValue.PhysicalOperator.MAX_L,
                        new LiteralValue<>(LONG_TYPE, 1L)),
                arrayConcatAgg));
        final TypeRepository typeRepository = TypeRepository.newBuilder()
                .addAllTypes(composite.getDynamicTypes())
                .addTypeIfNeeded(arrayConcatAgg.getResultType())
                .build();

        final Accumulator accumulator = composite.createAccumulatorWithInitialState(typeRepository, null);
        accumulator.accumulate(Arrays.asList(5L, null));
        final List<RecordCursorProto.AccumulatorState> states = accumulator.getAccumulatorStates();
        assertThat(states).hasSize(2);

        final Accumulator restored = composite.createAccumulatorWithInitialState(typeRepository, states);
        restored.accumulate(Arrays.asList(3L, List.of(7L)));
        final Message result = (Message)restored.finish();
        assertThat(result).isNotNull();
        assertThat(result.getField(result.getDescriptorForType().findFieldByName("_0"))).isEqualTo(5L);

        final Accumulator uninterrupted = composite.createAccumulatorWithInitialState(typeRepository, null);
        uninterrupted.accumulate(Arrays.asList(5L, null));
        uninterrupted.accumulate(Arrays.asList(3L, List.of(7L)));
        assertThat(result).isEqualTo(uninterrupted.finish());
    }

    /**
     * Tests that a group of only empty arrays aggregates to an empty array, distinct from {@code NULL}, and that this
     * survives a round-trip.
     */
    @Test
    void finishWithOnlyEmptyArraysReturnsEmptyArray() {
        final Fixture fixture = new Fixture(LONG_TYPE);
        final Accumulator accumulator = fixture.accumulator();
        accumulator.accumulate(List.of());

        assertThat(finish(accumulator)).isNotNull().isEmpty();
        final List<RecordCursorProto.AccumulatorState> states = accumulator.getAccumulatorStates();
        assertThat(states).hasSize(1);
        assertThat(states.get(0).getStateList()).hasSize(1);
        assertThat(finish(fixture.restore(accumulator))).isNotNull().isEmpty();
    }

    /**
     * Tests that the partial state of a group with elements is a single bytes state, from which the elements are
     * restored in order.
     */
    @Test
    void getAccumulatorStatesWithElementsReturnsBytesState() {
        final Fixture fixture = new Fixture(LONG_TYPE);
        final Accumulator accumulator = fixture.accumulator();
        accumulator.accumulate(List.of(100L, 200L));

        final List<RecordCursorProto.AccumulatorState> states = accumulator.getAccumulatorStates();
        assertThat(states).hasSize(1);
        assertThat(states.get(0).getStateList()).hasSize(1);
        assertThat(states.get(0).getState(0).hasBytesState()).isTrue();

        final Accumulator restored = fixture.restore(accumulator);
        restored.accumulate(List.of(300L));
        assertThat(finish(restored)).containsExactly(100L, 200L, 300L);
    }

    /**
     * Tests that a round-trip preserves record-typed elements, which share their descriptor with freshly collected
     * ones.
     */
    @Test
    void accumulateAfterRestoringStateWithRecordElementsPreservesElements() {
        final Type.Record elementType = recordElementType();
        final Fixture fixture = new Fixture(elementType);
        final Message first = fixture.record(elementType, 1L, 2L);
        final Message second = fixture.record(elementType, 3L, 4L);
        final Message third = fixture.record(elementType, 5L, 6L);

        final Accumulator accumulator = fixture.accumulator();
        accumulator.accumulate(List.of(first, second));
        final Accumulator restored = fixture.restore(accumulator);
        restored.accumulate(List.of(third));

        final List<Object> elements = finish(restored);
        assertThat(elements).containsExactly(first, second, third);
        assertThat(((Message)elements.get(0)).getDescriptorForType())
                .isSameAs(((Message)elements.get(2)).getDescriptorForType())
                .isSameAs(fixture.typeRepository.getMessageDescriptor(elementType));
    }

    /**
     * Tests that a {@code NULL} element inside an input array is reported rather than silently collected or dropped,
     * since an array cannot hold {@code NULL} elements currently.
     */
    @Test
    void accumulateArrayWithNullElementThrowsUnsupported() {
        final Accumulator accumulator = new Fixture(LONG_TYPE).accumulator();
        final List<Long> withNull = new ArrayList<>();
        withNull.add(1L);
        withNull.add(null);

        assertThatThrownBy(() -> accumulator.accumulate(withNull))
                .isInstanceOf(SemanticException.class)
                .extracting(e -> ((SemanticException)e).getErrorCode())
                .isEqualTo(SemanticException.ErrorCode.UNSUPPORTED);
    }

    /**
     * Tests that the result type is a nullable array over the child's element type, nullability of the element type
     * included.
     */
    @Test
    void getResultTypeIsNullableArrayOverChildElementType() {
        final Type nullableLong = Type.primitiveType(Type.TypeCode.LONG, true);
        for (final Type elementType : List.of(LONG_TYPE, nullableLong, recordElementType())) {
            for (final boolean childNullable : List.of(true, false)) {
                final Value child = new LiteralValue<>(new Type.Array(childNullable, elementType), null);
                final Type resultType = new ArrayConcatAggValue(child).getResultType();
                assertThat(resultType.isNullable()).isTrue();
                assertThat(((Type.Array)resultType).getElementType()).isEqualTo(elementType);
            }
        }
    }

    @Test
    void evalThrows() {
        final ArrayConcatAggValue value = new Fixture(LONG_TYPE).value;

        assertThatThrownBy(() -> value.eval(null, EvaluationContext.empty()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void arrayConcatAggIsStreamableButNotIndexable() {
        assertThat(new Fixture(LONG_TYPE).value)
                .isInstanceOf(StreamableAggregateValue.class)
                .isNotInstanceOf(IndexableAggregateValue.class);
    }

    /**
     * Tests that ARRAY_CONCAT_AGG() and ARRAY_AGG() over the same child are distinct values.
     */
    @Test
    void equalsAndHashCodeDistinguishFromArrayAgg() {
        final Value child = new LiteralValue<>(new Type.Array(true, LONG_TYPE), null);
        final ArrayConcatAggValue value = new ArrayConcatAggValue(child);

        assertThat(value).isEqualTo(new ArrayConcatAggValue(child));
        assertThat(value.hashCode()).isEqualTo(new ArrayConcatAggValue(child).hashCode());
        assertThat(value).isNotEqualTo(new ArrayAggValue(child, true, ArrayAggValue.NO_LIMIT));
        assertThat(value.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isNotEqualTo(new ArrayAggValue(child, true, ArrayAggValue.NO_LIMIT)
                        .planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
    }

    /**
     * Tests that a value survives a round-trip through its proto representation. The element type is not serialized: it
     * is re-derived from the deserialized child.
     */
    @Test
    void serializationRoundTripPreservesValue() {
        for (final Type elementType : List.of(LONG_TYPE, recordElementType())) {
            final ArrayConcatAggValue value = new Fixture(elementType).value;

            final PlanSerializationContext context = PlanSerializationContext.newForCurrentMode();
            final Value deserialized = Value.fromValueProto(context, value.toValueProto(context));

            assertThat(deserialized).isInstanceOf(ArrayConcatAggValue.class);
            assertThat(deserialized).isEqualTo(value);
            assertThat(deserialized.getResultType()).isEqualTo(value.getResultType());
            assertThat(deserialized.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                    .isEqualTo(value.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
        }
    }

    @Test
    void withChildrenRederivesElementType() {
        final ArrayConcatAggValue value =
                new ArrayConcatAggValue(new LiteralValue<>(new Type.Array(true, LONG_TYPE), List.of(1L)));
        final Type stringType = Type.primitiveType(Type.TypeCode.STRING, false);
        final Value newChild = new LiteralValue<>(new Type.Array(false, stringType), List.of("x"));

        final ArrayConcatAggValue withNewChild = value.withChildren(ImmutableList.of(newChild));

        assertThat(withNewChild.getResultType()).isEqualTo(new Type.Array(true, stringType));
        assertThat(withNewChild).isNotEqualTo(value);
    }

    @Test
    void encapsulateArrayArgumentReturnsValue() {
        final Value child = new LiteralValue<>(new Type.Array(true, LONG_TYPE), null);
        assertThat(new ArrayConcatAggValue.ArrayConcatAggFn().encapsulate(CallSiteArguments.ofPositional(child)))
                .isEqualTo(new ArrayConcatAggValue(child));
    }

    @Nonnull
    static Stream<Value> nonArrayArguments() {
        return Stream.of(
                new LiteralValue<>(LONG_TYPE, 1L),
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.STRING), "a"),
                new LiteralValue<>(recordElementType(), null));
    }

    @ParameterizedTest
    @MethodSource("nonArrayArguments")
    void encapsulateRejectsNonArrayArgument(@Nonnull final Value argument) {
        assertThatThrownBy(() -> new ArrayConcatAggValue.ArrayConcatAggFn()
                .encapsulate(CallSiteArguments.ofPositional(argument)))
                .isInstanceOf(SemanticException.class)
                .hasMessageContaining("unsupported argument type for ARRAY_CONCAT_AGG")
                .satisfies(e -> assertThat(((SemanticException)e).getErrorCode())
                        .isEqualTo(SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES));
    }

    @Test
    void encapsulateRejectsUntypedNull() {
        assertThatThrownBy(() -> new ArrayConcatAggValue.ArrayConcatAggFn()
                .encapsulate(CallSiteArguments.ofPositional(new NullValue(Type.nullType()))))
                .isInstanceOf(SemanticException.class)
                .extracting(e -> ((SemanticException)e).getErrorCode())
                .isEqualTo(SemanticException.ErrorCode.UNKNOWN_TYPE);
    }
}
