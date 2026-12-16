/*
 * NumericAggregationValueTest.java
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

import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.RecordCursorProto;
import com.apple.foundationdb.record.query.plan.cascades.BuiltInFunction;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.SemanticException;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.record.query.plan.cascades.values.NumericAggregationValue.PhysicalOperator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link NumericAggregationValue}.
 */
class NumericAggregationValueTest {

    private static final LiteralValue<Integer> INT_CHILD =
            new LiteralValue<>(Type.primitiveType(Type.TypeCode.INT), 42);

    @Test
    void differentAggregationFunctionsHaveDifferentHashCodes() {
        final NumericAggregationValue sum =
                new NumericAggregationValue.Sum(NumericAggregationValue.PhysicalOperator.SUM_I, INT_CHILD);
        final NumericAggregationValue min =
                new NumericAggregationValue.Min(NumericAggregationValue.PhysicalOperator.MIN_I, INT_CHILD);
        final NumericAggregationValue max =
                new NumericAggregationValue.Max(NumericAggregationValue.PhysicalOperator.MAX_I, INT_CHILD);
        final NumericAggregationValue avg =
                new NumericAggregationValue.Avg(NumericAggregationValue.PhysicalOperator.AVG_I, INT_CHILD);

        Assertions.assertNotEquals(sum.hashCode(), min.hashCode(),
                "SUM and MIN over the same child must not collide on hashCode");
        Assertions.assertNotEquals(sum.hashCode(), max.hashCode(),
                "SUM and MAX over the same child must not collide on hashCode");
        Assertions.assertNotEquals(sum.hashCode(), avg.hashCode(),
                "SUM and AVG over the same child must not collide on hashCode");
        Assertions.assertNotEquals(min.hashCode(), max.hashCode(),
                "MIN and MAX over the same child must not collide on hashCode");
        Assertions.assertNotEquals(min.hashCode(), avg.hashCode(),
                "MIN and AVG over the same child must not collide on hashCode");
        Assertions.assertNotEquals(max.hashCode(), avg.hashCode(),
                "MAX and AVG over the same child must not collide on hashCode");
    }

    private static final LiteralValue<Long> LONG_CHILD =
            new LiteralValue<>(Type.primitiveType(Type.TypeCode.LONG), 42L);

    /**
     * Bit patterns shared by the bitwise aggregate tests, each with its expected BIT_OR and BIT_AND. NULL elements are
     * skipped by both aggregates.
     */
    @Nonnull
    static Stream<Arguments> bitwiseFolds() {
        return Stream.of(
                // disjoint bits
                Arguments.of(PhysicalOperator.BIT_OR_I, new Object[] {1, 4}, 5),
                Arguments.of(PhysicalOperator.BIT_AND_I, new Object[] {1, 4}, 0),
                Arguments.of(PhysicalOperator.BIT_OR_L, new Object[] {1L, 4L}, 5L),
                Arguments.of(PhysicalOperator.BIT_AND_L, new Object[] {1L, 4L}, 0L),
                // overlapping bits, with NULLs in between
                Arguments.of(PhysicalOperator.BIT_OR_I, new Object[] {12, null, 10, 14}, 14),
                Arguments.of(PhysicalOperator.BIT_AND_I, new Object[] {12, null, 10, 14}, 8),
                Arguments.of(PhysicalOperator.BIT_OR_L, new Object[] {null, 6L, 3L, 7L}, 7L),
                Arguments.of(PhysicalOperator.BIT_AND_L, new Object[] {null, 6L, 3L, 7L}, 2L),
                // negative values are plain two's complement
                Arguments.of(PhysicalOperator.BIT_OR_I, new Object[] {-8, -3}, -3),
                Arguments.of(PhysicalOperator.BIT_AND_I, new Object[] {-8, -3}, -8),
                Arguments.of(PhysicalOperator.BIT_OR_I, new Object[] {-2, 1}, -1),
                Arguments.of(PhysicalOperator.BIT_AND_I, new Object[] {Integer.MIN_VALUE + 1, Integer.MIN_VALUE + 2}, Integer.MIN_VALUE),
                Arguments.of(PhysicalOperator.BIT_OR_L, new Object[] {Long.MIN_VALUE + 1, Long.MIN_VALUE + 2}, Long.MIN_VALUE + 3),
                Arguments.of(PhysicalOperator.BIT_AND_L, new Object[] {Long.MIN_VALUE + 1, Long.MIN_VALUE + 2}, Long.MIN_VALUE),
                Arguments.of(PhysicalOperator.BIT_AND_L, new Object[] {-1L, -1L}, -1L),
                // a single value
                Arguments.of(PhysicalOperator.BIT_OR_L, new Object[] {5L}, 5L),
                Arguments.of(PhysicalOperator.BIT_AND_L, new Object[] {5L}, 5L));
    }

    @ParameterizedTest
    @MethodSource("bitwiseFolds")
    void accumulateBitwiseFoldsNonNullValues(@Nonnull final PhysicalOperator operator,
                                             @Nonnull final Object[] items,
                                             @Nonnull final Object expected) {
        final NumericAggregationValue.NumericAccumulator accumulator = new NumericAggregationValue.NumericAccumulator(operator);
        Arrays.asList(items).forEach(accumulator::accumulate);
        assertThat(accumulator.finish()).isEqualTo(expected);
    }

    /**
     * Saves the state after every element and resumes from it, as a continuation does across pages, and checks that the
     * outcome is that of the uninterrupted fold.
     */
    @ParameterizedTest
    @MethodSource("bitwiseFolds")
    void accumulateBitwiseAfterRestoringStateAfterEachElementMatchesUninterruptedFold(@Nonnull final PhysicalOperator operator,
                                                                                    @Nonnull final Object[] items,
                                                                                    @Nonnull final Object expected) {
        final NumericAggregationValue value = bitwiseValue(operator);
        final TypeRepository typeRepository = TypeRepository.empty();
        Accumulator accumulator = value.createAccumulatorWithInitialState(typeRepository, null);
        for (final Object item : items) {
            accumulator.accumulate(item);
            final List<RecordCursorProto.AccumulatorState> states = accumulator.getAccumulatorStates();
            accumulator = value.createAccumulatorWithInitialState(typeRepository, states.isEmpty() ? null : states);
        }
        assertThat(accumulator.finish()).isEqualTo(expected);
    }

    @ParameterizedTest
    @MethodSource("bitwiseOperators")
    void finishBitwiseWithoutInputReturnsNull(@Nonnull final PhysicalOperator operator) {
        final NumericAggregationValue.NumericAccumulator accumulator = new NumericAggregationValue.NumericAccumulator(operator);
        assertThat(accumulator.finish()).isNull();
        assertThat(accumulator.getAccumulatorStates()).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("bitwiseOperators")
    void finishBitwiseWithOnlyNullsReturnsNull(@Nonnull final PhysicalOperator operator) {
        final NumericAggregationValue.NumericAccumulator accumulator = new NumericAggregationValue.NumericAccumulator(operator);
        accumulator.accumulate(null);
        accumulator.accumulate(null);
        assertThat(accumulator.finish()).isNull();
    }

    /**
     * A group that has seen only NULLs is still carried across a continuation, as a state without values, so that the
     * aggregate cursor emits the group after resuming rather than dropping it. The restored group still finishes to
     * NULL, and picks up non-NULL values seen after resuming.
     */
    @ParameterizedTest
    @MethodSource("bitwiseOperators")
    void bitwiseGroupWithOnlyNullsSurvivesStateRoundTrip(@Nonnull final PhysicalOperator operator) {
        final NumericAggregationValue.NumericAccumulator accumulator = new NumericAggregationValue.NumericAccumulator(operator);
        accumulator.accumulate(null);

        final List<RecordCursorProto.AccumulatorState> states = accumulator.getAccumulatorStates();
        assertThat(states).hasSize(1);
        assertThat(states.get(0).getStateList()).isEmpty();

        final NumericAggregationValue.NumericAccumulator restored =
                new NumericAggregationValue.NumericAccumulator(operator, states.get(0));
        assertThat(restored.finish()).isNull();
        assertThat(restored.getAccumulatorStates()).isEqualTo(states);

        final Object six = operator.getArgType() == Type.TypeCode.INT ? (Object)6 : (Object)6L;
        restored.accumulate(six);
        assertThat(restored.finish()).isEqualTo(six);
    }

    @Nonnull
    static Stream<PhysicalOperator> nonBitwiseOperators() {
        return Arrays.stream(PhysicalOperator.values())
                .filter(operator -> bitwiseOperators().noneMatch(operator::equals));
    }

    /**
     * Verify the current behavior of the non-bitwise operators, which do not persist a group that has seen only NULLs, so
     * such a group is lost across a continuation.
     * TODO: this should return a state without values, as for the bitwise operators
     *  (https://github.com/FoundationDB/fdb-record-layer/issues/4573).
     */
    @ParameterizedTest
    @MethodSource("nonBitwiseOperators")
    void getAccumulatorStatesNonBitwiseWithOnlyNullsReturnsNoState(@Nonnull final PhysicalOperator operator) {
        final NumericAggregationValue.NumericAccumulator accumulator = new NumericAggregationValue.NumericAccumulator(operator);
        accumulator.accumulate(null);
        assertThat(accumulator.getAccumulatorStates()).isEmpty();
    }

    /**
     * Every operator already accepts a state without values on resume, so that the non-bitwise operators can start
     * writing it without breaking servers on the current version
     * (https://github.com/FoundationDB/fdb-record-layer/issues/4573).
     */
    @ParameterizedTest
    @MethodSource("nonBitwiseOperators")
    void restoringStateWithoutValuesNonBitwiseFinishesToNull(@Nonnull final PhysicalOperator operator) {
        final NumericAggregationValue.NumericAccumulator restored = new NumericAggregationValue.NumericAccumulator(operator,
                RecordCursorProto.AccumulatorState.getDefaultInstance());
        assertThat(restored.finish()).isNull();
    }

    @ParameterizedTest
    @MethodSource("bitwiseOperators")
    void evalPartialToPartialBitwiseTreatsNullAsIdentity(@Nonnull final PhysicalOperator operator) {
        final Object five = operator.getArgType() == Type.TypeCode.INT ? (Object)5 : (Object)5L;
        assertThat(operator.evalPartialToPartial(null, five)).isEqualTo(five);
        assertThat(operator.evalPartialToPartial(five, null)).isEqualTo(five);
        assertThat(operator.evalPartialToPartial(null, null)).isNull();
        assertThat(operator.evalInitialToPartial(null)).isNull();
        assertThat(operator.evalPartialToFinal(null)).isNull();
    }

    @ParameterizedTest
    @MethodSource("bitwiseOperators")
    void getAccumulatorStatesBitwiseUsesTheArgumentWidth(@Nonnull final PhysicalOperator operator) {
        final NumericAggregationValue.NumericAccumulator accumulator = new NumericAggregationValue.NumericAccumulator(operator);
        final boolean isInt = operator.getArgType() == Type.TypeCode.INT;
        accumulator.accumulate(isInt ? (Object)(-6) : (Object)(-6L));

        final List<RecordCursorProto.AccumulatorState> states = accumulator.getAccumulatorStates();
        assertThat(states).hasSize(1);
        assertThat(states.get(0).getStateList()).hasSize(1);
        final RecordCursorProto.OneOfTypedState state = states.get(0).getState(0);
        if (isInt) {
            assertThat(state.hasInt32State()).isTrue();
            assertThat(state.getInt32State()).isEqualTo(-6);
        } else {
            assertThat(state.hasInt64State()).isTrue();
            assertThat(state.getInt64State()).isEqualTo(-6L);
        }

        final NumericAggregationValue.NumericAccumulator restored =
                new NumericAggregationValue.NumericAccumulator(operator, states.get(0));
        assertThat(restored.finish()).isEqualTo(accumulator.finish());
    }

    @Nonnull
    static Stream<PhysicalOperator> bitwiseOperators() {
        return Stream.of(PhysicalOperator.BIT_OR_I, PhysicalOperator.BIT_OR_L,
                PhysicalOperator.BIT_AND_I, PhysicalOperator.BIT_AND_L);
    }

    @ParameterizedTest
    @MethodSource("bitwiseOperators")
    void getResultTypeBitwiseIsTheNullableArgumentType(@Nonnull final PhysicalOperator operator) {
        final NumericAggregationValue value = bitwiseValue(operator);
        assertThat(value.getResultType().getTypeCode()).isEqualTo(operator.getArgType());
        assertThat(value.getResultType().isNullable()).isTrue();
        assertThat(operator.getResultTypeCode()).isEqualTo(operator.getArgType());
    }

    @ParameterizedTest
    @MethodSource("bitwiseOperators")
    void serializationRoundTripBitwisePreservesValue(@Nonnull final PhysicalOperator operator) {
        final NumericAggregationValue value = bitwiseValue(operator);
        final PlanSerializationContext context = PlanSerializationContext.newForCurrentMode();
        final Value deserialized = Value.fromValueProto(context, value.toValueProto(context));

        assertThat(deserialized).isInstanceOf(value.getClass());
        assertThat(deserialized).isEqualTo(value);
        assertThat(((NumericAggregationValue)deserialized).operator).isEqualTo(operator);
        assertThat(deserialized.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isEqualTo(value.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
    }

    @Test
    void bitwiseAggregatesAreStreamableButNotIndexable() {
        assertThat(bitwiseValue(PhysicalOperator.BIT_OR_L))
                .isInstanceOf(StreamableAggregateValue.class)
                .isNotInstanceOf(IndexableAggregateValue.class);
        assertThat(bitwiseValue(PhysicalOperator.BIT_AND_L))
                .isInstanceOf(StreamableAggregateValue.class)
                .isNotInstanceOf(IndexableAggregateValue.class);
    }

    @Test
    void differentBitwiseAggregationFunctionsDiffer() {
        final NumericAggregationValue bitOr = new NumericAggregationValue.BitOr(PhysicalOperator.BIT_OR_L, LONG_CHILD);
        final NumericAggregationValue bitAnd = new NumericAggregationValue.BitAnd(PhysicalOperator.BIT_AND_L, LONG_CHILD);
        final NumericAggregationValue max = new NumericAggregationValue.Max(PhysicalOperator.MAX_L, LONG_CHILD);
        assertThat(bitOr).isNotEqualTo(bitAnd).isNotEqualTo(max);
        assertThat(bitAnd).isNotEqualTo(max);
        assertThat(bitOr.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isNotEqualTo(bitAnd.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
    }

    @Test
    void encapsulateBitwiseSelectsTheOperatorForTheArgumentType() {
        final LiteralValue<Integer> intChild = new LiteralValue<>(Type.primitiveType(Type.TypeCode.INT), 3);
        assertThat(new NumericAggregationValue.BitOrFn().encapsulate(CallSiteArguments.ofPositional(intChild)))
                .isEqualTo(new NumericAggregationValue.BitOr(PhysicalOperator.BIT_OR_I, intChild));
        assertThat(new NumericAggregationValue.BitOrFn().encapsulate(CallSiteArguments.ofPositional(LONG_CHILD)))
                .isEqualTo(new NumericAggregationValue.BitOr(PhysicalOperator.BIT_OR_L, LONG_CHILD));
        assertThat(new NumericAggregationValue.BitAndFn().encapsulate(CallSiteArguments.ofPositional(intChild)))
                .isEqualTo(new NumericAggregationValue.BitAnd(PhysicalOperator.BIT_AND_I, intChild));
        assertThat(new NumericAggregationValue.BitAndFn().encapsulate(CallSiteArguments.ofPositional(LONG_CHILD)))
                .isEqualTo(new NumericAggregationValue.BitAnd(PhysicalOperator.BIT_AND_L, LONG_CHILD));
    }

    @Nonnull
    static Stream<Arguments> unsupportedBitwiseArguments() {
        return Stream.of(
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.DOUBLE), 1.0D),
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.FLOAT), 1.0F),
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.BOOLEAN), true),
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.STRING), "a"))
                .flatMap(argument -> Stream.of(
                        Arguments.of(new NumericAggregationValue.BitOrFn(), argument, "BIT_OR"),
                        Arguments.of(new NumericAggregationValue.BitAndFn(), argument, "BIT_AND")));
    }

    @ParameterizedTest
    @MethodSource("unsupportedBitwiseArguments")
    void encapsulateBitwiseRejectsNonIntegralArgument(@Nonnull final BuiltInFunction<AggregateValue> function,
                                                      @Nonnull final Value argument,
                                                      @Nonnull final String functionName) {
        assertThatThrownBy(() -> function.encapsulate(CallSiteArguments.ofPositional(argument)))
                .isInstanceOf(SemanticException.class)
                .hasMessageContaining("unsupported argument type for " + functionName)
                .satisfies(e -> assertThat(((SemanticException)e).getErrorCode())
                        .isEqualTo(SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES));
    }

    @Nonnull
    private static NumericAggregationValue bitwiseValue(@Nonnull final PhysicalOperator operator) {
        final Value child = operator.getArgType() == Type.TypeCode.INT
                            ? new LiteralValue<>(Type.primitiveType(Type.TypeCode.INT), 42)
                            : LONG_CHILD;
        switch (operator) {
            case BIT_OR_I:
            case BIT_OR_L:
                return new NumericAggregationValue.BitOr(operator, child);
            case BIT_AND_I:
            case BIT_AND_L:
                return new NumericAggregationValue.BitAnd(operator, child);
            default:
                throw new IllegalArgumentException("not a bitwise operator");
        }
    }
}
