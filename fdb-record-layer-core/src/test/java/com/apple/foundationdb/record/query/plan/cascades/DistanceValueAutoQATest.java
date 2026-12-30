/*
 * DistanceValueAutoQATest.java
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

import com.apple.foundationdb.linear.DoubleRealVector;
import com.apple.foundationdb.linear.FloatRealVector;
import com.apple.foundationdb.linear.HalfRealVector;
import com.apple.foundationdb.linear.Metric;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.planprotos.PValue;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.DistanceValue;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Additional tests of {@link DistanceValue} written by Auto QA.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class DistanceValueAutoQATest {
    private static final LiteralValue<FloatRealVector> VECTOR_1_2_3 =
            new LiteralValue<>(Type.Vector.of(false, 32, 3), new FloatRealVector(new float[] {1.0f, 2.0f, 3.0f}));
    private static final LiteralValue<FloatRealVector> VECTOR_4_5_6 =
            new LiteralValue<>(Type.Vector.of(false, 32, 3), new FloatRealVector(new float[] {4.0f, 5.0f, 6.0f}));
    private static final LiteralValue<FloatRealVector> VECTOR_1_2 =
            new LiteralValue<>(Type.Vector.of(false, 32, 2), new FloatRealVector(new float[] {1.0f, 2.0f}));
    private static final LiteralValue<FloatRealVector> VECTOR_NULL =
            new LiteralValue<>(Type.Vector.of(true, 32, 3), null);

    @Nonnull
    static Stream<BuiltInFunction<?>> vectorDistanceFunctions() {
        return Stream.of(
                new DistanceValue.EuclideanDistanceFn(),
                new DistanceValue.EuclideanSquareDistanceFn(),
                new DistanceValue.CosineDistanceFn(),
                new DistanceValue.DotProductDistanceFn()
        );
    }

    @Nonnull
    private static DistanceValue distance(@Nonnull BuiltInFunction<?> function, @Nonnull Value left, @Nonnull Value right) {
        return (DistanceValue)function.encapsulate(CallSiteArguments.ofPositional(List.of(left, right)));
    }

    @Nonnull
    private static Value roundTrip(@Nonnull Value value) {
        final PValue proto = value.toValueProto(PlanSerializationContext.newForCurrentMode());
        return Value.fromValueProto(PlanSerializationContext.newForCurrentMode(), proto);
    }

    @ParameterizedTest
    @MethodSource("vectorDistanceFunctions")
    void protoRoundTripPreservesOperatorAndResult(BuiltInFunction<?> function) {
        // serializing and deserializing a distance value keeps its operator, equality, plan hash, and result
        final DistanceValue original = distance(function, VECTOR_1_2_3, VECTOR_4_5_6);
        final Value deserialized = roundTrip(original);
        assertThat(deserialized).isInstanceOf(DistanceValue.class);
        assertThat(((DistanceValue)deserialized).getOperator()).isEqualTo(original.getOperator());
        assertThat(deserialized).isEqualTo(original);
        assertThat(deserialized.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isEqualTo(original.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
        assertThat(deserialized.evalWithoutStore(EvaluationContext.EMPTY))
                .isEqualTo(original.evalWithoutStore(EvaluationContext.EMPTY));
    }

    @Test
    void protoRoundTripOfNullVectorArgumentKeepsNullSemantics() {
        // BUG AQA-80: LiteralValue.toProto writes an empty value plus the vector type for a null vector literal, and
        // PlanSerialization.protoToValueObject parses it as a vector without a null check (BufferUnderflowException).
        // Spec: protoToValueObject javadoc ("should be able to deal with all kinds of objects that can appear in these
        // cases"); LiteralValue value is @Nullable.
        // a distance over a null vector literal can be deserialized and still rejects the null vector
        final DistanceValue original = distance(new DistanceValue.EuclideanDistanceFn(), VECTOR_1_2_3, VECTOR_NULL);
        assertThatThrownBy(() -> original.evalWithoutStore(EvaluationContext.EMPTY))
                .isInstanceOf(RecordCoreException.class)
                .hasMessageContaining("Vectors cannot be null");
        final Value deserialized = roundTrip(original);
        assertThat(deserialized).isEqualTo(original);
    }

    @ParameterizedTest
    @MethodSource("vectorDistanceFunctions")
    void mismatchedDimensionsAreRejected(BuiltInFunction<?> function) {
        // vectors of different dimensions must not produce a distance
        final DistanceValue value = distance(function, VECTOR_1_2_3, VECTOR_1_2);
        assertThatThrownBy(() -> value.evalWithoutStore(EvaluationContext.EMPTY))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void mixedPrecisionVectorsUseDecodedComponents() {
        // half and double vectors with the same components produce the metric on the decoded components
        final HalfRealVector half = new HalfRealVector(new double[] {1.0, 2.0, 3.0});
        final DoubleRealVector dbl = new DoubleRealVector(new double[] {4.0, 5.0, 6.0});
        final Value halfValue = new LiteralValue<>(Type.Vector.of(false, 16, 3), half);
        final Value doubleValue = new LiteralValue<>(Type.Vector.of(false, 64, 3), dbl);
        assertThat(distance(new DistanceValue.EuclideanSquareDistanceFn(), halfValue, doubleValue)
                .evalWithoutStore(EvaluationContext.EMPTY))
                .isEqualTo(27.0);
        assertThat(distance(new DistanceValue.DotProductDistanceFn(), halfValue, doubleValue)
                .evalWithoutStore(EvaluationContext.EMPTY))
                .isEqualTo(Metric.DOT_PRODUCT_METRIC.distance(half, dbl));
    }

    @Test
    void operatorsHaveDistinctHashesAndWithChildrenKeepsOperator() {
        // each operator contributes to the plan hash, and withChildren keeps the operator
        final Set<Integer> planHashes = new HashSet<>();
        final Set<Integer> semanticHashes = new HashSet<>();
        vectorDistanceFunctions().forEach(function -> {
            final DistanceValue value = distance(function, VECTOR_1_2_3, VECTOR_4_5_6);
            planHashes.add(value.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
            semanticHashes.add(value.semanticHashCode());
            final DistanceValue swapped = value.withChildren(ImmutableList.of(VECTOR_4_5_6, VECTOR_1_2_3));
            assertThat(swapped.getOperator()).isEqualTo(value.getOperator());
            assertThat(swapped.evalWithoutStore(EvaluationContext.EMPTY))
                    .isEqualTo(value.evalWithoutStore(EvaluationContext.EMPTY));
        });
        assertThat(planHashes).hasSize(4);
        assertThat(semanticHashes).hasSize(4);
    }
}
