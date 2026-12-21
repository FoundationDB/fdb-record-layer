/*
 * VariadicFunctionValueAutoQATest.java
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

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.cascades.values.VariadicFunctionValue;
import com.apple.foundationdb.record.query.plan.serialization.DefaultPlanSerializationRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests of {@link VariadicFunctionValue}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class VariadicFunctionValueAutoQATest {

    private static Object evaluate(BuiltInFunction<Value> function, Value... args) {
        final Value value = (Value)function.encapsulate(CallSiteArguments.ofPositional(List.of(args)));
        return value.eval(null, EvaluationContext.empty());
    }

    @Test
    void greatestOfNegativeFloatsReturnsLargestArgument() {
        // BUG AQA-74: GREATEST_FLOAT/GREATEST_DOUBLE start the running maximum at Float/Double.MIN_VALUE, the
        // smallest positive values. Spec: docs/sphinx/source/reference/Functions/scalar_functions/greatest.rst:7,20
        // ("Returns the largest value among all provided expressions").
        // GREATEST() over FLOAT arguments that are all negative must return the largest of them.
        final Object result = evaluate(new VariadicFunctionValue.GreatestFn(),
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.FLOAT), -2.0F),
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.FLOAT), -1.0F));
        assertThat(result).isEqualTo(-1.0F);
    }

    @Test
    void greatestOfNegativeDoublesReturnsLargestArgument() {
        // BUG AQA-74: same as greatestOfNegativeFloatsReturnsLargestArgument. Spec:
        // docs/sphinx/source/reference/Functions/scalar_functions/greatest.rst:7,20 ("Returns the largest value among
        // all provided expressions").
        // GREATEST() over DOUBLE arguments that are all non-positive must return the largest of them.
        final Object result = evaluate(new VariadicFunctionValue.GreatestFn(),
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.DOUBLE), -2.0),
                new LiteralValue<>(Type.primitiveType(Type.TypeCode.DOUBLE), 0.0));
        assertThat(result).isEqualTo(0.0);
    }

    @Test
    void greatestAndLeastOverSameArgumentsAreNotEqual() {
        // BUG AQA-75: VariadicFunctionValue does not override equalsWithoutChildren, so equality ignores the operator
        // while hashCode includes it. Spec: Object#hashCode contract; VariadicFunctionValue.hashCodeWithoutChildren
        // (165-167) hashes the operator; ArithmeticValue.equalsWithoutChildren (156-162).
        // GREATEST(a, b) and LEAST(a, b) compute different results, so they must not be equal Values.
        final Value a = new LiteralValue<>(Type.primitiveType(Type.TypeCode.INT), 1);
        final Value b = new LiteralValue<>(Type.primitiveType(Type.TypeCode.INT), 2);
        final Value greatest = (Value)new VariadicFunctionValue.GreatestFn().encapsulate(CallSiteArguments.ofPositional(a, b));
        final Value least = (Value)new VariadicFunctionValue.LeastFn().encapsulate(CallSiteArguments.ofPositional(a, b));
        assertThat(greatest.eval(null, EvaluationContext.empty()))
                .isNotEqualTo(least.eval(null, EvaluationContext.empty()));
        assertThat(greatest).isNotEqualTo(least);
    }

    @Test
    void coalesceSerializationRoundTripPreservesTypeAndResult() {
        // A COALESCE() with a non-nullable argument survives a proto round trip with the same type and result.
        final Value nullableInt = new LiteralValue<>(Type.primitiveType(Type.TypeCode.INT), null);
        final Value nonNullLong = new LiteralValue<>(Type.primitiveType(Type.TypeCode.LONG, false), 7L);
        final Value coalesce = (Value)new VariadicFunctionValue.CoalesceFn()
                .encapsulate(CallSiteArguments.ofPositional(nullableInt, nonNullLong));
        final PlanSerializationContext context = PlanSerializationContext.newForCurrentMode(DefaultPlanSerializationRegistry.INSTANCE);
        final Value roundTripped = Value.fromValueProto(context, coalesce.toValueProto(context));
        assertThat(roundTripped.getResultType()).isEqualTo(coalesce.getResultType());
        assertThat(roundTripped.getResultType().isNullable()).isFalse();
        assertThat(roundTripped).isEqualTo(coalesce);
        assertThat(roundTripped.eval(null, EvaluationContext.empty())).isEqualTo(7L);
    }
}
