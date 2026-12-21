/*
 * PromoteValueAutoQATest.java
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
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for {@link PromoteValue}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class PromoteValueAutoQATest {
    private static final Type INT = Type.primitiveType(Type.TypeCode.INT, false);
    private static final Type LONG = Type.primitiveType(Type.TypeCode.LONG, false);
    private static final Type DOUBLE = Type.primitiveType(Type.TypeCode.DOUBLE, false);
    private static final Type STRING = Type.primitiveType(Type.TypeCode.STRING, false);

    @Test
    void promotionsToDifferentTypesAreNotEqual() {
        // BUG AQA-67: PromoteValue does not override equalsWithoutChildren, so equality ignores promoteToType while
        // hashCode includes it. Spec: Object#hashCode contract; PromoteValue.hashCodeWithoutChildren (330-333) hashes
        // promoteToType; CastValue.equalsWithoutChildren (395-401).
        // promote(x AS LONG) and promote(x AS DOUBLE) compute different values, so they must not be equal
        // BUG: PromoteValue does not override equalsWithoutChildren, so promoteToType is ignored by equals()
        // while hashCodeWithoutChildren() includes it
        final Value in = QuantifiedObjectValue.of(CorrelationIdentifier.of("q"), INT);
        final Value toLong = PromoteValue.inject(in, LONG);
        final Value toDouble = PromoteValue.inject(in, DOUBLE);
        assertThat(toLong.getResultType()).isNotEqualTo(toDouble.getResultType());
        assertThat(toLong).isNotEqualTo(toDouble);
    }

    @Test
    void evalPromotesNullableIntArrayToNullableLongArray() {
        // a top-level nullable array promotion goes through the wrapper message and comes back as a list of longs
        final Type.Array from = new Type.Array(true, INT);
        final Type.Array to = new Type.Array(true, LONG);
        final Value promoted = PromoteValue.inject(new LiteralValue<>(from, List.of(1, 2)), to);
        final TypeRepository typeRepository = TypeRepository.newBuilder().addTypeIfNeeded(to).build();
        assertThat(promoted.eval(null, EvaluationContext.forTypeRepository(typeRepository)))
                .isEqualTo(List.of(1L, 2L));
    }

    @Test
    void evalPromotesEmptyArrayToNullableArray() {
        // the untyped empty array [] promoted to a nullable array evaluates to an empty list
        final Type.Array to = new Type.Array(true, LONG);
        final Value promoted = PromoteValue.inject(new LiteralValue<>(Type.noneType(), List.of()), to);
        final TypeRepository typeRepository = TypeRepository.newBuilder().addTypeIfNeeded(to).build();
        assertThat(promoted.eval(null, EvaluationContext.forTypeRepository(typeRepository)))
                .isEqualTo(List.of());
    }

    @Test
    void evalPromotesRecordFieldsAndArrayFieldNullability() {
        // a record promotion widens a scalar field and changes the nullability of an array field
        final Type.Record from = Type.Record.fromFields(false, ImmutableList.of(
                Type.Record.Field.of(INT, Optional.of("a")),
                Type.Record.Field.of(STRING, Optional.of("b")),
                Type.Record.Field.of(new Type.Array(false, INT), Optional.of("c"))));
        final Type.Record to = Type.Record.fromFields(false, ImmutableList.of(
                Type.Record.Field.of(LONG, Optional.of("a")),
                Type.Record.Field.of(STRING, Optional.of("b")),
                Type.Record.Field.of(new Type.Array(true, LONG), Optional.of("c"))));
        final TypeRepository typeRepository = TypeRepository.newBuilder()
                .addTypeIfNeeded(from).addTypeIfNeeded(to).build();
        final var builder = typeRepository.newMessageBuilder(from);
        final var descriptor = builder.getDescriptorForType();
        builder.setField(descriptor.findFieldByName("a"), 7);
        builder.setField(descriptor.findFieldByName("b"), "x");
        builder.addRepeatedField(descriptor.findFieldByName("c"), 3);
        builder.addRepeatedField(descriptor.findFieldByName("c"), 4);
        final Message message = builder.build();

        final Value promoted = PromoteValue.inject(new LiteralValue<>(from, message), to);
        final EvaluationContext context = EvaluationContext.forTypeRepository(typeRepository);
        assertThat(FieldValue.ofFieldName(promoted, "a").eval(null, context)).isEqualTo(7L);
        assertThat(FieldValue.ofFieldName(promoted, "b").eval(null, context)).isEqualTo("x");
        assertThat(FieldValue.ofFieldName(promoted, "c").eval(null, context)).isEqualTo(List.of(3L, 4L));
    }
}
