/*
 * RecordConstructorValueAutoQATest.java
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
import com.apple.foundationdb.record.TupleFieldsProto;
import com.apple.foundationdb.record.query.plan.cascades.Column;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * Additional tests for {@link RecordConstructorValue}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class RecordConstructorValueAutoQATest {

    @Test
    void deepCopyMessageWithNestedRecordTest() {
        // deepCopyIfNeeded copies a message whose field is a nested record into the target repository's descriptors
        final var innerType = Type.Record.fromFieldsWithName("innerType", false,
                List.of(Type.Record.Field.of(Type.primitiveType(Type.TypeCode.INT), Optional.of("a"))));
        final var outerType = Type.Record.fromFieldsWithName("outerType", false,
                List.of(Type.Record.Field.of(innerType, Optional.of("inner"))));
        final var repo = TypeRepository.newBuilder();
        outerType.defineProtoType(repo);

        final var typeRepoSrc = repo.build();
        final var typeRepoTarget = repo.build();

        final var innerDescriptor = Objects.requireNonNull(typeRepoSrc.getMessageDescriptor("innerType"));
        final var innerMessage = DynamicMessage.newBuilder(innerDescriptor)
                .setField(innerDescriptor.findFieldByName("a"), 42)
                .build();
        final var outerDescriptor = Objects.requireNonNull(typeRepoSrc.getMessageDescriptor("outerType"));
        final var outerMessage = DynamicMessage.newBuilder(outerDescriptor)
                .setField(outerDescriptor.findFieldByName("inner"), innerMessage)
                .build();

        final var copied = (Message)RecordConstructorValue.deepCopyIfNeeded(typeRepoTarget, outerType, outerMessage);
        final var targetOuterDescriptor = Objects.requireNonNull(typeRepoTarget.getMessageDescriptor("outerType"));
        assertSame(targetOuterDescriptor, Objects.requireNonNull(copied).getDescriptorForType());
        final var copiedInner = (Message)copied.getField(targetOuterDescriptor.findFieldByName("inner"));
        final var targetInnerDescriptor = Objects.requireNonNull(typeRepoTarget.getMessageDescriptor("innerType"));
        assertSame(targetInnerDescriptor, copiedInner.getDescriptorForType());
        assertEquals(42, copiedInner.getField(targetInnerDescriptor.findFieldByName("a")));
    }

    @Test
    void evalUuidArray() {
        // a record constructor with an array of UUIDs stores each element as a TupleFieldsProto.UUID message
        final var field = Type.Record.Field.of(new Type.Array(false, Type.uuidType(false)), Optional.of("ids"));
        final var type = Type.Record.fromFieldsWithName("TypeWithUuidArray", false, List.of(field));
        final var repo = TypeRepository.newBuilder();
        type.defineProtoType(repo);
        final var evaluationContext = EvaluationContext.forTypeRepository(repo.build());

        final var uuids = List.of(new UUID(1L, 2L), new UUID(-3L, 4L));
        final var value = RecordConstructorValue.ofColumns(List.of(Column.of(field, new LiteralValue<>(field.getFieldType(), uuids))));
        final var result = (Message)Objects.requireNonNull(value.eval(null, evaluationContext));
        final var ids = (List<?>)result.getField(result.getDescriptorForType().findFieldByName("ids"));
        assertEquals(2, ids.size());
        for (int i = 0; i < uuids.size(); i++) {
            final var uuidMessage = (Message)ids.get(i);
            final var descriptor = TupleFieldsProto.UUID.getDescriptor();
            assertEquals(uuids.get(i).getMostSignificantBits(), uuidMessage.getField(descriptor.findFieldByName("most_significant_bits")));
            assertEquals(uuids.get(i).getLeastSignificantBits(), uuidMessage.getField(descriptor.findFieldByName("least_significant_bits")));
        }
    }

    @Test
    void serializationRoundTripPreservesEqualityAndPlanHash() {
        // toProto / fromProto of a named, nested record constructor yields an equal value with the same type and plan hash
        final var inner = RecordConstructorValue.ofColumns(List.of(
                Column.of(Optional.of("x"), LiteralValue.ofScalar(1L)),
                Column.of(Optional.of("y"), new NullValue(Type.primitiveType(Type.TypeCode.STRING)))), true);
        final var outer = RecordConstructorValue.ofColumnsAndName(List.of(
                Column.of(Optional.of("inner"), inner),
                Column.of(Optional.of("z"), LiteralValue.ofScalar("abc"))), "outerName");

        final var proto = outer.toValueProto(PlanSerializationContext.newForCurrentMode());
        final var deserialized = Value.fromValueProto(PlanSerializationContext.newForCurrentMode(), proto);
        assertNotSame(outer, deserialized);
        assertEquals(outer, deserialized);
        assertEquals(outer.hashCode(), deserialized.hashCode());
        assertEquals(outer.getResultType(), deserialized.getResultType());
        assertEquals(outer.planHash(PlanHashable.CURRENT_FOR_CONTINUATION), deserialized.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
    }
}
