/*
 * NullableArrayTypeUtils.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2022 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.record.expressions.RecordKeyExpressionProto;
import com.apple.foundationdb.record.metadata.expressions.NestingKeyExpression;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.record.query.plan.cascades.values.MessageHelpers;
import com.google.common.base.Verify;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Optional;

/**
 * A Utils class that holds logic related to nullable arrays.
 */
public final class NullableArrayTypeUtils {
    @Nonnull
    private static final String REPEATED_FIELD_NAME = "values";

    private NullableArrayTypeUtils() {
        throw new IllegalStateException("Utility class");
    }

    /**
     * {@return the fieldName of the repeated field}
     */
    @Nonnull
    public static String getRepeatedFieldName() {
        return REPEATED_FIELD_NAME;
    }

    /**
     * Constructs the record type that wraps a nullable array, that is, a record with a single repeated field named
     * {@link #getRepeatedFieldName()} holding the array’s elements. A nullable array is represented this way because a
     * protobuf {@code repeated} field cannot itself be null, so the wrapper’s presence indicates the nullness of the
     * array.
     *
     * @param elementType the type of the array elements
     * @return the wrapper record type for an array of {@code elementType}
     */
    @Nonnull
    public static Type.Record wrapperTypeFor(@Nonnull final Type elementType) {
        return Type.Record.fromFields(List.of(
                Type.Record.Field.of(new Type.Array(elementType), Optional.of(getRepeatedFieldName()))));
    }

    /**
     * Resolves the descriptor of the wrapper message for an array of {@code elementType} (see {@link #wrapperTypeFor}).
     * Accumulators that collect elements into an array, such as those of {@code ARRAY_AGG()} and
     * {@code ARRAY_CONCAT_AGG()}, wrap the collected elements in this message to serialize their partial state.
     *
     * <p>The descriptor is taken from the given plan-wide repository rather than built on the side, so that a restored
     * element is backed by the same descriptor as a freshly collected one. The repository is guaranteed to hold the
     * wrapper type, since it is built from the plan’s used types, and registering a (nullable) array type will register
     * the wrapper along with it; see {@link Type.Array#defineProtoType} and {@link Type.Array#addProtoField}. A
     * repository without it would be a plan-construction bug, which the repository itself reports.
     *
     * @param typeRepository the plan-wide repository to resolve the wrapper type in
     * @param elementType the type of the array elements
     * @return the descriptor of the wrapper message for {@code elementType}
     */
    @Nonnull
    public static Descriptors.Descriptor wrapperDescriptorIn(@Nonnull final TypeRepository typeRepository,
                                                             @Nonnull final Type elementType) {
        return Verify.verifyNotNull(typeRepository.getMessageDescriptor(wrapperTypeFor(elementType)));
    }

    /**
     * Check whether a descriptor describes a wrapped array. Message that looks like:
     * message M {
     * repeated R values = 1;
     * }
     * is considered to be a wrapped array.
     *
     * @param descriptor The protobuf descriptor.
     * @return <code>true</code> if it describes a wrapped array, otherwise <code>false</code>.
     */
    public static boolean describesWrappedArray(@Nonnull Descriptors.Descriptor descriptor) {
        if (descriptor.getFields().size() == 1) {
            Descriptors.FieldDescriptor fieldDescriptor = descriptor.getFields().get(0);
            return fieldDescriptor.isRepeated() && REPEATED_FIELD_NAME.equals(fieldDescriptor.getName());
        } else {
            return false;
        }
    }

    /**
     * Check whether the given nesting key expression is a wrapped array field.
     *
     * @param nestingKeyExpression the nesting keyExpression.
     * @return The fan type of the wrapped {@code "values"} field, or empty if this is not an array wrapper.
     */
    @Nonnull
    public static Optional<RecordKeyExpressionProto.Field.FanType> matchArrayWrapper(@Nonnull NestingKeyExpression nestingKeyExpression) {
        RecordKeyExpressionProto.KeyExpression child = nestingKeyExpression.getChild().toKeyExpression();
        if (child.hasNesting()) {
            // if child is Nesting, check child.parent
            RecordKeyExpressionProto.Field firstChild = child.getNesting().getParent();
            return matchWrappedField(firstChild);
        } else if (child.hasField()) {
            // if child is Field, check itself
            return matchWrappedField(child.getField());
        }
        return Optional.empty();
    }

    /**
     * If the value is a {@link Message} for a nullable array, unwrap the value wrapper.
     *
     * @param value The input value.
     * @param type The input type.
     * @return The unwrapped value.
     */
    @Nullable
    public static Object unwrapIfArray(@Nullable Object value, @Nonnull Type type) {
        if (value == null) {
            return null;
        }
        // Note: The value may already be a `List`, as this is also called during evaluation (e.g. `FieldValue#eval()`).
        if (value instanceof Message && type.isArray() && type.isNullable()) {
            return MessageHelpers.getFieldOnMessage((Message)value, NullableArrayTypeUtils.getRepeatedFieldName());
        } else {
            return value;
        }
    }

    /**
     * Check whether the given field is a wrapped array.
     *
     * @param field The input field.
     * @return The fan type if this is a wrapped array field, or empty otherwise.
     */
    @Nonnull
    private static Optional<RecordKeyExpressionProto.Field.FanType> matchWrappedField(@Nonnull RecordKeyExpressionProto.Field field) {
        if (REPEATED_FIELD_NAME.equals(field.getFieldName())) {
            return Optional.of(field.getFanType());
        }
        return Optional.empty();
    }
}
