/*
 * MessageValues.java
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

package com.apple.foundationdb.record.ir.runtime;

import com.apple.foundationdb.record.TupleFieldsProto;
import com.apple.foundationdb.record.metadata.expressions.TupleFieldsHelper;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordVersion;
import com.apple.foundationdb.record.query.plan.cascades.NullableArrayTypeUtils;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.record.query.plan.cascades.values.MessageHelpers;
import com.apple.foundationdb.record.query.plan.cascades.values.RecordConstructorValue;
import com.apple.foundationdb.record.util.VectorUtils;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * The conversions between the values of FRL-IR and the fields of the protobuf messages that hold records at run time.
 * The conversions are those of Cascades, so that a record is the same message in FRL-IR and in a Cascades plan:
 * building a record follows {@code RecordConstructorValue.eval}, and reading a field follows {@code FieldValue.eval}.
 * The two Cascades helpers for nullable arrays and for the values that a field holds in another form are not public,
 * so this class mirrors them; making them public would remove the copies.
 */
final class MessageValues {
    private MessageValues() {
    }

    /**
     * Builds a record.
     *
     * @param typeRepository the type repository, with a descriptor for the type of the record
     * @param type the type of the record
     * @param fieldValues the values of the fields, in the order of the fields; a value is {@code null} for an unset
     *        nullable field, and a record can be in either of its forms, see {@link RecordValues}
     * @return the message of the record
     */
    @Nonnull
    static Message record(@Nonnull final TypeRepository typeRepository, @Nonnull final Type.Record type,
                          @Nonnull final List<Object> fieldValues) {
        final DynamicMessage.Builder builder = Objects.requireNonNull(typeRepository.newMessageBuilder(type));
        final List<Descriptors.FieldDescriptor> descriptors = builder.getDescriptorForType().getFields();
        final List<Type.Record.Field> fields = Objects.requireNonNull(type.getFields());
        for (int i = 0; i < fields.size(); i++) {
            final Type fieldType = fields.get(i).getFieldType();
            final Object value = RecordConstructorValue.deepCopyIfNeeded(typeRepository, fieldType,
                    plain(fieldType, fieldValues.get(i)));
            if (value != null) {
                final Descriptors.FieldDescriptor descriptor = descriptors.get(i);
                builder.setField(descriptor,
                        fieldType.isArray() && fieldType.isNullable() ? wrapNullableArray(descriptor, value) : value);
            }
        }
        return builder.build();
    }

    /**
     * Reads a field of a record.
     *
     * @param record the message of the record
     * @param type the type of the record
     * @param ordinal the position of the field in the type, which is also its position in the descriptor
     * @return the value of the field, or {@code null} if the field is not set
     */
    @Nullable
    static Object field(@Nonnull final Message record, @Nonnull final Type.Record type, final int ordinal) {
        final Type fieldType = Objects.requireNonNull(type.getFields()).get(ordinal).getFieldType();
        final Object value = MessageHelpers.getFieldOnMessageByOrdinal(record, ordinal);
        return unwrap(fieldType, NullableArrayTypeUtils.unwrapIfArray(value, fieldType));
    }

    /**
     * Returns a value in the form that a field of a message holds. A record can have come with the query result of an
     * element of a stream, see {@link RecordValues}, also as an element of an array, and a field holds only its
     * message.
     */
    @Nullable
    private static Object plain(@Nonnull final Type type, @Nullable final Object value) {
        if (value == null) {
            return null;
        }
        if (type instanceof Type.Record) {
            return RecordValues.message(value);
        }
        if (type instanceof Type.Array arrayType) {
            final Type elementType = Objects.requireNonNull(arrayType.getElementType());
            final List<?> elements = (List<?>)Objects.requireNonNull(RecordValues.datum(value));
            final List<Object> plainElements = new ArrayList<>(elements.size());
            for (final Object element : elements) {
                plainElements.add(plain(elementType, element));
            }
            return plainElements;
        }
        return RecordValues.datum(value);
    }

    /**
     * Wraps the elements of a nullable array into the message that holds them in a field, as
     * {@code MessageHelpers.wrapIfNullableArray} does: a nullable array is a message with one repeated field.
     */
    @Nonnull
    private static Message wrapNullableArray(@Nonnull final Descriptors.FieldDescriptor descriptor,
                                             @Nonnull final Object elements) {
        final Descriptors.Descriptor wrapper = descriptor.getMessageType();
        final Descriptors.FieldDescriptor values =
                Objects.requireNonNull(wrapper.findFieldByName(NullableArrayTypeUtils.getRepeatedFieldName()));
        return DynamicMessage.newBuilder(wrapper).setField(values, elements).build();
    }

    /**
     * Converts the value of a field from the form in which the message holds it, as {@code FieldValue} does: a
     * version and a vector are bytes in a message, and a UUID can be a message.
     */
    @Nullable
    private static Object unwrap(@Nonnull final Type type, @Nullable final Object value) {
        if (value == null) {
            return null;
        }
        if (type instanceof Type.Array arrayType) {
            final Type elementType = Objects.requireNonNull(arrayType.getElementType());
            final List<?> elements = (List<?>)value;
            final List<Object> unwrapped = new ArrayList<>(elements.size());
            for (final Object element : elements) {
                unwrapped.add(unwrap(elementType, element));
            }
            return Collections.unmodifiableList(unwrapped);
        }
        if (type.getTypeCode() == Type.TypeCode.VERSION) {
            return FDBRecordVersion.fromBytes(((ByteString)value).toByteArray(), false);
        }
        if (type.isUuid() && value instanceof Message message) {
            return TupleFieldsHelper.fromProto(message, TupleFieldsProto.UUID.getDescriptor());
        }
        if (type.isVector()) {
            return VectorUtils.parseVector((ByteString)value, (Type.Vector)type);
        }
        return value;
    }
}
