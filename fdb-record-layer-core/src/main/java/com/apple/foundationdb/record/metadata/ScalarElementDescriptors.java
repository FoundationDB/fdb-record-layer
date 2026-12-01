/*
 * ScalarElementDescriptors.java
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

package com.apple.foundationdb.record.metadata;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.RecordCoreArgumentException;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;

/**
 * Descriptors of the one-field messages that wrap the elements of a scalar array.
 *
 * <p>A constituent of an {@link UnnestedRecordType} is a message, so that an index key can navigate to the fields of
 * it. The elements of an array of scalars are not messages. To make them constituents all the same, each element is
 * wrapped in a message with the single field {@link #VALUE_FIELD}, whose type is the type of the element. There is one
 * such message per scalar type. They are defined here, rather than in the meta-data, so that a meta-data does not have
 * to carry them: the full name of the message is all that the serialization of a constituent needs to name it, and
 * {@link #lookup(String)} resolves it again.
 */
@API(API.Status.INTERNAL)
public final class ScalarElementDescriptors {
    /**
     * Name of the single field of each wrapper message.
     */
    @Nonnull
    public static final String VALUE_FIELD = "value";

    @Nonnull
    private static final String PACKAGE = "com.apple.foundationdb.record.scalar_element";

    @Nonnull
    private static final Map<DescriptorProtos.FieldDescriptorProto.Type, Descriptors.Descriptor> BY_TYPE =
            buildDescriptors();

    private ScalarElementDescriptors() {
    }

    /**
     * Whether the elements of an array of the given protobuf type can be wrapped.
     *
     * @param type the type of the field holding the array
     * @return whether a wrapper message exists for the type
     */
    public static boolean isSupported(@Nonnull final DescriptorProtos.FieldDescriptorProto.Type type) {
        return BY_TYPE.containsKey(type);
    }

    /**
     * Get the wrapper message for the elements of an array of the given type.
     *
     * @param type the type of the field holding the array
     * @return the descriptor of the message wrapping one element
     */
    @Nonnull
    public static Descriptors.Descriptor forType(@Nonnull final DescriptorProtos.FieldDescriptorProto.Type type) {
        final Descriptors.Descriptor descriptor = BY_TYPE.get(type);
        if (descriptor == null) {
            throw new RecordCoreArgumentException("no wrapper message for the element type of a scalar array")
                    .addLogInfo(LogMessageKeys.EXPECTED, type);
        }
        return descriptor;
    }

    /**
     * Resolve a wrapper message from its full name.
     *
     * @param fullName the full name of a message
     * @return the wrapper message with that name, or empty if the name is not that of a wrapper
     */
    @Nonnull
    public static Optional<Descriptors.Descriptor> lookup(@Nonnull final String fullName) {
        return BY_TYPE.values().stream()
                .filter(descriptor -> descriptor.getFullName().equals(fullName))
                .findFirst();
    }

    /**
     * Whether a message is one of the wrapper messages.
     *
     * @param descriptor the descriptor of a message
     * @return whether it describes the wrapper of the element of a scalar array
     */
    public static boolean isWrapper(@Nonnull final Descriptors.Descriptor descriptor) {
        return lookup(descriptor.getFullName()).isPresent();
    }

    /**
     * Wrap an element of a scalar array.
     *
     * @param wrapper the wrapper message to build
     * @param element the element, as evaluating a key expression over the array returns it
     * @return a message of the wrapper type holding the element
     */
    @Nonnull
    public static Message wrap(@Nonnull final Descriptors.Descriptor wrapper, @Nonnull final Object element) {
        final Descriptors.FieldDescriptor field = wrapper.findFieldByName(VALUE_FIELD);
        if (field == null) {
            throw new RecordCoreException("message is not the wrapper of a scalar element")
                    .addLogInfo(LogMessageKeys.EXPECTED, wrapper.getFullName());
        }
        return DynamicMessage.newBuilder(wrapper)
                .setField(field, element instanceof byte[] bytes ? ByteString.copyFrom(bytes) : element)
                .build();
    }

    @Nonnull
    private static Map<DescriptorProtos.FieldDescriptorProto.Type, Descriptors.Descriptor> buildDescriptors() {
        final Map<DescriptorProtos.FieldDescriptorProto.Type, Descriptors.Descriptor> descriptors =
                new EnumMap<>(DescriptorProtos.FieldDescriptorProto.Type.class);
        for (final DescriptorProtos.FieldDescriptorProto.Type type : DescriptorProtos.FieldDescriptorProto.Type.values()) {
            if (type == DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE
                    || type == DescriptorProtos.FieldDescriptorProto.Type.TYPE_GROUP
                    || type == DescriptorProtos.FieldDescriptorProto.Type.TYPE_ENUM) {
                continue;
            }
            final String messageName = "ScalarElement_" + type.name().substring("TYPE_".length());
            final DescriptorProtos.FileDescriptorProto.Builder file = DescriptorProtos.FileDescriptorProto.newBuilder()
                    .setName(PACKAGE.replace('.', '/') + "/" + messageName + ".proto")
                    .setPackage(PACKAGE)
                    .setSyntax("proto2");
            file.addMessageTypeBuilder()
                    .setName(messageName)
                    .addFieldBuilder()
                    .setName(VALUE_FIELD)
                    .setNumber(1)
                    .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                    .setType(type);
            try {
                descriptors.put(type, Descriptors.FileDescriptor.buildFrom(file.build(), new Descriptors.FileDescriptor[0])
                        .findMessageTypeByName(messageName));
            } catch (Descriptors.DescriptorValidationException e) {
                throw new RecordCoreException("unable to build the wrapper of a scalar element", e)
                        .addLogInfo(LogMessageKeys.EXPECTED, type);
            }
        }
        return descriptors;
    }
}
