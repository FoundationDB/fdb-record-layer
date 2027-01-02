/*
 * TupleValues.java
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

import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.ITagType;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordVersion;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Map;

/**
 * The tuple form of the values of FRL-IR: an element of an FDB tuple for each value, chosen by the type of the value.
 * A continuation of a stream block holds the values that a resume cannot compute again in this form, see
 * {@link Activation}. The tuple form is for now, until a serialization format of FRL-IR replaces it.
 * <ul>
 *     <li>A boolean, a float, a double, a string, and a UUID are themselves, and an int and a bigint are a long.</li>
 *     <li>Bytes and a version are their bytes.</li>
 *     <li>An enum value is its number.</li>
 *     <li>An array is a nested tuple of its elements, and a record is a nested tuple of its fields, in the order of the
 *     fields.</li>
 *     <li>A union value is a nested tuple of its tag and of the tuple form of its member value, see
 *     {@link UnionValue}. The tag tells the member type when the value is decoded: the enum value of that number for a
 *     tagged union, and the member type of that identity for a regular union, see {@link TypeIdentities}.</li>
 *     <li>A token of one member of a union is its tag, and a token of several members a nested tuple of its tags.</li>
 *     <li>{@code null} is {@code null}.</li>
 * </ul>
 * The other types have no tuple form: {@code half} and {@code void}, vectors, streams, functions, meta types, extern
 * types, and type parameters. A stream and a function cannot be in a continuation in any form: a resume creates them
 * again.
 */
final class TupleValues {
    private TupleValues() {
    }

    /**
     * Returns whether the values of a type have a tuple form.
     *
     * @param type the type
     * @return {@code true} if every value of the type has a tuple form
     */
    static boolean hasTupleForm(@Nonnull final IType type) {
        if (type instanceof IPrimitiveType primitive) {
            return primitive.kind() != IPrimitiveType.Kind.HALF && primitive.kind() != IPrimitiveType.Kind.VOID;
        }
        if (type instanceof IEnumType) {
            return true;
        }
        if (type instanceof IArrayType arrayType) {
            return hasTupleForm(arrayType.elementType());
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().allMatch(field -> hasTupleForm(field.type()));
        }
        if (type instanceof IUnionType unionType) {
            return unionType.memberTypes().stream().allMatch(TupleValues::hasTupleForm);
        }
        return type instanceof ITagType || type instanceof ITagsType;
    }

    /**
     * Returns the tuple form of a value.
     *
     * @param type the type of the value, which has a tuple form, see {@link #hasTupleForm}
     * @param value the value at run time; a record or an array can be in either of its forms, see
     *        {@link RecordValues}
     * @param program the program that the value belongs to, with the Cascades types of its record types
     * @return the element of a tuple for the value
     */
    @Nullable
    static Object encode(@Nonnull final IType type, @Nullable final Object value,
                         @Nonnull final ExecutableProgram program) {
        if (value == null) {
            return null;
        }
        if (type instanceof IPrimitiveType primitive) {
            switch (primitive.kind()) {
                case INT:
                case BIGINT:
                    return ((Number)RecordValues.datum(value)).longValue();
                case BYTES:
                    final Object bytes = RecordValues.datum(value);
                    return bytes instanceof ByteString byteString ? byteString.toByteArray() : bytes;
                case VERSION:
                    return ((FDBRecordVersion)RecordValues.datum(value)).toBytes();
                default:
                    return RecordValues.datum(value);
            }
        }
        if (type instanceof IEnumType) {
            return (long)((Descriptors.EnumValueDescriptor)RecordValues.datum(value)).getNumber();
        }
        if (type instanceof IArrayType arrayType) {
            final List<?> elements = (List<?>)RecordValues.datum(value);
            final List<Object> encoded = new ArrayList<>(elements.size());
            for (final Object element : elements) {
                encoded.add(encode(arrayType.elementType(), element, program));
            }
            return Tuple.fromList(encoded);
        }
        if (type instanceof IRecordType recordType) {
            final Message message = RecordValues.message(value);
            final Type.Record cascadesType = program.cascadesRecordType(recordType);
            final List<Object> encoded = new ArrayList<>(recordType.fields().size());
            for (int i = 0; i < recordType.fields().size(); i++) {
                encoded.add(encode(recordType.fields().get(i).type(), MessageValues.field(message, cascadesType, i),
                        program));
            }
            return Tuple.fromList(encoded);
        }
        if (type instanceof IUnionType unionType) {
            final UnionValue union = (UnionValue)Objects.requireNonNull(RecordValues.datum(value));
            return Tuple.from(union.tag(), encode(memberType(unionType, union.tag(), program), union.value(), program));
        }
        if (type instanceof ITagType) {
            return ((TagToken)value).tag();
        }
        if (type instanceof ITagsType) {
            return Tuple.fromList(ImmutableList.copyOf(((TagsToken)value).tags()));
        }
        throw new IllegalArgumentException("only a value of a type with a tuple form has a tuple form");
    }

    /**
     * Returns the member type of the tag of a union value: the member type of the enum value with the number of the
     * tag in a tagged union, and the member type whose identity is the tag in a regular union.
     */
    @Nonnull
    private static IType memberType(@Nonnull final IUnionType union, final long tag,
                                    @Nonnull final ExecutableProgram program) {
        if (union.isRegular()) {
            return union.memberTypes()
                    .stream()
                    .filter(member -> program.typeIdentity(member) == tag)
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("the tag of a union value is a tag of its union"));
        }
        return union.taggedMembers()
                .entrySet()
                .stream()
                .filter(entry -> entry.getKey().number() == tag)
                .map(Map.Entry::getValue)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("the tag of a union value is a tag of its union"));
    }

    /**
     * Returns the value at run time of a tuple form.
     *
     * @param type the type of the value, which has a tuple form, see {@link #hasTupleForm}
     * @param element the element of a tuple that {@link #encode} gave for the value; a tuple decoded from bytes gives a
     *        nested tuple as a list
     * @param program the program that the value belongs to, with the descriptors of its record types and enum types
     * @return the value at run time; a record is its message
     */
    @Nullable
    static Object decode(@Nonnull final IType type, @Nullable final Object element,
                         @Nonnull final ExecutableProgram program) {
        if (element == null) {
            return null;
        }
        if (type instanceof IPrimitiveType primitive) {
            switch (primitive.kind()) {
                case INT:
                    return ((Number)element).intValue();
                case BIGINT:
                    return ((Number)element).longValue();
                case BYTES:
                    return ByteString.copyFrom((byte[])element);
                case VERSION:
                    // a key of the record layer, such as the key of a version index, holds a version as a versionstamp
                    return element instanceof Versionstamp versionstamp
                            ? FDBRecordVersion.fromVersionstamp(versionstamp)
                            : FDBRecordVersion.fromBytes((byte[])element, false);
                default:
                    return element;
            }
        }
        if (type instanceof IEnumType enumType) {
            final int number = ((Number)element).intValue();
            final IEnumType.Value value = enumType.values()
                    .stream()
                    .filter(candidate -> candidate.number() == number)
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("an enum value has a number of its type"));
            return program.enumValue(enumType, value);
        }
        if (type instanceof IArrayType arrayType) {
            final List<?> items = items(element);
            final List<Object> elements = new ArrayList<>(items.size());
            for (final Object item : items) {
                elements.add(decode(arrayType.elementType(), item, program));
            }
            return Collections.unmodifiableList(elements);
        }
        if (type instanceof IRecordType recordType) {
            final List<?> items = items(element);
            Preconditions.checkArgument(items.size() == recordType.fields().size(),
                    "the tuple form of a record has one item for each field of the record");
            final List<Object> fieldValues = new ArrayList<>(items.size());
            for (int i = 0; i < items.size(); i++) {
                fieldValues.add(decode(recordType.fields().get(i).type(), items.get(i), program));
            }
            return MessageValues.record(program.typeRepository(), program.cascadesRecordType(recordType),
                    fieldValues);
        }
        if (type instanceof IUnionType unionType) {
            final List<?> items = items(element);
            Preconditions.checkArgument(items.size() == 2,
                    "the tuple form of a union value has its tag and its member value");
            final long tag = ((Number)Objects.requireNonNull(items.get(0))).longValue();
            return new UnionValue(tag, decode(memberType(unionType, tag, program), items.get(1), program));
        }
        if (type instanceof ITagType) {
            return new TagToken(((Number)element).longValue());
        }
        if (type instanceof ITagsType) {
            return new TagsToken(items(element)
                    .stream()
                    .map(tag -> ((Number)Objects.requireNonNull(tag)).longValue())
                    .collect(ImmutableSet.toImmutableSet()));
        }
        throw new IllegalArgumentException("only a value of a type with a tuple form has a tuple form");
    }

    /**
     * Returns the items of a nested tuple, which a tuple decoded from bytes gives as a list.
     */
    @Nonnull
    private static List<?> items(@Nonnull final Object element) {
        return element instanceof Tuple tuple ? tuple.getItems() : (List<?>)element;
    }
}
