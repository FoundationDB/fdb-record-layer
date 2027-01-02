/*
 * IGenericType.java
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

package com.apple.foundationdb.record.ir.fragments;

import com.apple.foundationdb.annotation.API;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A type parameter of a generic function, e.g. {@code T} in {@code func id<T>(x: T) -> T}, or of a generic type alias,
 * e.g. {@code T} in {@code typealias pair<T> = record<first: T, second: T>}. The type it stands for is known only where
 * the function or the alias is used. Only a scope that declares the type parameter gives the name a meaning. Equality
 * compares the name, the nullability, and whether the type parameter is a pack, so the type parameters {@code T} of
 * two different functions are equal.
 *
 * <p>A parameter pack, {@code each F}, stands for the fields of a record that is not nullable. It occurs only as the
 * type of a field of a record type without a name and a field number, which stands for the fields of the pack there:
 * {@code record<repeat each F>} is an {@link IRecordType} with one such field. Its type argument is the record of its
 * fields, see {@link #substitute}.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IGenericType implements IType {
    @Nonnull
    private static final String NULLABLE_TWICE = "a type argument cannot be nullable where its type parameter occurs "
            + "as T? in the types of the function, since that type would be nullable twice";

    @Nonnull
    private final String name;
    private final boolean isNullable;
    private final boolean isPack;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a type parameter.
     *
     * @param name the name of the type parameter
     * @param isNullable whether values of this type can be null
     */
    public IGenericType(@Nonnull final String name, final boolean isNullable) {
        this(name, isNullable, false);
    }

    /**
     * Creates a type parameter or a parameter pack.
     *
     * @param name the name of the type parameter
     * @param isNullable whether values of this type can be null; a pack is never nullable
     * @param isPack whether the type parameter is a parameter pack, {@code each F}
     */
    public IGenericType(@Nonnull final String name, final boolean isNullable, final boolean isPack) {
        this.name = Objects.requireNonNull(name);
        this.isNullable = isNullable;
        this.isPack = isPack;
        ParserHelpers.checkWritableName(name);
        Preconditions.checkArgument(!isPack || !isNullable, "a parameter pack is not nullable");
    }

    /**
     * Returns the field type of a record type that stands for the fields of a pack, {@code repeat each F}.
     *
     * @param name the name of the pack
     * @return the type parameter of the pack
     */
    @Nonnull
    public static IGenericType pack(@Nonnull final String name) {
        return new IGenericType(name, false, true);
    }

    /**
     * Returns the name of the pack whose fields a record type consists of, if its only field stands for the fields of
     * a pack, as in {@code record<repeat each F>}. Such a record binds the pack, see
     * {@link #substitute}.
     *
     * @param type a type
     * @return the name of the pack, or empty if the type is not such a record
     */
    @Nonnull
    public static Optional<String> packOf(@Nonnull final IType type) {
        if (type instanceof IRecordType recordType && recordType.fields().size() == 1
                && recordType.fields().get(0).type() instanceof IGenericType genericType && genericType.isPack()) {
            return Optional.of(genericType.name());
        }
        return Optional.empty();
    }

    /**
     * Returns whether a record type has a field that stands for the fields of a pack.
     *
     * @param recordType a record type
     * @return whether a field of it is a pack expansion
     */
    public static boolean hasPack(@Nonnull final IRecordType recordType) {
        return recordType.fields()
                .stream()
                .anyMatch(field -> field.type() instanceof IGenericType genericType && genericType.isPack());
    }

    /**
     * {@return the name of the type parameter}
     */
    @Nonnull
    public String name() {
        return name;
    }

    @Override
    public boolean isNullable() {
        return isNullable;
    }

    /**
     * {@return whether the type parameter is a parameter pack, {@code each F}}
     */
    public boolean isPack() {
        return isPack;
    }

    @Nonnull
    @Override
    public IGenericType withNullability(final boolean isNullable) {
        Preconditions.checkArgument(!isPack || !isNullable, "a parameter pack is not nullable");
        return new IGenericType(name, isNullable, isPack);
    }

    @Override
    public boolean isSubtypeOf(@Nonnull final IType other) {
        return other instanceof IGenericType that && name.equals(that.name) && (!isNullable || that.isNullable);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IGenericType that && hashCode() == that.hashCode()
                && name.equals(that.name) && isNullable == that.isNullable && isPack == that.isPack;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // a type parameter that is not a pack keeps the hash code that it had before packs
        return isPack ? Objects.hash("parameter pack", name) : Objects.hash("generic type", name, isNullable);
    }

    @Nonnull
    @Override
    public String toString() {
        return isPack
                ? "repeat each " + ParserHelpers.writeName(name)
                : ParserHelpers.writeName(name) + ParserHelpers.nullableSuffix(isNullable);
    }

    /**
     * Checks that type arguments make none of the given types nullable twice. A type parameter that occurs as
     * {@code T?} in the types cannot have a nullable type argument: for {@code func foo<T>(x: T?, y: T)}, the type
     * argument {@code int?} would make the type of {@code x} an {@code int?} made nullable, as {@code (int?)?} would
     * be. This is the rule of a type alias, which cannot take a {@code ?} if its type is nullable already. A type
     * parameter that occurs without the {@code ?}, also within a nullable type as in {@code [T]?}, can have a nullable
     * type argument. A reference to a generic function, the key of a variant, and the type arguments that a reference
     * writes are checked in this way.
     *
     * @param typeParameters the type parameters
     * @param typeArguments the type arguments, one for each type parameter, in the same order
     * @param types the types in terms of the type parameters, such as the type of a generic function
     * @throws IllegalArgumentException if a type parameter that occurs as {@code T?} has a nullable type argument
     */
    public static void checkNotNullableTwice(@Nonnull final List<IGenericType> typeParameters,
                                             @Nonnull final List<IType> typeArguments,
                                             @Nonnull final List<IType> types) {
        checkNotNullableTwice(typeParameters, typeArguments, types, NULLABLE_TWICE);
    }

    /**
     * Checks that type arguments make none of the given types nullable twice, as
     * {@link #checkNotNullableTwice(List, List, List)} does, with a message of the caller. A generic type alias uses it
     * for the type that it stands for.
     *
     * @param typeParameters the type parameters
     * @param typeArguments the type arguments, one for each type parameter, in the same order
     * @param types the types in terms of the type parameters
     * @param message the message of the exception
     * @throws IllegalArgumentException if a type parameter that occurs as {@code T?} has a nullable type argument
     */
    public static void checkNotNullableTwice(@Nonnull final List<IGenericType> typeParameters,
                                             @Nonnull final List<IType> typeArguments,
                                             @Nonnull final List<IType> types, @Nonnull final String message) {
        final ImmutableSet.Builder<String> nullableArguments = ImmutableSet.builder();
        // the callers check that there is one type argument for each type parameter
        for (int i = 0; i < Math.min(typeParameters.size(), typeArguments.size()); i++) {
            if (typeArguments.get(i).isNullable()) {
                nullableArguments.add(typeParameters.get(i).name());
            }
        }
        final ImmutableSet<String> names = nullableArguments.build();
        Preconditions.checkArgument(names.isEmpty() || types.stream().noneMatch(type -> occursAsNullable(type, names)),
                message);
    }

    /**
     * Returns a type with type arguments in place of type parameters. A type parameter that occurs as {@code T?}
     * becomes the nullable type of its argument, so the caller checks first that such an argument is not nullable, see
     * {@link #checkNotNullableTwice}. A type parameter without an argument stays as it is. A part of the type that
     * contains no type parameter of the arguments stays the same object, so a rewriting can tell that nothing changed.
     * The type argument of a pack is the record of its fields: a record field that stands for the fields of the pack
     * becomes these fields, so {@code record<id: int, repeat each F>} with {@code F := record<a: int, b: string>} becomes
     * {@code record<id: int, a: int, b: string>}. The caller checks that the fields of the result have distinct names and
     * numbers, see {@link IRecordType}.
     *
     * @param arguments the type argument of each type parameter, by the name of the type parameter
     * @param type the type, in terms of the type parameters
     * @return the type with the type arguments, or the type itself if it has no type parameter of the arguments
     */
    @Nonnull
    public static IType substitute(@Nonnull final Map<String, IType> arguments, @Nonnull final IType type) {
        if (arguments.isEmpty()) {
            return type;
        }
        if (type instanceof IGenericType genericType) {
            final IType argument = arguments.get(genericType.name());
            if (argument == null) {
                return type;
            }
            return genericType.isNullable() ? argument.withNullability(true) : argument;
        }
        if (type instanceof IArrayType arrayType) {
            final IType elementType = substitute(arguments, arrayType.elementType());
            return elementType == arrayType.elementType() ? type : new IArrayType(arrayType.isNullable(), elementType);
        }
        if (type instanceof IRecordType recordType) {
            final ImmutableList.Builder<IRecordType.Field> builder = ImmutableList.builder();
            boolean isExpanded = false;
            for (final IRecordType.Field field : recordType.fields()) {
                if (field.type() instanceof IGenericType genericType && genericType.isPack()
                        && arguments.get(genericType.name()) instanceof IRecordType packArgument) {
                    // the fields of a pack are the fields of the record that is its type argument
                    builder.addAll(packArgument.fields());
                    isExpanded = true;
                } else {
                    final IType fieldType = substitute(arguments, field.type());
                    builder.add(fieldType == field.type()
                            ? field
                            : new IRecordType.Field(fieldType, field.name(), field.number()));
                }
            }
            final ImmutableList<IRecordType.Field> fields = builder.build();
            if (isExpanded) {
                checkDistinctNumbers(fields);
            }
            return sameObjects(fields, recordType.fields()) ? type : new IRecordType(recordType.isNullable(), fields);
        }
        if (type instanceof IFunctionType functionType) {
            final ImmutableList<IType> parameterTypes = functionType.parameterTypes()
                    .stream()
                    .map(parameterType -> substitute(arguments, parameterType))
                    .collect(ImmutableList.toImmutableList());
            final IType resultType = substitute(arguments, functionType.resultType());
            return sameObjects(parameterTypes, functionType.parameterTypes()) && resultType == functionType.resultType()
                    ? type
                    : new IFunctionType(functionType.isNullable(), parameterTypes, resultType);
        }
        if (type instanceof IStreamType streamType) {
            final IType elementType = substitute(arguments, streamType.elementType());
            return elementType == streamType.elementType() ? type : new IStreamType(elementType);
        }
        if (type instanceof IMetaType metaType) {
            final IType typeArgument = substitute(arguments, metaType.type());
            return typeArgument == metaType.type() ? type : new IMetaType(typeArgument);
        }
        if (type instanceof IUnionType unionType) {
            return unionType.withMemberTypes(memberType -> substitute(arguments, memberType));
        }
        if (type instanceof ITagType tagType) {
            final IType union = substitute(arguments, tagType.union());
            final IType member = substitute(arguments, tagType.member());
            return union == tagType.union() && member == tagType.member() ? type : new ITagType(union, member);
        }
        if (type instanceof ITagsType tagsType) {
            final IType union = substitute(arguments, tagsType.union());
            final IType subUnion = substitute(arguments, tagsType.subUnion());
            final boolean isSame = union == tagsType.union() && subUnion == tagsType.subUnion();
            return isSame ? type : new ITagsType(union, subUnion);
        }
        // a primitive type, a vector type, an enum type, and an extern type have no type parameters
        return type;
    }

    /**
     * Checks that the fields of a record that expands packs have distinct field numbers. The record type itself checks
     * that they have distinct names.
     *
     * @param fields the fields of the record
     * @throws IllegalArgumentException if two fields have the same field number
     */
    public static void checkDistinctNumbers(@Nonnull final List<IRecordType.Field> fields) {
        final List<Integer> numbers = fields.stream()
                .map(IRecordType.Field::number)
                .flatMap(Optional::stream)
                .collect(ImmutableList.toImmutableList());
        Preconditions.checkArgument(numbers.stream().distinct().count() == numbers.size(),
                "the fields of a record must have distinct field numbers");
    }

    /**
     * Returns whether a type parameter occurs in a type, with or without the {@code ?}, also in one of its parts, such
     * as the element type of an array or a parameter type of a function type.
     *
     * @param name the name of the type parameter
     * @param type the type
     * @return {@code true} if the type parameter occurs in the type
     */
    public static boolean occursIn(@Nonnull final String name, @Nonnull final IType type) {
        if (type instanceof IGenericType typeParameter) {
            return typeParameter.name().equals(name);
        }
        if (type instanceof IArrayType arrayType) {
            return occursIn(name, arrayType.elementType());
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().anyMatch(field -> occursIn(name, field.type()));
        }
        if (type instanceof IFunctionType functionType) {
            return functionType.parameterTypes().stream().anyMatch(parameterType -> occursIn(name, parameterType))
                    || occursIn(name, functionType.resultType());
        }
        if (type instanceof IStreamType streamType) {
            return occursIn(name, streamType.elementType());
        }
        if (type instanceof IMetaType metaType) {
            return occursIn(name, metaType.type());
        }
        if (type instanceof IUnionType || type instanceof ITagType || type instanceof ITagsType) {
            return parts(type).stream().anyMatch(part -> occursIn(name, part));
        }
        // a primitive, an enum, an extern, or a vector type, which contains no type parameter
        return false;
    }

    /**
     * Returns whether a type contains a type parameter, with or without the {@code ?}, also in one of its parts.
     *
     * @param type the type
     * @return {@code true} if the type contains a type parameter
     */
    public static boolean hasTypeParameter(@Nonnull final IType type) {
        if (type instanceof IGenericType) {
            return true;
        }
        if (type instanceof IArrayType arrayType) {
            return hasTypeParameter(arrayType.elementType());
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().anyMatch(field -> hasTypeParameter(field.type()));
        }
        if (type instanceof IFunctionType functionType) {
            return functionType.parameterTypes().stream().anyMatch(IGenericType::hasTypeParameter)
                    || hasTypeParameter(functionType.resultType());
        }
        if (type instanceof IStreamType streamType) {
            return hasTypeParameter(streamType.elementType());
        }
        if (type instanceof IMetaType metaType) {
            return hasTypeParameter(metaType.type());
        }
        if (type instanceof IUnionType || type instanceof ITagType || type instanceof ITagsType) {
            return parts(type).stream().anyMatch(IGenericType::hasTypeParameter);
        }
        return false;
    }

    /**
     * Returns the types that a union type or a token type consists of: the member types of a union, and the two types
     * of a token type.
     *
     * @param type a union type, a {@code tag} type, or a {@code tags} type
     * @return its parts
     */
    @Nonnull
    public static List<IType> parts(@Nonnull final IType type) {
        if (type instanceof IUnionType unionType) {
            return ImmutableList.copyOf(unionType.memberTypes());
        }
        if (type instanceof ITagType tagType) {
            return ImmutableList.of(tagType.union(), tagType.member());
        }
        if (type instanceof ITagsType tagsType) {
            return ImmutableList.of(tagsType.union(), tagsType.subUnion());
        }
        return ImmutableList.of();
    }

    /**
     * Returns whether two lists hold the same objects in the same order.
     */
    private static boolean sameObjects(@Nonnull final List<?> some, @Nonnull final List<?> others) {
        if (some.size() != others.size()) {
            return false;
        }
        for (int i = 0; i < some.size(); i++) {
            if (some.get(i) != others.get(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns whether one of the named type parameters occurs as {@code T?} in a type, also in one of its parts, such
     * as the element type of an array or a parameter type of a function type.
     */
    private static boolean occursAsNullable(@Nonnull final IType type, @Nonnull final ImmutableSet<String> names) {
        if (type instanceof IGenericType typeParameter) {
            return typeParameter.isNullable() && names.contains(typeParameter.name());
        }
        if (type instanceof IArrayType arrayType) {
            return occursAsNullable(arrayType.elementType(), names);
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().anyMatch(field -> occursAsNullable(field.type(), names));
        }
        if (type instanceof IFunctionType functionType) {
            return functionType.parameterTypes()
                    .stream()
                    .anyMatch(parameterType -> occursAsNullable(parameterType, names))
                    || occursAsNullable(functionType.resultType(), names);
        }
        if (type instanceof IStreamType streamType) {
            return occursAsNullable(streamType.elementType(), names);
        }
        if (type instanceof IMetaType metaType) {
            return occursAsNullable(metaType.type(), names);
        }
        if (type instanceof IUnionType || type instanceof ITagType || type instanceof ITagsType) {
            return parts(type).stream().anyMatch(part -> occursAsNullable(part, names));
        }
        // a primitive, an enum, an extern, or a vector type, which contains no type parameter
        return false;
    }
}
