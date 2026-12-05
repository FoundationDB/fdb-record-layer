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
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A type parameter of a generic function, e.g. {@code T} in {@code func id<T>(x: T) -> T}. The type it stands for is
 * known only where the function is used. Only a scope that declares the type parameter gives the name a meaning.
 * Equality compares the name and the nullability, so the type parameters {@code T} of two different functions are
 * equal.
 */
@API(API.Status.EXPERIMENTAL)
public final class IGenericType implements IType {
    @Nonnull
    private static final String NULLABLE_TWICE = "a type argument cannot be nullable where its type parameter occurs "
            + "as T? in the types of the function, since that type would be nullable twice";

    @Nonnull
    private final String name;
    private final boolean isNullable;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a type parameter.
     *
     * @param name the name of the type parameter
     * @param isNullable whether values of this type can be null
     */
    public IGenericType(@Nonnull final String name, final boolean isNullable) {
        this.name = Objects.requireNonNull(name);
        this.isNullable = isNullable;
        ParserHelpers.checkWritableName(name);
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

    @Nonnull
    @Override
    public IGenericType withNullability(final boolean isNullable) {
        return new IGenericType(name, isNullable);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IGenericType that && name.equals(that.name) && isNullable == that.isNullable;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("generic type", name, isNullable);
    }

    @Nonnull
    @Override
    public String toString() {
        return ParserHelpers.writeName(name) + ParserHelpers.nullableSuffix(isNullable);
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
        final ImmutableSet.Builder<String> nullableArguments = ImmutableSet.builder();
        // the callers check that there is one type argument for each type parameter
        for (int i = 0; i < Math.min(typeParameters.size(), typeArguments.size()); i++) {
            if (typeArguments.get(i).isNullable()) {
                nullableArguments.add(typeParameters.get(i).name());
            }
        }
        final ImmutableSet<String> names = nullableArguments.build();
        Preconditions.checkArgument(names.isEmpty() || types.stream().noneMatch(type -> occursAsNullable(type, names)),
                NULLABLE_TWICE);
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
        // a primitive, an enum, an extern, or a vector type, which contains no type parameter
        return false;
    }
}
