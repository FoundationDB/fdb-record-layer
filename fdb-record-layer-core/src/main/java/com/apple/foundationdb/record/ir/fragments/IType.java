/*
 * IType.java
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

import javax.annotation.Nonnull;

/**
 * A type of FRL-IR. FRL-IR is strictly typed: there is no type promotion. Nullability gives the only subtypes. A value
 * of a type that is not nullable is also a value of the nullable version of the type, at every depth of arrays,
 * records, streams, and functions, see {@link #isSubtypeOf}. Nothing converts the value, because a value of a nullable
 * type is a value of the type or null. An {@link INullableFragment} states the nullable type of a value where no
 * context gives that type.
 *
 * <p>Types are immutable values. {@link Object#toString() toString()} renders a type in FRL-IR syntax, and parsing that
 * text yields an equal type, provided the type parameters ({@link IGenericType}) and the extern types
 * ({@link IExternType}) it mentions are in scope.</p>
 */
@API(API.Status.EXPERIMENTAL)
public sealed interface IType extends IFragment permits IPrimitiveType, IRecordType, IArrayType, IVectorType, IEnumType,
        IFunctionType, IStreamType, IMetaType, IGenericType, IExternType, IUnionType, ITagType, ITagsType {

    /**
     * Returns whether values of this type can be null.
     *
     * @return {@code true} if values of this type can be null
     */
    boolean isNullable();

    /**
     * Returns this type with the given nullability.
     *
     * @param isNullable whether values of the returned type can be null
     * @return a type that differs from this one at most in its nullability
     */
    @Nonnull
    IType withNullability(boolean isNullable);

    /**
     * Returns whether each value of this type is also a value of another type. This is true if the two types have the
     * same form, and if this type is nullable only where the other type is nullable. The rule applies at every depth:
     * an {@code int} is a subtype of an {@code int?}, and a {@code [int]} of a {@code [int?]}, but not the other way.
     * A fragment that expects a value of a type also accepts a value of a subtype. Nothing converts the value. The
     * form depends on the kind of the type:
     * <ul>
     *     <li>A primitive type, a vector type, an enum type, an extern type, and a type parameter: the same type,
     *     apart from the nullability. So a type parameter {@code T} is a subtype of {@code T?}.</li>
     *     <li>An array type and a stream type: the element type is a subtype of the other element type.</li>
     *     <li>A record type: the same number of fields, with the same names and numbers in the same order. Each field
     *     type is a subtype of the other field type.</li>
     *     <li>A function type: the same number of parameters. Each parameter type of the other function is a subtype
     *     of the parameter type of this function, and the result type is a subtype of the other result type. So a
     *     function of this type takes each argument that a function of the other type takes.</li>
     *     <li>A meta type: the same type, because a token names exactly one type.</li>
     *     <li>A tagged union: the same discriminator and the same tags, and each member type is a subtype of the other
     *     member type of the same tag. A regular union: the same member types, since a member type is its tag.</li>
     *     <li>A token type of a union, {@code tag<U, T>} or {@code tags<U, S>}: the same type.</li>
     * </ul>
     *
     * @param other the type that is expected
     * @return {@code true} if each value of this type is also a value of {@code other}
     */
    boolean isSubtypeOf(@Nonnull IType other);

    /**
     * Returns whether this type is {@code void}, the result type of a function or a closure that produces no value.
     * {@code void} is a type only in that place: the fragments reject it as the type of a parameter, a field, an
     * element, or a variable, and they reject {@code void?}.
     *
     * @return {@code true} if this type is {@code void}
     */
    default boolean isVoid() {
        return false;
    }
}
