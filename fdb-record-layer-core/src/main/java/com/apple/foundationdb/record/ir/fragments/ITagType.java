/*
 * ITagType.java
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

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * The type of a token for one member of a union, {@code tag<U, T>}: {@code U} is the union, and {@code T} is the member
 * type of the tag of the token. {@code #tag<storeRecord>(.Restaurant)} makes a token of the type
 * {@code tag<storeRecord, restaurantType>}. A function that takes a token learns from its type both the union and the
 * member type, as {@code typeFilter<U, T>(_ records: stream<U>, _ member: tag<U, T>) -> stream<T>} does. At run time,
 * the token holds the tag.
 *
 * <p>The two types can be type parameters of a generic function. If the union is a union type and the member type has
 * no type parameter, the member type must be the member type of a tag of the union. Two tags can have the same member
 * type, so the type of a token does not always tell its tag. A token type is never nullable, and it has no subtypes but
 * itself, as a meta type.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class ITagType implements IType {
    @Nonnull
    private final IType union;
    @Nonnull
    private final IType member;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates the type of a token for one member of a union.
     *
     * @param union the union, a union type or a type parameter
     * @param member the member type of the tag of the token
     */
    public ITagType(@Nonnull final IType union, @Nonnull final IType member) {
        this.union = Objects.requireNonNull(union);
        this.member = Objects.requireNonNull(member);
        Preconditions.checkArgument(union instanceof IUnionType || union instanceof IGenericType,
                "the first type of a token type is a union");
        if (union instanceof IUnionType unionType && !IGenericType.hasTypeParameter(member)) {
            Preconditions.checkArgument(unionType.memberTypes().contains(member),
                    "the second type of a token type is a member type of its union");
        }
    }

    /**
     * {@return the union}
     */
    @Nonnull
    public IType union() {
        return union;
    }

    /**
     * {@return the member type of the tag of the token}
     */
    @Nonnull
    public IType member() {
        return member;
    }

    @Override
    public boolean isNullable() {
        return false;
    }

    @Nonnull
    @Override
    public ITagType withNullability(final boolean isNullable) {
        Preconditions.checkArgument(!isNullable, "a token type cannot be nullable");
        return this;
    }

    @Override
    public boolean isSubtypeOf(@Nonnull final IType other) {
        return equals(other);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof ITagType that && hashCode() == that.hashCode()
                && union.equals(that.union) && member.equals(that.member);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("tag type", union, member);
    }

    @Nonnull
    @Override
    public String toString() {
        return "tag<" + union + ", " + member + ">";
    }
}
