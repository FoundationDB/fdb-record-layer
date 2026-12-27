/*
 * ITagsType.java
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
 * The type of a token for several members of a union, {@code tags<U, S>}: {@code U} is the union, and {@code S} is the
 * sub-union of the members of the tags of the token, with the discriminator of {@code U}.
 * {@code #tags<storeRecord>(.Restaurant, .Review)} makes a token of the type
 * {@code tags<storeRecord, union<storeType> { .Restaurant: restaurantType, .Review: reviewType }>}. At run time, the
 * token holds the tags.
 *
 * <p>The two types can be type parameters of a generic function. If both are union types, they are of the same kind,
 * with the same discriminator, and each member of the sub-union is a member of the union: the same tag with the same
 * member type, or for a regular union the same member type. A token type is never nullable, and it has no subtypes but
 * itself, as a meta type.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class ITagsType implements IType {
    @Nonnull
    private final IType union;
    @Nonnull
    private final IType subUnion;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates the type of a token for several members of a union.
     *
     * @param union the union, a union type or a type parameter
     * @param subUnion the sub-union of the members of the tags of the token, a union type or a type parameter
     */
    public ITagsType(@Nonnull final IType union, @Nonnull final IType subUnion) {
        this.union = Objects.requireNonNull(union);
        this.subUnion = Objects.requireNonNull(subUnion);
        Preconditions.checkArgument((union instanceof IUnionType || union instanceof IGenericType)
                        && (subUnion instanceof IUnionType || subUnion instanceof IGenericType),
                "the types of a token type for several members are unions");
        if (union instanceof IUnionType unionType && subUnion instanceof IUnionType sub) {
            Preconditions.checkArgument(!sub.isNullable() && isSubUnion(unionType, sub),
                    "the second type of a token type for several members is a sub-union of its first type");
        }
    }

    private static boolean isSubUnion(@Nonnull final IUnionType union, @Nonnull final IUnionType sub) {
        if (!union.discriminator().equals(sub.discriminator())) {
            return false;
        }
        if (union.isRegular()) {
            return union.memberTypes().containsAll(sub.memberTypes());
        }
        return sub.taggedMembers()
                .entrySet()
                .stream()
                .allMatch(entry -> union.memberType(entry.getKey()).filter(entry.getValue()::equals).isPresent());
    }

    /**
     * {@return the union}
     */
    @Nonnull
    public IType union() {
        return union;
    }

    /**
     * {@return the sub-union of the members of the tags of the token}
     */
    @Nonnull
    public IType subUnion() {
        return subUnion;
    }

    @Override
    public boolean isNullable() {
        return false;
    }

    @Nonnull
    @Override
    public ITagsType withNullability(final boolean isNullable) {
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
        return other instanceof ITagsType that && hashCode() == that.hashCode()
                && union.equals(that.union) && subUnion.equals(that.subUnion);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("tags type", union, subUnion);
    }

    @Nonnull
    @Override
    public String toString() {
        return "tags<" + union + ", " + subUnion + ">";
    }
}
