/*
 * ITagConstructorFragment.java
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
import javax.annotation.Nullable;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A token for one member of a union: {@code #tag<U>(.X)} for the member with the tag {@code .X} of a tagged union, and
 * {@code #tag<U, T>()} for the member type {@code T} of a regular union, whose tags are its member types. The type of
 * the token is {@code tag<U, T>}, where {@code T} is the member type of the tag. A function that takes the token learns
 * the union and the member type from its type, and the tag from its value at run time.
 */
@API(API.Status.EXPERIMENTAL)
public final class ITagConstructorFragment implements IExpressionFragment {
    @Nonnull
    private final ITagType type;
    @Nullable
    private final IEnumType.Value tag;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a token for one member of a union.
     *
     * @param type the type of the token, whose union is a union type
     * @param tag the tag of the member in a tagged union, whose member type is the member type of the token type, or
     *        {@code null} in a regular union, where the member type of the token type is the tag
     */
    public ITagConstructorFragment(@Nonnull final ITagType type, @Nullable final IEnumType.Value tag) {
        this.type = Objects.requireNonNull(type);
        this.tag = tag;
        Preconditions.checkArgument(type.union() instanceof IUnionType, "the union of a token is a union type");
        final IUnionType union = (IUnionType)type.union();
        if (union.isRegular()) {
            Preconditions.checkArgument(tag == null && union.memberTypes().contains(type.member()),
                    "a token of a regular union names one of its member types, and no tag");
        } else {
            Preconditions.checkArgument(tag != null && union.memberType(tag).filter(type.member()::equals).isPresent(),
                    "a token of a tagged union names one of its tags, with the member type of that tag");
        }
    }

    /**
     * {@return the tag in a tagged union, or empty in a regular union, where the member type is the tag}
     */
    @Nonnull
    public Optional<IEnumType.Value> tag() {
        return Optional.ofNullable(tag);
    }

    @Nonnull
    @Override
    public ITagType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitTagConstructor(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof ITagConstructorFragment that && hashCode() == that.hashCode()
                && type.equals(that.type) && Objects.equals(tag, that.tag);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("tag constructor", type, tag);
    }

    @Nonnull
    @Override
    public String toString() {
        return "ITagConstructorFragment[type=" + type + ", tag=" + tag + "]";
    }
}
