/*
 * IUnionConstructorFragment.java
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
 * A union value of a member value and a tag: {@code #union<U>(.X, v)} for the tag {@code .X} of a tagged union, and
 * {@code #union<U, T>(v)} for the member type {@code T} of a regular union. The fragment holds the tag as a token, see
 * {@link ITagConstructorFragment}. The value is of the member type of the tag or of a subtype of it. The type of the
 * fragment is the union, which is not nullable.
 */
@API(API.Status.EXPERIMENTAL)
public final class IUnionConstructorFragment implements IExpressionFragment {
    @Nonnull
    private final IExpressionFragment token;
    @Nonnull
    private final IExpressionFragment value;
    @Nonnull
    private final IUnionType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a union value.
     *
     * @param token the token of the tag, of a type {@code tag<U, T>} whose union is a union type
     * @param value the member value, of the type {@code T} or of a subtype of it
     */
    public IUnionConstructorFragment(@Nonnull final IExpressionFragment token,
                                     @Nonnull final IExpressionFragment value) {
        this.token = Objects.requireNonNull(token);
        this.value = Objects.requireNonNull(value);
        Preconditions.checkArgument(token.type() instanceof ITagType tagType && tagType.union() instanceof IUnionType,
                "the tag of a union value is a token for one member of a union");
        final ITagType tagType = (ITagType)token.type();
        Preconditions.checkArgument(value.type().isSubtypeOf(tagType.member()),
                "the value of a union value is of the member type of its tag or of a subtype of it");
        this.type = ((IUnionType)tagType.union()).withNullability(false);
    }

    /**
     * {@return the token of the tag}
     */
    @Nonnull
    public IExpressionFragment token() {
        return token;
    }

    /**
     * {@return the member value}
     */
    @Nonnull
    public IExpressionFragment value() {
        return value;
    }

    @Nonnull
    @Override
    public IUnionType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitUnionConstructor(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IUnionConstructorFragment that && hashCode() == that.hashCode()
                && token.equals(that.token) && value.equals(that.value);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("union constructor", token, value);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IUnionConstructorFragment[token=" + token + ", value=" + value + "]";
    }
}
