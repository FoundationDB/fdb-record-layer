/*
 * INarrowingFragment.java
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
 * The narrowing of a union value to a member, by a token: {@code u by m}, and the forms with literals that the checker
 * reads as such a token, {@code u by .X} for a tag of a tagged union and {@code u as T} for a member type of a regular
 * union. The value of the narrowing is the member value of {@code u} if {@code u} has the tag of the token, and null
 * if it has another tag or is null. So its type is nullable: {@code T?} for a token of type {@code tag<U, T>}. For a
 * token of several members, {@code tags<U, S>}, the value is a union value of the sub-union {@code S} with the same tag,
 * and its type is {@code S?}.
 *
 * <p>The value has the union of the token as its type, or the nullable version of it. The union can be a type parameter,
 * as in the body of a generic function that takes a token of type {@code tag<U, T>}: the type of the narrowing is then
 * {@code T?}, which needs no template instance of the function.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class INarrowingFragment implements IExpressionFragment {
    @Nonnull
    private final IExpressionFragment value;
    @Nonnull
    private final IExpressionFragment token;
    @Nonnull
    private final IType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a narrowing.
     *
     * @param value the union value, of the union of the token or of its nullable version
     * @param token the token, of a type {@code tag<U, T>} or {@code tags<U, S>}
     */
    public INarrowingFragment(@Nonnull final IExpressionFragment value, @Nonnull final IExpressionFragment token) {
        this.value = Objects.requireNonNull(value);
        this.token = Objects.requireNonNull(token);
        final IType tokenType = token.type();
        Preconditions.checkArgument(tokenType instanceof ITagType || tokenType instanceof ITagsType,
                "a narrowing needs a token of a union");
        final IType union = IGenericType.parts(tokenType).get(0);
        final IType member = IGenericType.parts(tokenType).get(1);
        Preconditions.checkArgument(value.type().withNullability(false).equals(union.withNullability(false)),
                "the value of a narrowing is of the union of its token");
        this.type = member.withNullability(true);
    }

    /**
     * {@return the union value}
     */
    @Nonnull
    public IExpressionFragment value() {
        return value;
    }

    /**
     * {@return the token of the member or of the members}
     */
    @Nonnull
    public IExpressionFragment token() {
        return token;
    }

    @Nonnull
    @Override
    public IType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitNarrowing(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof INarrowingFragment that && hashCode() == that.hashCode()
                && value.equals(that.value) && token.equals(that.token);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("narrowing", value, token);
    }

    @Nonnull
    @Override
    public String toString() {
        return "INarrowingFragment[value=" + value + ", token=" + token + "]";
    }
}
