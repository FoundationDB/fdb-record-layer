/*
 * ITagsConstructorFragment.java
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
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A token for several members of a union: {@code #tags<U>(.X, .Y)} for the members with these tags of a tagged union,
 * and {@code #tags<U, S>()} for the members of the sub-union {@code S} of a regular union. The type of the token is
 * {@code tags<U, S>}, where {@code S} is the sub-union of the members of the token.
 */
@API(API.Status.EXPERIMENTAL)
public final class ITagsConstructorFragment implements IExpressionFragment {
    @Nonnull
    private final ITagsType type;
    @Nonnull
    private final ImmutableList<IEnumType.Value> tags;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a token for several members of a union.
     *
     * @param type the type of the token, whose union and sub-union are union types
     * @param tags the tags of the members in a tagged union, distinct, which are the tags of the sub-union; empty in a
     *        regular union, where the member types of the sub-union are the tags
     */
    public ITagsConstructorFragment(@Nonnull final ITagsType type, @Nonnull final List<IEnumType.Value> tags) {
        this.type = Objects.requireNonNull(type);
        this.tags = ImmutableList.copyOf(tags);
        Preconditions.checkArgument(type.union() instanceof IUnionType && type.subUnion() instanceof IUnionType,
                "the union and the sub-union of a token are union types");
        final IUnionType sub = (IUnionType)type.subUnion();
        if (sub.isRegular()) {
            Preconditions.checkArgument(this.tags.isEmpty(), "a token of a regular union names no tags");
        } else {
            Preconditions.checkArgument(!this.tags.isEmpty()
                            && this.tags.stream().distinct().count() == this.tags.size()
                            && sub.taggedMembers().keySet().equals(ImmutableSet.copyOf(this.tags)),
                    "a token of a tagged union names distinct tags, which are the tags of its sub-union");
        }
    }

    /**
     * {@return the tags in a tagged union, in the order of the token, and empty in a regular union}
     */
    @Nonnull
    public List<IEnumType.Value> tags() {
        return tags;
    }

    @Nonnull
    @Override
    public ITagsType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitTagsConstructor(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof ITagsConstructorFragment that && hashCode() == that.hashCode()
                && type.equals(that.type) && tags.equals(that.tags);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("tags constructor", type, tags);
    }

    @Nonnull
    @Override
    public String toString() {
        return "ITagsConstructorFragment[type=" + type + ", tags=" + tags + "]";
    }
}
