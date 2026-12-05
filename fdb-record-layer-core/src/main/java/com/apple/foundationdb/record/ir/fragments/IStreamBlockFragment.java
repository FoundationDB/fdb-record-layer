/*
 * IStreamBlockFragment.java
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

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A stream block, {@code stream { yield 1; yield 2 }}: an expression whose value is a stream, and whose type is the
 * stream type of its element type, {@code stream<int>}. The elements of the stream are the values that the yields of
 * its block add, in order. The block runs as the stream is consumed, from one yield to the next, so every yield is a
 * point at which the block stops until the next element is asked for; the code around the stream block runs when the
 * stream block is reached. A stream block is how FRL-IR constructs a stream, so the resumable part of a computation is
 * always the block of a stream block. The block has no value: a single expression in it is a statement. It cannot
 * return either, since a yield break ends it, as in C#.
 *
 * <p>After resolution, a stream block also has its captures, as a closure has them, see
 * {@link IClosureFragment#captures()}: one reference for each variable that its block uses and that an enclosing
 * body declares, in the order of the first use in the block. The interpreter copies the captured values when it
 * creates the value of the stream block, and each consume of the stream runs the block with these values.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IStreamBlockFragment implements IExpressionFragment {
    @Nonnull
    private final IType elementType;
    @Nonnull
    private final IBlockFragment body;
    @Nullable
    private final ImmutableList<IResolvedReferenceFragment> captures;
    @Nonnull
    private final IStreamType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a stream block without captures, as checking makes it.
     *
     * @param elementType the element type of the stream, which cannot be {@code void}
     * @param body the block that produces the elements, see {@link IBlockFragment#yields()}; every value it yields
     *        must be of the element type, and it cannot return
     */
    public IStreamBlockFragment(@Nonnull final IType elementType, @Nonnull final IBlockFragment body) {
        this(elementType, body, null);
    }

    /**
     * Creates a stream block.
     *
     * @param elementType the element type of the stream, which cannot be {@code void}
     * @param body the block that produces the elements, see {@link IBlockFragment#yields()}; every value it yields
     *        must be of the element type, and it cannot return
     * @param captures the captures that resolution gives the stream block, see {@link #captures()}, or {@code null}
     *        before resolution; their names are distinct
     */
    public IStreamBlockFragment(@Nonnull final IType elementType, @Nonnull final IBlockFragment body,
                                @Nullable final List<IResolvedReferenceFragment> captures) {
        this.elementType = Objects.requireNonNull(elementType);
        this.body = Objects.requireNonNull(body);
        this.captures = captures == null ? null : ImmutableList.copyOf(captures);
        this.type = new IStreamType(elementType);
        Preconditions.checkArgument(body.yields()
                        .stream()
                        .allMatch(yielded -> yielded.value().type().equals(elementType)),
                "a stream block must yield values of its element type");
        Preconditions.checkArgument(body.returns().isEmpty(), "a stream block cannot return; a yield break ends it");
        Preconditions.checkArgument(body.continues().isEmpty(), "a continue must be in the value case of a consume");
        Preconditions.checkArgument(this.captures == null || this.captures.stream()
                        .map(IResolvedReferenceFragment::name)
                        .distinct()
                        .count() == this.captures.size(),
                "the captures of a stream block must have distinct names");
    }

    /**
     * {@return the element type of the stream}
     */
    @Nonnull
    public IType elementType() {
        return elementType;
    }

    /**
     * {@return the block that produces the elements of the stream}
     */
    @Nonnull
    public IBlockFragment body() {
        return body;
    }

    /**
     * Returns the captures of the stream block. Each capture is a reference that is resolved where the stream block
     * is, and the captures are in the order of their first use in the block.
     *
     * @return the captures that resolution gives the stream block, or empty before resolution
     */
    @Nonnull
    public Optional<List<IResolvedReferenceFragment>> captures() {
        return Optional.ofNullable(captures);
    }

    /**
     * Returns the type of the stream block, the stream type of its element type.
     *
     * @return the type of the stream block
     */
    @Nonnull
    @Override
    public IStreamType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitStreamBlock(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IStreamBlockFragment that && elementType.equals(that.elementType)
                && body.equals(that.body) && Objects.equals(captures, that.captures);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // the captures are a part only once resolution sets them, so the hash code of a checked stream block does not
        // depend on them
        return captures == null
                ? Objects.hash("stream", elementType, body)
                : Objects.hash("stream", elementType, body, captures);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IStreamBlockFragment[elementType=" + elementType + ", body=" + body
                + (captures == null ? "" : ", captures=" + captures) + "]";
    }
}
