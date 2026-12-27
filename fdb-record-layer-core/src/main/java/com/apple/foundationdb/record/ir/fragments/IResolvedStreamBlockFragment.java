/*
 * IResolvedStreamBlockFragment.java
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
 * A stream block as resolution creates it, see {@link IStreamBlockFragment}: the element type, the resolved block,
 * and the captures of the stream block. The captures are as for a closure, see
 * {@link IResolvedClosureFragment#captures()}: one reference for each variable that the block uses and that an
 * enclosing body declares, in the order of the first use in the block. The interpreter copies the captured values when
 * it creates the value of the stream block, and each consume of the stream runs the block with these values.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedStreamBlockFragment implements IExpressionFragment {
    @Nonnull
    private final IType elementType;
    @Nonnull
    private final IResolvedBlockFragment body;
    @Nonnull
    private final ImmutableList<IResolvedReferenceFragment> captures;
    @Nonnull
    private final IStreamType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved stream block.
     *
     * @param elementType the element type of the stream, which cannot be {@code void}
     * @param body the resolved block that produces the elements, see {@link IBlockFragment#yields()}; every value it
     *        yields must be of the element type, and it cannot return
     * @param captures the captures, see {@link #captures()}; they are distinct, because a stream block captures each
     *        variable once
     */
    public IResolvedStreamBlockFragment(@Nonnull final IType elementType, @Nonnull final IResolvedBlockFragment body,
                                        @Nonnull final List<IResolvedReferenceFragment> captures) {
        this.elementType = Objects.requireNonNull(elementType);
        this.body = Objects.requireNonNull(body);
        this.captures = ImmutableList.copyOf(captures);
        this.type = new IStreamType(elementType);
        Preconditions.checkArgument(body.yields()
                        .stream()
                        .allMatch(yielded -> yielded.value().type().isSubtypeOf(elementType)),
                "the type of each value that a stream block yields must be a subtype of its element type");
        Preconditions.checkArgument(body.returns().isEmpty(), "a stream block cannot return; a yield break ends it");
        Preconditions.checkArgument(body.continues().isEmpty(), "a continue must be in the value case of a consume");
        Statements.checkNoLoopControls(body.statements());
        Preconditions.checkArgument(ImmutableSet.copyOf(this.captures).size() == this.captures.size(),
                "a stream block must capture each variable once");
    }

    /**
     * {@return the element type of the stream}
     */
    @Nonnull
    public IType elementType() {
        return elementType;
    }

    /**
     * {@return the resolved block that produces the elements of the stream}
     */
    @Nonnull
    public IResolvedBlockFragment body() {
        return body;
    }

    /**
     * Returns the captures of the stream block. Each capture is a reference that is resolved where the stream block
     * is, and the captures are in the order of their first use in the block.
     *
     * @return the captures
     */
    @Nonnull
    public List<IResolvedReferenceFragment> captures() {
        return captures;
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
        return visitor.visitResolvedStreamBlock(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedStreamBlockFragment that && hashCode() == that.hashCode()
                && elementType.equals(that.elementType) && body.equals(that.body) && captures.equals(that.captures);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("resolved stream", elementType, body, captures);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedStreamBlockFragment[elementType=" + elementType + ", body=" + body + ", captures=" + captures
                + "]";
    }
}
