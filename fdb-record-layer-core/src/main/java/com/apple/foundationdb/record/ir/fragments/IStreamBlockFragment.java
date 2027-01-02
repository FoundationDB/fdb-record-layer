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

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A stream block, {@code stream { yield 1; yield 2 }}: an expression whose value is a stream, and whose type is the
 * stream type of its element type, {@code stream<int>}. The elements of the stream are the values that the yields of
 * its block add, in order. The block runs as the stream is consumed, from one yield to the next, so every yield is a
 * point at which the block stops until the next element is asked for; the code around the stream block runs when the
 * stream block is reached. A stream block is how FRL-IR constructs a stream, so the resumable part of a computation is
 * always the block of a stream block. The block has no value: a single expression in it is a statement. It cannot
 * return either, since a yield break ends it, as in C#. Resolution replaces each stream block with an
 * {@link IResolvedStreamBlockFragment}, which also has the captures of the stream block.
 */
@API(API.Status.EXPERIMENTAL)
public final class IStreamBlockFragment implements IExpressionFragment {
    @Nonnull
    private final IType elementType;
    @Nonnull
    private final IBlockFragment body;
    @Nonnull
    private final IStreamType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a stream block.
     *
     * @param elementType the element type of the stream, which cannot be {@code void}
     * @param body the block that produces the elements, see {@link IBlockFragment#yields()}; every value it yields
     *        must be of the element type, and it cannot return
     */
    public IStreamBlockFragment(@Nonnull final IType elementType, @Nonnull final IBlockFragment body) {
        this.elementType = Objects.requireNonNull(elementType);
        this.body = Objects.requireNonNull(body);
        this.type = new IStreamType(elementType);
        Preconditions.checkArgument(body.yields()
                        .stream()
                        .allMatch(yielded -> yielded.value().type().isSubtypeOf(elementType)),
                "the type of each value that a stream block yields must be a subtype of its element type");
        Preconditions.checkArgument(body.returns().isEmpty(), "a stream block cannot return; a yield break ends it");
        Preconditions.checkArgument(body.continues().isEmpty(), "a continue must be in the value case of a consume");
        Statements.checkNoLoopControls(body.statements());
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
        return other instanceof IStreamBlockFragment that && hashCode() == that.hashCode()
                && elementType.equals(that.elementType) && body.equals(that.body);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("stream", elementType, body);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IStreamBlockFragment[elementType=" + elementType + ", body=" + body + "]";
    }
}
