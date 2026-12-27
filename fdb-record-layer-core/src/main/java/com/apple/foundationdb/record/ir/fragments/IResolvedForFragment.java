/*
 * IResolvedForFragment.java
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
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A for loop as resolution creates it, see {@link IForFragment}: the array and the resolved body, without the name of
 * the loop variable. Each run of the body gets the element in slot 0 of its environment, see
 * {@link com.apple.foundationdb.record.ir.resolution.SlotLayout}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedForFragment implements IControlFlowFragment {
    @Nonnull
    private final IExpressionFragment sequence;
    @Nonnull
    private final IResolvedBlockFragment body;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved for loop.
     *
     * @param sequence the array whose elements the loop variable takes, which must be of an array type that is not
     *        nullable
     * @param body the resolved block that runs for each element
     */
    public IResolvedForFragment(@Nonnull final IExpressionFragment sequence,
                                @Nonnull final IResolvedBlockFragment body) {
        this.sequence = Objects.requireNonNull(sequence);
        this.body = Objects.requireNonNull(body);
        Statements.checkFor(sequence, body);
    }

    /**
     * Returns the type of the loop variable, the element type of the array.
     *
     * @return the type of the loop variable
     */
    @Nonnull
    public IType variableType() {
        // the constructor checks that the sequence is an array
        return ((IArrayType)sequence.type()).elementType();
    }

    /**
     * {@return the array whose elements the loop variable takes}
     */
    @Nonnull
    public IExpressionFragment sequence() {
        return sequence;
    }

    /**
     * {@return the resolved block that runs for each element}
     */
    @Nonnull
    public IResolvedBlockFragment body() {
        return body;
    }

    @Nonnull
    @Override
    public List<IBlockFragment> blocks() {
        return ImmutableList.of(body);
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitResolvedFor(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedForFragment that && hashCode() == that.hashCode()
                && sequence.equals(that.sequence) && body.equals(that.body);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("resolved for", sequence, body);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedForFragment[sequence=" + sequence + ", body=" + body + "]";
    }
}
