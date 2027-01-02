/*
 * IResolvedIfLetFragment.java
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
 * An optional binding as resolution creates it, see {@link IIfLetFragment}: the value and the resolved blocks, without
 * the name of the variable. If the value is not null, the run of the then block gets the value in slot 0 of its
 * environment, see {@link com.apple.foundationdb.record.ir.resolution.SlotLayout}. The else block binds nothing.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedIfLetFragment implements IControlFlowFragment {
    @Nonnull
    private final IExpressionFragment value;
    @Nonnull
    private final IResolvedBlockFragment thenBlock;
    @Nullable
    private final IResolvedBlockFragment elseBlock;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved optional binding.
     *
     * @param value the value, which must be of a nullable type
     * @param thenBlock the resolved block that runs if the value is not null
     * @param elseBlock the resolved block that runs if the value is null, or {@code null} if there is none
     */
    public IResolvedIfLetFragment(@Nonnull final IExpressionFragment value,
                                  @Nonnull final IResolvedBlockFragment thenBlock,
                                  @Nullable final IResolvedBlockFragment elseBlock) {
        this.value = Objects.requireNonNull(value);
        this.thenBlock = Objects.requireNonNull(thenBlock);
        this.elseBlock = elseBlock;
        Preconditions.checkArgument(value.type().isNullable(), "the value of an if let must be of a nullable type");
    }

    /**
     * {@return the value, which can be null}
     */
    @Nonnull
    public IExpressionFragment value() {
        return value;
    }

    /**
     * {@return the type of the variable: the type of the value without the nullability}
     */
    @Nonnull
    public IType variableType() {
        return value.type().withNullability(false);
    }

    /**
     * {@return the resolved block that runs if the value is not null}
     */
    @Nonnull
    public IResolvedBlockFragment thenBlock() {
        return thenBlock;
    }

    /**
     * {@return the resolved block that runs if the value is null, or empty if there is none}
     */
    @Nonnull
    public Optional<IResolvedBlockFragment> elseBlock() {
        return Optional.ofNullable(elseBlock);
    }

    @Nonnull
    @Override
    public List<IBlockFragment> blocks() {
        return elseBlock == null ? ImmutableList.of(thenBlock) : ImmutableList.of(thenBlock, elseBlock);
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitResolvedIfLet(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedIfLetFragment that && hashCode() == that.hashCode()
                && value.equals(that.value)
                && thenBlock.equals(that.thenBlock) && Objects.equals(elseBlock, that.elseBlock);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("resolved if let", value, thenBlock, elseBlock);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedIfLetFragment[value=" + value + ", thenBlock=" + thenBlock + ", elseBlock=" + elseBlock + "]";
    }
}
