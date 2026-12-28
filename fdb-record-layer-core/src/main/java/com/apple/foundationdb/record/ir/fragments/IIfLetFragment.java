/*
 * IIfLetFragment.java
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
 * An optional binding, {@code if let x = e { … } else { … }}, as in Swift: a statement that runs its then block if the
 * value of {@code e} is not null, with the variable {@code x} bound to that value, and its else block, if it has one,
 * otherwise. The value has a nullable type, and the variable has the same type without the nullability. So the then
 * block can use the value where a type that is not nullable is required, as a field access on a record is. The else
 * block does not see the variable. An {@code else if let} is an else block whose only statement is another optional
 * binding, as for an {@link IIfFragment}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IIfLetFragment implements IControlFlowFragment {
    @Nonnull
    private final String variable;
    @Nonnull
    private final IExpressionFragment value;
    @Nonnull
    private final IBlockFragment thenBlock;
    @Nullable
    private final IBlockFragment elseBlock;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates an optional binding.
     *
     * @param variable the name of the variable that is visible in the then block
     * @param value the value, which must be of a nullable type
     * @param thenBlock the block that runs if the value is not null
     * @param elseBlock the block that runs if the value is null, or {@code null} if there is none
     */
    public IIfLetFragment(@Nonnull final String variable, @Nonnull final IExpressionFragment value,
                          @Nonnull final IBlockFragment thenBlock, @Nullable final IBlockFragment elseBlock) {
        this.variable = Objects.requireNonNull(variable);
        this.value = Objects.requireNonNull(value);
        this.thenBlock = Objects.requireNonNull(thenBlock);
        this.elseBlock = elseBlock;
        Preconditions.checkArgument(value.type().isNullable(), "the value of an if let must be of a nullable type");
    }

    /**
     * {@return the name of the variable that is visible in the then block}
     */
    @Nonnull
    public String variable() {
        return variable;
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
     * {@return the block that runs if the value is not null}
     */
    @Nonnull
    public IBlockFragment thenBlock() {
        return thenBlock;
    }

    /**
     * {@return the block that runs if the value is null, or empty if there is none}
     */
    @Nonnull
    public Optional<IBlockFragment> elseBlock() {
        return Optional.ofNullable(elseBlock);
    }

    @Nonnull
    @Override
    public List<IBlockFragment> blocks() {
        return elseBlock == null ? ImmutableList.of(thenBlock) : ImmutableList.of(thenBlock, elseBlock);
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitIfLet(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IIfLetFragment that && hashCode() == that.hashCode()
                && variable.equals(that.variable) && value.equals(that.value)
                && thenBlock.equals(that.thenBlock) && Objects.equals(elseBlock, that.elseBlock);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("if let", variable, value, thenBlock, elseBlock);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IIfLetFragment[variable=" + variable + ", value=" + value + ", thenBlock=" + thenBlock
                + ", elseBlock=" + elseBlock + "]";
    }
}
