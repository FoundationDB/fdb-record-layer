/*
 * IResolvedAssignmentFragment.java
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
 * An assignment as resolution creates it, see {@link IAssignmentFragment}: the expression of a {@code let}, without
 * the name of the variable. The variables of the {@code let}s of a block take the slots after the variables that the
 * construct of the block binds, in the order of the statements, see
 * {@link com.apple.foundationdb.record.ir.resolution.SlotLayout}. So the position of the {@code let} in its block gives
 * the slot of its value, and the interpreter puts the value into the next free slot.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedAssignmentFragment implements IStatementFragment {
    @Nonnull
    private final IExpressionFragment expression;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved assignment.
     *
     * @param expression the expression whose value the variable holds, which cannot be of type {@code void}
     */
    public IResolvedAssignmentFragment(@Nonnull final IExpressionFragment expression) {
        this.expression = Objects.requireNonNull(expression);
        Preconditions.checkArgument(!expression.type().isVoid(), "void is only a result type");
    }

    /**
     * {@return the expression whose value the variable holds; its type is the type of the variable}
     */
    @Nonnull
    public IExpressionFragment expression() {
        return expression;
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitResolvedAssignment(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedAssignmentFragment that && expression.equals(that.expression);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("resolved assignment", expression);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedAssignmentFragment[expression=" + expression + "]";
    }
}
