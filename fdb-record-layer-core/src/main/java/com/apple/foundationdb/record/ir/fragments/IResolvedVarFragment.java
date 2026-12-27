/*
 * IResolvedVarFragment.java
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
 * A var as resolution creates it, see {@link IVarFragment}: the type and the initial value of the variable, without
 * the name. The variable has the next slot of its block, as the variable of a {@code let} has. A continuation holds the
 * value of the variable in the tuple form of its type, so the type is part of the fragment.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedVarFragment implements IStatementFragment {
    @Nonnull
    private final IType type;
    @Nonnull
    private final IExpressionFragment expression;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved var.
     *
     * @param type the type of the variable, which cannot be {@code void}
     * @param expression the initial value of the variable, of a subtype of the type of the variable
     */
    public IResolvedVarFragment(@Nonnull final IType type, @Nonnull final IExpressionFragment expression) {
        this.type = Objects.requireNonNull(type);
        this.expression = Objects.requireNonNull(expression);
        Preconditions.checkArgument(!type.isVoid(), "void is only a result type");
        Preconditions.checkArgument(IVarFragment.isVarType(type), IVarFragment.VAR_TYPE);
        Preconditions.checkArgument(expression.type().isSubtypeOf(type),
                "the type of the initial value of a var must be a subtype of the type of its variable");
    }

    /**
     * {@return the type of the variable}
     */
    @Nonnull
    public IType type() {
        return type;
    }

    /**
     * {@return the initial value of the variable}
     */
    @Nonnull
    public IExpressionFragment expression() {
        return expression;
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitResolvedVar(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedVarFragment that && hashCode() == that.hashCode()
                && type.equals(that.type) && expression.equals(that.expression);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("resolved var", type, expression);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedVarFragment[type=" + type + ", expression=" + expression + "]";
    }
}
