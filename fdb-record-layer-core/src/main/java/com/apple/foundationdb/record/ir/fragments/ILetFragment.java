/*
 * ILetFragment.java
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
 * A let, {@code let x = f(1)}: a statement that names the value of an expression. The variable is immutable.
 * Its type is the type that the text states, as in {@code let x: int? = f(1)}, or else the type of the expression. The
 * type of the expression is a subtype of the type of the variable, see {@link IType#isSubtypeOf}. So the let
 * keeps the type of the variable: the expression can be of a type that is not nullable, and the variable still has the
 * nullable type, which a later {@code if let} on the variable needs. An expression of type {@code void} has no value to
 * name.
 */
@API(API.Status.EXPERIMENTAL)
public final class ILetFragment implements IStatementFragment {
    @Nonnull
    private final String name;
    @Nonnull
    private final IType type;
    @Nonnull
    private final IExpressionFragment expression;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a let whose variable has the type of its expression.
     *
     * @param name the name of the variable
     * @param expression the expression whose value the variable names, which cannot be of type {@code void}
     */
    public ILetFragment(@Nonnull final String name, @Nonnull final IExpressionFragment expression) {
        this(name, expression.type(), expression);
    }

    /**
     * Creates a let.
     *
     * @param name the name of the variable
     * @param type the type of the variable, which cannot be {@code void}
     * @param expression the expression whose value the variable names, of a subtype of the type of the variable
     */
    public ILetFragment(@Nonnull final String name, @Nonnull final IType type,
                        @Nonnull final IExpressionFragment expression) {
        this.name = Objects.requireNonNull(name);
        this.type = Objects.requireNonNull(type);
        this.expression = Objects.requireNonNull(expression);
        Preconditions.checkArgument(!type.isVoid(), "void is only a result type");
        Preconditions.checkArgument(expression.type().isSubtypeOf(type),
                "the type of the expression of a let must be a subtype of the type of its variable");
    }

    /**
     * {@return the name of the variable}
     */
    @Nonnull
    public String name() {
        return name;
    }

    /**
     * {@return the type of the variable: the type that the text states, or else the type of the expression}
     */
    @Nonnull
    public IType type() {
        return type;
    }

    /**
     * {@return the expression whose value the variable names; its type is a subtype of the type of the variable}
     */
    @Nonnull
    public IExpressionFragment expression() {
        return expression;
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitLet(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof ILetFragment that && hashCode() == that.hashCode()
                && name.equals(that.name) && type.equals(that.type) && expression.equals(that.expression);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // a let whose variable has the type of its expression keeps the hash code that it had before a
        // variable could have a type of its own; the hash kind keeps the old name of the statement, "assignment", so
        // that the hash codes stay the same
        return hasTypeOfExpression()
                ? Objects.hash("assignment", name, expression)
                : Objects.hash("assignment", name, type, expression);
    }

    @Nonnull
    @Override
    public String toString() {
        return "ILetFragment[name=" + name + (hasTypeOfExpression() ? "" : ", type=" + type) + ", expression="
                + expression + "]";
    }

    private boolean hasTypeOfExpression() {
        return type.equals(expression.type());
    }
}
