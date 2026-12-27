/*
 * IAssignmentFragment.java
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
 * An assignment, {@code x = f(1)}: a statement that gives the variable of a var a new value, see
 * {@link IVarFragment}. The variable is a var of the same body: a closure, a stream block, or a function cannot assign
 * a var of the body around it. The type of the value is a subtype of the type of the variable, which keeps its type.
 * Resolution replaces each assignment with a resolved assignment, which has the address of the variable instead of
 * its name, see {@link IResolvedAssignmentFragment}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IAssignmentFragment implements IStatementFragment {
    @Nonnull
    private final String name;
    @Nonnull
    private final IType type;
    @Nonnull
    private final IExpressionFragment expression;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates an assignment.
     *
     * @param name the name of the variable of a var
     * @param type the type of the variable
     * @param expression the new value of the variable, of a subtype of the type of the variable
     */
    public IAssignmentFragment(@Nonnull final String name, @Nonnull final IType type,
                               @Nonnull final IExpressionFragment expression) {
        this.name = Objects.requireNonNull(name);
        this.type = Objects.requireNonNull(type);
        this.expression = Objects.requireNonNull(expression);
        Preconditions.checkArgument(expression.type().isSubtypeOf(type),
                "the value of an assignment must be of the type of its variable or of a subtype of it");
    }

    /**
     * {@return the name of the variable}
     */
    @Nonnull
    public String name() {
        return name;
    }

    /**
     * {@return the type of the variable}
     */
    @Nonnull
    public IType type() {
        return type;
    }

    /**
     * {@return the new value of the variable}
     */
    @Nonnull
    public IExpressionFragment expression() {
        return expression;
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitAssignment(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IAssignmentFragment that && hashCode() == that.hashCode()
                && name.equals(that.name) && type.equals(that.type) && expression.equals(that.expression);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // "assignment" is the hash kind of a let, see ILetFragment
        return Objects.hash("var assignment", name, type, expression);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IAssignmentFragment[name=" + name + ", type=" + type + ", expression=" + expression + "]";
    }
}
