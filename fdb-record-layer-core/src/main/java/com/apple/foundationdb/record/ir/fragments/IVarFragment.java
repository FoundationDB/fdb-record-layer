/*
 * IVarFragment.java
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
 * A var, {@code var x = f(1)}: a statement that declares a variable with an initial value. Unlike the variable of a
 * {@code let}, the variable of a var can get a new value, see {@link IAssignmentFragment}. A var has two rules:
 * <ul>
 *     <li>A closure, a stream block, or a function cannot use a var of the body around it. A closure copies the
 *     values that it uses when the program creates it, so a copy of a var would not change with the var.</li>
 *     <li>The type of a var has a tuple form, so it is not a function type and not a stream type. A continuation of a
 *     stream block holds the value of each var, and a resume does not compute it again.</li>
 * </ul>
 * The type of the variable is the type that the text states, as in {@code var x: int? = null}, or else the type of
 * the expression. The type of the expression is a subtype of the type of the variable, see
 * {@link IType#isSubtypeOf}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IVarFragment implements IStatementFragment {
    /**
     * The message of a var whose type has a function type or a stream type in it.
     */
    public static final String VAR_TYPE = "the type of a var cannot be or hold a function type or a stream type, "
            + "since a continuation holds the value of the var";

    @Nonnull
    private final String name;
    @Nonnull
    private final IType type;
    @Nonnull
    private final IExpressionFragment expression;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a var.
     *
     * @param name the name of the variable
     * @param type the type of the variable, which cannot be {@code void}
     * @param expression the initial value of the variable, of a subtype of the type of the variable
     */
    public IVarFragment(@Nonnull final String name, @Nonnull final IType type,
                        @Nonnull final IExpressionFragment expression) {
        this.name = Objects.requireNonNull(name);
        this.type = Objects.requireNonNull(type);
        this.expression = Objects.requireNonNull(expression);
        Preconditions.checkArgument(!type.isVoid(), "void is only a result type");
        Preconditions.checkArgument(isVarType(type), VAR_TYPE);
        Preconditions.checkArgument(expression.type().isSubtypeOf(type),
                "the type of the initial value of a var must be a subtype of the type of its variable");
    }

    /**
     * Returns whether a type can be the type of a var: whether no part of it is a function type or a stream type. A
     * continuation holds the value of a var, and such values have no tuple form. Linking checks the tuple form of the
     * other types, see {@code ExecutableProgram}.
     *
     * @param type the type
     * @return {@code true} if the type can be the type of a var
     */
    public static boolean isVarType(@Nonnull final IType type) {
        if (type instanceof IFunctionType || type instanceof IStreamType) {
            return false;
        }
        if (type instanceof IArrayType arrayType) {
            return isVarType(arrayType.elementType());
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().allMatch(field -> isVarType(field.type()));
        }
        return true;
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
     * {@return the initial value of the variable; its type is a subtype of the type of the variable}
     */
    @Nonnull
    public IExpressionFragment expression() {
        return expression;
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitVar(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IVarFragment that && hashCode() == that.hashCode()
                && name.equals(that.name) && type.equals(that.type) && expression.equals(that.expression);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("var", name, type, expression);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IVarFragment[name=" + name + ", type=" + type + ", expression=" + expression + "]";
    }
}
