/*
 * IClosureFragment.java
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
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A closure, {@code { (x: int, y: int) -> bigint in x }}: an expression whose value is a function, and whose type is the
 * function type of its parameter types and its result type, {@code (int, int) -> bigint}. A body of a single expression
 * gives the result, and any other body gives it with returns, as for a function definition; a return in the closure
 * leaves the closure. The text of a closure can leave out its types, {@code { x, y in x }}; the fragment holds the
 * types that were inferred for them. Unlike a function definition, a closure has no name and no type parameters of its
 * own.
 *
 * <p>After resolution, a closure also has its captures: one reference for each variable that its body uses and that
 * an enclosing body declares, in the order of the first use in the body. Each capture is resolved where the closure
 * is, not in the body. So when the interpreter creates the value of the closure, it reads each capture there and
 * copies the value. In the body, an {@link ICaptureReferenceFragment} reads a copied value at its position in this
 * list. Checking does not give a closure captures, because lowering can change which variables a closure uses.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IClosureFragment implements IExpressionFragment {
    @Nonnull
    private final ImmutableList<Parameter> parameters;
    @Nonnull
    private final IType resultType;
    @Nonnull
    private final IBlockFragment body;
    @Nullable
    private final ImmutableList<IResolvedReferenceFragment> captures;
    @Nonnull
    private final IFunctionType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a closure without captures, as checking makes it.
     *
     * @param parameters the parameters in order
     * @param resultType the result type
     * @param body the block that implements the closure, see {@link IBlockFragment#isBodyOf}
     */
    public IClosureFragment(@Nonnull final List<Parameter> parameters, @Nonnull final IType resultType,
                            @Nonnull final IBlockFragment body) {
        this(parameters, resultType, body, null);
    }

    /**
     * Creates a closure.
     *
     * @param parameters the parameters in order
     * @param resultType the result type
     * @param body the block that implements the closure, see {@link IBlockFragment#isBodyOf}
     * @param captures the captures that resolution gives the closure, see {@link #captures()}, or {@code null} before
     *        resolution. Their names are distinct, and no capture has the name of a parameter, since a parameter
     *        hides an enclosing variable of its name.
     */
    public IClosureFragment(@Nonnull final List<Parameter> parameters, @Nonnull final IType resultType,
                            @Nonnull final IBlockFragment body,
                            @Nullable final List<IResolvedReferenceFragment> captures) {
        this.parameters = ImmutableList.copyOf(parameters);
        this.resultType = Objects.requireNonNull(resultType);
        this.body = Objects.requireNonNull(body);
        this.captures = captures == null ? null : ImmutableList.copyOf(captures);
        this.type = new IFunctionType(false,
                this.parameters.stream().map(Parameter::type).collect(ImmutableList.toImmutableList()), resultType);
        Preconditions.checkArgument(body.isBodyOf(resultType), "the body of a closure must give a value of its result "
                + "type on every path unless that is void, and it must not yield or consume");
        if (this.captures != null) {
            final ImmutableSet<String> captureNames = this.captures.stream()
                    .map(IResolvedReferenceFragment::name)
                    .collect(ImmutableSet.toImmutableSet());
            Preconditions.checkArgument(captureNames.size() == this.captures.size(),
                    "the captures of a closure must have distinct names");
            Preconditions.checkArgument(this.parameters.stream().noneMatch(parameter ->
                    captureNames.contains(parameter.name())), "a closure cannot capture a variable that one of its "
                    + "parameters hides");
        }
    }

    /**
     * {@return the parameters in order}
     */
    @Nonnull
    public List<Parameter> parameters() {
        return parameters;
    }

    /**
     * {@return the result type}
     */
    @Nonnull
    public IType resultType() {
        return resultType;
    }

    /**
     * {@return the block that implements the closure}
     */
    @Nonnull
    public IBlockFragment body() {
        return body;
    }

    /**
     * Returns the captures of the closure. Each capture is a reference that is resolved where the closure is, and the
     * captures are in the order of their first use in the body.
     *
     * @return the captures that resolution gives the closure, or empty before resolution
     */
    @Nonnull
    public Optional<List<IResolvedReferenceFragment>> captures() {
        return Optional.ofNullable(captures);
    }

    /**
     * Returns the type of the closure, the function type of its parameter types and its result type.
     *
     * @return the type of the closure
     */
    @Nonnull
    @Override
    public IFunctionType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitClosure(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IClosureFragment that && parameters.equals(that.parameters)
                && resultType.equals(that.resultType) && body.equals(that.body)
                && Objects.equals(captures, that.captures);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // the captures are a part only once resolution sets them, so the hash code of a checked closure does not
        // depend on them
        return captures == null
                ? Objects.hash("closure", parameters, resultType, body)
                : Objects.hash("closure", parameters, resultType, body, captures);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IClosureFragment[parameters=" + parameters + ", resultType=" + resultType + ", body=" + body
                + (captures == null ? "" : ", captures=" + captures) + "]";
    }

    /**
     * A parameter of a closure, {@code x: int}. The text may leave out the type, {@code x}, as in Swift; the parameter
     * then has the type that was inferred for it.
     */
    public static final class Parameter implements IFragment {
        @Nonnull
        private final String name;
        @Nonnull
        private final IType type;
        @Nonnull
        private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

        /**
         * Creates a parameter.
         *
         * @param name the name of the parameter
         * @param type the type of the parameter, which cannot be {@code void}
         */
        public Parameter(@Nonnull final String name, @Nonnull final IType type) {
            this.name = Objects.requireNonNull(name);
            this.type = Objects.requireNonNull(type);
            Preconditions.checkArgument(!type.isVoid(), "void is only a result type");
        }

        /**
         * {@return the name of the parameter}
         */
        @Nonnull
        public String name() {
            return name;
        }

        /**
         * {@return the type of the parameter}
         */
        @Nonnull
        public IType type() {
            return type;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            return other instanceof Parameter that && name.equals(that.name) && type.equals(that.type);
        }

        @Override
        public int hashCode() {
            return hashCodeSupplier.get();
        }

        private int computeHashCode() {
            return Objects.hash("closure parameter", name, type);
        }

        @Nonnull
        @Override
        public String toString() {
            return "Parameter[name=" + name + ", type=" + type + "]";
        }
    }
}
