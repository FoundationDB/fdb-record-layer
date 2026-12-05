/*
 * IResolvedClosureFragment.java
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
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A closure as resolution creates it, see {@link IClosureFragment}: the parameters, the result type, the resolved
 * body, and the captures of the closure. A capture is one reference for each variable that the body uses and that an
 * enclosing body declares, in the order of the first use in the body. Each capture is resolved where the closure is,
 * not in the body. So when the interpreter creates the value of the closure, it reads each capture there and copies
 * the value. In the body, an {@link IResolvedCaptureReferenceFragment} reads a copied value at its position in the
 * captures. Checking does not give a closure captures, because lowering can change which variables a closure uses.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedClosureFragment implements IExpressionFragment {
    @Nonnull
    private final ImmutableList<IClosureFragment.Parameter> parameters;
    @Nonnull
    private final IType resultType;
    @Nonnull
    private final IResolvedBlockFragment body;
    @Nonnull
    private final ImmutableList<IResolvedReferenceFragment> captures;
    @Nonnull
    private final IFunctionType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved closure.
     *
     * @param parameters the parameters in order
     * @param resultType the result type
     * @param body the resolved block that implements the closure, see {@link IBlockFragment#isBodyOf}
     * @param captures the captures, see {@link #captures()}. Their names are distinct, and no capture has the name of
     *        a parameter, since a parameter hides an enclosing variable of its name.
     */
    public IResolvedClosureFragment(@Nonnull final List<IClosureFragment.Parameter> parameters,
                                    @Nonnull final IType resultType, @Nonnull final IResolvedBlockFragment body,
                                    @Nonnull final List<IResolvedReferenceFragment> captures) {
        this.parameters = ImmutableList.copyOf(parameters);
        this.resultType = Objects.requireNonNull(resultType);
        this.body = Objects.requireNonNull(body);
        this.captures = ImmutableList.copyOf(captures);
        this.type = new IFunctionType(false, this.parameters.stream()
                .map(IClosureFragment.Parameter::type)
                .collect(ImmutableList.toImmutableList()), resultType);
        Preconditions.checkArgument(body.isBodyOf(resultType), "the body of a closure must give a value of its result "
                + "type on every path unless that is void, and it must not yield or consume");
        final ImmutableSet<String> captureNames = this.captures.stream()
                .map(IResolvedReferenceFragment::name)
                .collect(ImmutableSet.toImmutableSet());
        Preconditions.checkArgument(captureNames.size() == this.captures.size(),
                "the captures of a closure must have distinct names");
        Preconditions.checkArgument(this.parameters.stream().noneMatch(parameter ->
                captureNames.contains(parameter.name())), "a closure cannot capture a variable that one of its "
                + "parameters hides");
    }

    /**
     * {@return the parameters in order}
     */
    @Nonnull
    public List<IClosureFragment.Parameter> parameters() {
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
     * {@return the resolved block that implements the closure}
     */
    @Nonnull
    public IResolvedBlockFragment body() {
        return body;
    }

    /**
     * Returns the captures of the closure. Each capture is a reference that is resolved where the closure is, and the
     * captures are in the order of their first use in the body.
     *
     * @return the captures
     */
    @Nonnull
    public List<IResolvedReferenceFragment> captures() {
        return captures;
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
        return visitor.visitResolvedClosure(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedClosureFragment that && parameters.equals(that.parameters)
                && resultType.equals(that.resultType) && body.equals(that.body) && captures.equals(that.captures);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("resolved closure", parameters, resultType, body, captures);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedClosureFragment[parameters=" + parameters + ", resultType=" + resultType + ", body=" + body
                + ", captures=" + captures + "]";
    }
}
