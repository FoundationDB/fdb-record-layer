/*
 * IWhileFragment.java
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
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A while loop, {@code while c { … }}: a statement that runs its body as long as its condition is true. The condition
 * is a boolean that is not nullable. The loop evaluates the condition before each run of the body, so a var that the
 * body assigns can end the loop. A {@code break} in the body leaves the loop, and a {@code continue} starts the next
 * run with the condition, see {@link IBreakFragment} and {@link IContinueLoopFragment}. The construct binds no
 * variables, so the body is a block of either kind, as the blocks of an if are.
 */
@API(API.Status.EXPERIMENTAL)
public final class IWhileFragment implements IControlFlowFragment {
    @Nonnull
    private final IExpressionFragment condition;
    @Nonnull
    private final IBlockFragment body;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a while loop.
     *
     * @param condition the condition, which must be of type {@code boolean}
     * @param body the block that runs as long as the condition is true
     */
    public IWhileFragment(@Nonnull final IExpressionFragment condition, @Nonnull final IBlockFragment body) {
        this.condition = Objects.requireNonNull(condition);
        this.body = Objects.requireNonNull(body);
        Preconditions.checkArgument(condition.type().equals(new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false)),
                "the condition of a while loop must be a boolean");
        Statements.checkLoopBody(body);
    }

    /**
     * {@return the condition}
     */
    @Nonnull
    public IExpressionFragment condition() {
        return condition;
    }

    /**
     * {@return the block that runs as long as the condition is true}
     */
    @Nonnull
    public IBlockFragment body() {
        return body;
    }

    @Nonnull
    @Override
    public List<IBlockFragment> blocks() {
        return ImmutableList.of(body);
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitWhile(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IWhileFragment that && hashCode() == that.hashCode()
                && condition.equals(that.condition) && body.equals(that.body);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("while", condition, body);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IWhileFragment[condition=" + condition + ", body=" + body + "]";
    }
}
