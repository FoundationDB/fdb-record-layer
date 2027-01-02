/*
 * IBlockStatementFragment.java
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
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A block statement: a block that runs once, in order, as a statement of the block around it. Its block has a scope of
 * its own, so a let or a var that it declares is not visible after it. The checker builds it for a pack loop, which it
 * unrolls: each copy of the body of the loop is a block statement, and one more block statement holds all copies, so
 * that the loop is one statement. Example: for {@code for x in repeat each r { h(x) }} with
 * {@code r: record<a: int, b: string>}, the checker builds a block statement with two block statements, the first with
 * {@code let x = r.0} and {@code h(x)}, the second with {@code let x = r.1} and {@code h(x)}. In a copy, {@code x} has
 * the type of its field.
 *
 * <p>A block statement is a statement of control flow. A return, a yield, a break, and a continue in its block belong
 * to the function, the stream block, or the loop around it, as those in the block of an if do. Its block needs a scope
 * of its own only before lowering, which gives each variable a name that no other variable has. So lowering puts the
 * statements of its block in its place, see {@code Linearization}, and a lowered program has no block statements.
 * Resolution and the runtime still accept one, as the block of an if whose condition is true.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IBlockStatementFragment implements IControlFlowFragment {
    @Nonnull
    private final IBlockFragment block;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a block statement.
     *
     * @param block the block that runs once
     */
    public IBlockStatementFragment(@Nonnull final IBlockFragment block) {
        this.block = Objects.requireNonNull(block);
    }

    /**
     * {@return the block that runs once}
     */
    @Nonnull
    public IBlockFragment block() {
        return block;
    }

    @Nonnull
    @Override
    public List<IBlockFragment> blocks() {
        return ImmutableList.of(block);
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitBlockStatement(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IBlockStatementFragment that && hashCode() == that.hashCode()
                && block.equals(that.block);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("block statement", block);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IBlockStatementFragment[block=" + block + "]";
    }
}
