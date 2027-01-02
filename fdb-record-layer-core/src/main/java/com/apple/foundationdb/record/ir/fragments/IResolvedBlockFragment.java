/*
 * IResolvedBlockFragment.java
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
 * A block as resolution creates it, see {@link IBlockFragment}: the statements of the block and the number of its
 * slots. At run time, each run of a block has an environment with one slot for each variable of the block. Resolution
 * gives each variable its slot, see {@link com.apple.foundationdb.record.ir.resolution.SlotLayout}, and it counts the
 * slots of each block as it does so. So the interpreter creates the slots of a run without a count of its own.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedBlockFragment implements IBlockFragment {
    @Nonnull
    private final ImmutableList<IStatementFragment> statements;
    private final int slotCount;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved block.
     *
     * @param statements the statements in order; only the last one can be a statement that does not complete normally
     * @param slotCount the number of slots of the block, which is not negative
     */
    public IResolvedBlockFragment(@Nonnull final List<IStatementFragment> statements, final int slotCount) {
        this.statements = ImmutableList.copyOf(statements);
        this.slotCount = slotCount;
        Statements.checkBlock(this.statements);
        Preconditions.checkArgument(slotCount >= 0, "the number of slots of a block cannot be negative");
    }

    @Nonnull
    @Override
    public List<IStatementFragment> statements() {
        return statements;
    }

    /**
     * Returns the number of slots of the block: one for each variable that the construct of the block binds, such as
     * a parameter of a closure, and one for each {@code let} of the block. The {@code let}s of the blocks in the block
     * do not count, because each block has its own environment.
     *
     * @return the number of slots
     */
    public int slotCount() {
        return slotCount;
    }

    @Nonnull
    @Override
    public IResolvedBlockFragment withStatements(@Nonnull final List<IStatementFragment> statements) {
        return new IResolvedBlockFragment(statements, slotCount);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedBlockFragment that && hashCode() == that.hashCode()
                && statements.equals(that.statements) && slotCount == that.slotCount;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("resolved block", statements, slotCount);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedBlockFragment[statements=" + statements + ", slotCount=" + slotCount + "]";
    }
}
