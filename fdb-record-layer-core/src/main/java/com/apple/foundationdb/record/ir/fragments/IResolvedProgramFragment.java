/*
 * IResolvedProgramFragment.java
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
 * A program as resolution creates it, see {@link IProgramFragment}: the statements of the program and the number of
 * its slots. The program is the outermost body, and its statements run in one environment with one slot for each
 * {@code let} of the program, as a block has, see {@link IResolvedBlockFragment}. Linking takes only a program of this
 * kind. Resolution drops the declarations of the program and of its blocks, because they do not run, so only the code
 * of the program is left.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedProgramFragment implements IFragment {
    @Nonnull
    private final ImmutableList<IStatementFragment> statements;
    private final int slotCount;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved program.
     *
     * @param statements the statements in order; only the first one can be a package statement, and none can yield,
     *        consume, or return, also not in the blocks of a statement of control flow, as for
     *        {@link IProgramFragment}
     * @param slotCount the number of slots of the program, which is not negative
     */
    public IResolvedProgramFragment(@Nonnull final List<IStatementFragment> statements, final int slotCount) {
        this.statements = ImmutableList.copyOf(statements);
        this.slotCount = slotCount;
        Statements.checkProgram(this.statements);
        Preconditions.checkArgument(slotCount >= 0, "the number of slots of a program cannot be negative");
    }

    /**
     * {@return the statements in order}
     */
    @Nonnull
    public List<IStatementFragment> statements() {
        return statements;
    }

    /**
     * Returns the number of slots of the program: one for each {@code let} of the program. The {@code let}s of the
     * blocks in the program do not count, because each block has its own environment.
     *
     * @return the number of slots
     */
    public int slotCount() {
        return slotCount;
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedProgramFragment that && hashCode() == that.hashCode()
                && statements.equals(that.statements) && slotCount == that.slotCount;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("resolved program", statements, slotCount);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedProgramFragment[statements=" + statements + ", slotCount=" + slotCount + "]";
    }
}
