/*
 * ICheckedBlockFragment.java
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
 * A block as checking creates it, see {@link IBlockFragment}: the statements of the block and nothing else. Resolution
 * replaces each one with an {@link IResolvedBlockFragment}.
 */
@API(API.Status.EXPERIMENTAL)
public final class ICheckedBlockFragment implements IBlockFragment {
    @Nonnull
    private final ImmutableList<IStatementFragment> statements;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a block.
     *
     * @param statements the statements in order; only the last one can be a statement that does not complete normally
     */
    public ICheckedBlockFragment(@Nonnull final List<IStatementFragment> statements) {
        this.statements = ImmutableList.copyOf(statements);
        Statements.checkBlock(this.statements);
    }

    @Nonnull
    @Override
    public List<IStatementFragment> statements() {
        return statements;
    }

    @Nonnull
    @Override
    public ICheckedBlockFragment withStatements(@Nonnull final List<IStatementFragment> statements) {
        return new ICheckedBlockFragment(statements);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof ICheckedBlockFragment that && hashCode() == that.hashCode()
                && statements.equals(that.statements);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("block", statements);
    }

    @Nonnull
    @Override
    public String toString() {
        return "ICheckedBlockFragment[statements=" + statements + "]";
    }
}
