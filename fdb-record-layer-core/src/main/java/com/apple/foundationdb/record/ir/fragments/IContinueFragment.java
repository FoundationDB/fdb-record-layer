/*
 * IContinueFragment.java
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

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A continue, {@code continue x}: a statement that ends the value case of a consume that has a state, with {@code x}
 * as the state for the next element, see {@link IConsumeFragment.State}. The loop then pulls the next element. A
 * continue does not complete normally, like a yield break, so no statement can follow it in its block. It belongs to
 * the innermost consume around it: it can be in the blocks of an if or a switch in the value case of that consume, but
 * not in a for loop, in a function, in a closure, or in a stream block, see {@link IBlockFragment#continues()}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IContinueFragment implements IStatementFragment {
    @Nonnull
    private final IExpressionFragment value;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a continue.
     *
     * @param value the state for the next element, of the type of the state of the consume
     */
    public IContinueFragment(@Nonnull final IExpressionFragment value) {
        this.value = Objects.requireNonNull(value);
    }

    /**
     * {@return the state for the next element}
     */
    @Nonnull
    public IExpressionFragment value() {
        return value;
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitContinue(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IContinueFragment that && hashCode() == that.hashCode()
                && value.equals(that.value);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("continue", value);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IContinueFragment[value=" + value + "]";
    }
}
