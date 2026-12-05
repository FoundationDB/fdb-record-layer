/*
 * IResolvedLocalReferenceFragment.java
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
 * A reference to a variable that the current body declares, at the address that resolution gives it. The body is the
 * program, the body of a closure, or the block of a stream block. The address has two parts:
 * <ul>
 *     <li>The depth is the number of blocks between the block of the reference and the block that declares the
 *     variable: 0 for a variable of the same block, 1 for a variable of the enclosing block, and so on. A construct
 *     that binds variables counts once with its block. Checking gives a closure, a for loop, and a case of a consume a
 *     scope for the variables that they bind and another scope for the statements of their block, but at run time the
 *     two are one environment.</li>
 *     <li>The slot is the position of the variable in its block. The variables that the construct of the block binds
 *     come first, such as the parameters of a closure or the variable of a for loop. The variables of the
 *     {@code let}s of the block follow, in the order of the statements.</li>
 * </ul>
 * At run time, each run of a block has an environment, so the interpreter reads the variable in the environment that
 * is {@code depth} parents away from the current one, at the slot. A block can have two slots for one name: a
 * {@code let} of the body of a closure can have the name of a parameter, and then hides it.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedLocalReferenceFragment implements IResolvedReferenceFragment {
    @Nonnull
    private final String name;
    @Nonnull
    private final IType type;
    private final int depth;
    private final int slot;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a reference to a variable of the current body.
     *
     * @param name the name of the variable
     * @param type the type of the variable
     * @param depth the number of blocks between the block of the reference and the block that declares the variable,
     *        which is not negative
     * @param slot the position of the variable in the block that declares it, which is not negative
     */
    public IResolvedLocalReferenceFragment(@Nonnull final String name, @Nonnull final IType type, final int depth,
                                           final int slot) {
        this.name = Objects.requireNonNull(name);
        this.type = Objects.requireNonNull(type);
        this.depth = depth;
        this.slot = slot;
        Preconditions.checkArgument(depth >= 0, "the depth of a local reference cannot be negative");
        Preconditions.checkArgument(slot >= 0, "the slot of a local reference cannot be negative");
    }

    @Nonnull
    @Override
    public String name() {
        return name;
    }

    @Nonnull
    @Override
    public IType type() {
        return type;
    }

    /**
     * {@return the number of blocks between the block of the reference and the block that declares the variable}
     */
    public int depth() {
        return depth;
    }

    /**
     * {@return the position of the variable in the block that declares it}
     */
    public int slot() {
        return slot;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitResolvedLocalReference(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedLocalReferenceFragment that && name.equals(that.name)
                && type.equals(that.type) && depth == that.depth && slot == that.slot;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("local reference", name, type, depth, slot);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedLocalReferenceFragment[name=" + name + ", type=" + type + ", depth=" + depth + ", slot="
                + slot + "]";
    }
}
