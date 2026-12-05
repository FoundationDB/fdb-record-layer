/*
 * IResolvedCaptureReferenceFragment.java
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
 * A reference to a captured variable: a variable that the body of a closure or a stream block uses, and that an
 * enclosing body declares. The index is the position of the variable in the captures of the closure or the stream
 * block, see {@link IResolvedClosureFragment#captures()}. When the interpreter creates the value of the closure or
 * the stream block, it copies the captured values. So the body reads a captured value at its index, also after the
 * block that declares the variable has ended. A variable is immutable, so the copy always has the value of the
 * variable.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedCaptureReferenceFragment implements IResolvedReferenceFragment {
    @Nonnull
    private final String name;
    @Nonnull
    private final IType type;
    private final int index;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a reference to a captured variable.
     *
     * @param name the name of the variable
     * @param type the type of the variable
     * @param index the position of the variable in the captures of the closure or the stream block, which is not
     *        negative
     */
    public IResolvedCaptureReferenceFragment(@Nonnull final String name, @Nonnull final IType type,
                                             final int index) {
        this.name = Objects.requireNonNull(name);
        this.type = Objects.requireNonNull(type);
        this.index = index;
        Preconditions.checkArgument(index >= 0, "the index of a capture reference cannot be negative");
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
     * {@return the position of the variable in the captures of the closure or the stream block}
     */
    public int index() {
        return index;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitResolvedCaptureReference(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedCaptureReferenceFragment that && name.equals(that.name)
                && type.equals(that.type) && index == that.index;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("capture reference", name, type, index);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedCaptureReferenceFragment[name=" + name + ", type=" + type + ", index=" + index + "]";
    }
}
