/*
 * ISubscriptFragment.java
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
 * A subscript, {@code xs[i]}, as in Swift: the element at a position of an array, starting at 0. The array must not
 * be nullable, and the index is an {@code int}. The type of the subscript is the element type of the array, so the
 * subscript of an array of a nullable type, such as the entries of a step of a merge, is nullable. An index outside the
 * array is an error when the program runs, as in Swift and Java, so the type does not make the element nullable.
 */
@API(API.Status.EXPERIMENTAL)
public final class ISubscriptFragment implements IExpressionFragment {
    @Nonnull
    private final IExpressionFragment array;
    @Nonnull
    private final IExpressionFragment index;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a subscript.
     *
     * @param array the array, which must be of an array type that is not nullable
     * @param index the position of the element in the array, starting at 0, which must be an {@code int} that is not
     *        nullable
     */
    public ISubscriptFragment(@Nonnull final IExpressionFragment array, @Nonnull final IExpressionFragment index) {
        this.array = Objects.requireNonNull(array);
        this.index = Objects.requireNonNull(index);
        Preconditions.checkArgument(array.type() instanceof IArrayType arrayType && !arrayType.isNullable(),
                "a subscript needs an array that is not nullable");
        Preconditions.checkArgument(index.type().equals(new IPrimitiveType(IPrimitiveType.Kind.INT, false)),
                "the index of a subscript must be an int that is not nullable");
    }

    /**
     * {@return the array whose element the subscript reads}
     */
    @Nonnull
    public IExpressionFragment array() {
        return array;
    }

    /**
     * {@return the position of the element in the array, starting at 0}
     */
    @Nonnull
    public IExpressionFragment index() {
        return index;
    }

    /**
     * {@return the element type of the array}
     */
    @Nonnull
    @Override
    public IType type() {
        // the constructor checks that the array is of an array type
        return ((IArrayType)array.type()).elementType();
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitSubscript(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof ISubscriptFragment that && hashCode() == that.hashCode()
                && array.equals(that.array) && index.equals(that.index);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("subscript", array, index);
    }

    @Nonnull
    @Override
    public String toString() {
        return "ISubscriptFragment[array=" + array + ", index=" + index + "]";
    }
}
