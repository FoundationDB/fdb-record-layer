/*
 * IArrayConstructorFragment.java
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
 * An array constructor, {@code [1, 2, 3]}: an expression whose value is an array of the values of its elements, in
 * order, and whose type is an array type, {@code [int]}. Every element is of a subtype of the element type of the
 * array, see {@link IType#isSubtypeOf}: in {@code [x, y]} with {@code x: int} and {@code y: int?}, the array is an
 * {@code [int?]}. The array type is nullable if the context of the constructor requires a nullable array, as in
 * {@code let xs: [int]? = [1, 2]}. A literal becomes nullable in the same way. The type is a part of the fragment,
 * since the empty array, {@code []}, has no element that gives its element type. The Cascades planner builds arrays
 * with {@code AbstractArrayConstructorValue}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IArrayConstructorFragment implements IExpressionFragment {
    @Nonnull
    private final IArrayType type;
    @Nonnull
    private final ImmutableList<IExpressionFragment> elements;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates an array constructor.
     *
     * @param type the type of the array
     * @param elements the elements in order, any number of them, each of a subtype of the element type of the array,
     *        see {@link IType#isSubtypeOf}
     */
    public IArrayConstructorFragment(@Nonnull final IArrayType type, @Nonnull final List<IExpressionFragment> elements) {
        this.type = Objects.requireNonNull(type);
        this.elements = ImmutableList.copyOf(elements);
        Preconditions.checkArgument(this.elements.stream()
                        .allMatch(element -> element.type().isSubtypeOf(type.elementType())),
                "the type of each element of an array constructor must be a subtype of the element type of the "
                        + "array");
    }

    /**
     * {@return the elements in order}
     */
    @Nonnull
    public List<IExpressionFragment> elements() {
        return elements;
    }

    /**
     * {@return the type of the array}
     */
    @Nonnull
    @Override
    public IArrayType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitArrayConstructor(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IArrayConstructorFragment that && hashCode() == that.hashCode()
                && type.equals(that.type) && elements.equals(that.elements);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("array constructor", type, elements);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IArrayConstructorFragment[type=" + type + ", elements=" + elements + "]";
    }
}
