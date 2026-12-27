/*
 * IOverloadedFunctionBlockFragment.java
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
 * An overloaded function with its variants, {@code overloaded func add<A, B>(a: A, b: B) { variant <int, int> -> int
 * { a } }}: the statement that declares an overloaded function and the block of its variants. The overloaded function
 * states what all variants have in common, see {@link IOverloadedFunctionFragment}. Each variant is a function whose
 * variant part refers to the same overloaded function, see {@link IOverloadedFunctionFragment.Variant}. The overloaded
 * function does not contain the variants, so no fragment contains itself. As a module block holds a module and its
 * members, see {@link IModuleBlockFragment}, this statement holds the overloaded function and its variants.
 */
@API(API.Status.EXPERIMENTAL)
public final class IOverloadedFunctionBlockFragment implements IStatementFragment {
    @Nonnull
    private final IOverloadedFunctionFragment function;
    @Nonnull
    private final ImmutableList<IFunctionFragment> variants;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates an overloaded function with its variants.
     *
     * @param function the overloaded function
     * @param variants the variants in the order of the block, at least one; the variant part of each one refers to
     *        the overloaded function
     */
    public IOverloadedFunctionBlockFragment(@Nonnull final IOverloadedFunctionFragment function,
                                            @Nonnull final List<IFunctionFragment> variants) {
        this.function = Objects.requireNonNull(function);
        this.variants = ImmutableList.copyOf(variants);
        Preconditions.checkArgument(!this.variants.isEmpty(), "an overloaded function has at least one variant");
        Preconditions.checkArgument(this.variants.stream()
                        .allMatch(variant -> variant.variant()
                                .map(part -> part.overloadedFunction().equals(function))
                                .orElse(false)),
                "the variants of an overloaded function are variants of it");
    }

    /**
     * {@return the overloaded function}
     */
    @Nonnull
    public IOverloadedFunctionFragment function() {
        return function;
    }

    /**
     * {@return the variants of the overloaded function, in the order of the block}
     */
    @Nonnull
    public List<IFunctionFragment> variants() {
        return variants;
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitDeclaration(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IOverloadedFunctionBlockFragment that && hashCode() == that.hashCode()
                && function.equals(that.function) && variants.equals(that.variants);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("overloaded function block", function, variants);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IOverloadedFunctionBlockFragment[function=" + function + ", variants=" + variants + "]";
    }
}
