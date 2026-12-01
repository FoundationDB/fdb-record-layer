/*
 * IOperatorBlockFragment.java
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
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * An operator with its members, {@code operator scan { extern type range; extern func scan(r: range) -> bigint }}: a
 * statement at the top level of a program that declares an operator and its members. The members are declarations and
 * definitions of types and functions. The block is a shorter way to write the statement {@code operator scan} followed
 * by its members with qualified names, {@code extern type scan.range}, so every member records the operator, see
 * {@link IOperatorFragment}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IOperatorBlockFragment implements IStatementFragment {
    @Nonnull
    private final IOperatorFragment operator;
    @Nonnull
    private final ImmutableList<IStatementFragment> members;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates an operator with its members.
     *
     * @param operator the operator
     * @param members the members in order: declarations and definitions of types and functions, each of which records
     *        the operator
     */
    public IOperatorBlockFragment(@Nonnull final IOperatorFragment operator,
                                  @Nonnull final List<IStatementFragment> members) {
        this.operator = Objects.requireNonNull(operator);
        this.members = ImmutableList.copyOf(members);
        Preconditions.checkArgument(this.members.stream().allMatch(member -> operator.equals(operatorOf(member))),
                "the members of an operator are declarations and definitions of types and functions of the operator");
    }

    /**
     * Returns the operator that a statement records as a member, or {@code null} if the statement records none or
     * cannot be a member.
     */
    @Nullable
    private static IOperatorFragment operatorOf(@Nonnull final IStatementFragment statement) {
        if (statement instanceof IFunctionFragment function) {
            return function.operator().orElse(null);
        }
        if (statement instanceof IOverloadedFunctionFragment function) {
            return function.operator().orElse(null);
        }
        if (statement instanceof ITypeDeclarationFragment declaration) {
            return declaration.operator().orElse(null);
        }
        if (statement instanceof ITypeAliasFragment alias) {
            return alias.operator().orElse(null);
        }
        return null;
    }

    /**
     * {@return the operator}
     */
    @Nonnull
    public IOperatorFragment operator() {
        return operator;
    }

    /**
     * {@return the members of the operator, in order}
     */
    @Nonnull
    public List<IStatementFragment> members() {
        return members;
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IOperatorBlockFragment that && operator.equals(that.operator)
                && members.equals(that.members);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("operator block", operator, members);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IOperatorBlockFragment[operator=" + operator + ", members=" + members + "]";
    }
}
