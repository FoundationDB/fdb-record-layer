/*
 * IModuleBlockFragment.java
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
 * A module with its members, {@code module scan { extern type range; extern func scan(r: range) -> bigint }}: a
 * statement at the top level of a program that declares a module and its members. The members are declarations and
 * definitions of types and functions. The block is a shorter way to write the statement {@code module scan} followed
 * by its members with qualified names, {@code extern type scan.range}, so every member records the module, see
 * {@link IModuleFragment}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IModuleBlockFragment implements IStatementFragment {
    @Nonnull
    private final IModuleFragment module;
    @Nonnull
    private final ImmutableList<IStatementFragment> members;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a module with its members.
     *
     * @param module the module
     * @param members the members in order: declarations and definitions of types and functions, each of which records
     *        the module
     */
    public IModuleBlockFragment(@Nonnull final IModuleFragment module,
                                  @Nonnull final List<IStatementFragment> members) {
        this.module = Objects.requireNonNull(module);
        this.members = ImmutableList.copyOf(members);
        Preconditions.checkArgument(this.members.stream().allMatch(member -> module.equals(operatorOf(member))),
                "the members of a module are declarations and definitions of types and functions of the module");
    }

    /**
     * Returns the module that a statement records as a member, or {@code null} if the statement records none or
     * cannot be a member.
     */
    @Nullable
    private static IModuleFragment operatorOf(@Nonnull final IStatementFragment statement) {
        if (statement instanceof IFunctionFragment function) {
            return function.module().orElse(null);
        }
        if (statement instanceof IOverloadedFunctionBlockFragment block) {
            return block.function().module().orElse(null);
        }
        if (statement instanceof ITypeDeclarationFragment declaration) {
            return declaration.module().orElse(null);
        }
        if (statement instanceof ITypeAliasFragment alias) {
            return alias.module().orElse(null);
        }
        return null;
    }

    /**
     * {@return the module}
     */
    @Nonnull
    public IModuleFragment module() {
        return module;
    }

    /**
     * {@return the members of the module, in order}
     */
    @Nonnull
    public List<IStatementFragment> members() {
        return members;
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
        return other instanceof IModuleBlockFragment that && hashCode() == that.hashCode()
                && module.equals(that.module) && members.equals(that.members);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("module block", module, members);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IModuleBlockFragment[module=" + module + ", members=" + members + "]";
    }
}
