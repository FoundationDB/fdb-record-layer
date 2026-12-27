/*
 * IImportFragment.java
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
import javax.annotation.Nullable;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * An import, {@code import com.apple.scan.range}: a statement of a program that makes what a module declares
 * available by a simple name, from the next statement on. An import names one of three things:
 * <ul>
 *     <li>the members of a module that have a name, {@code import com.apple.scan.range}: a type and a function of
 *     the name, and the symbolic operators of the function;</li>
 *     <li>every member that a module has at the import, {@code import com.apple.scan.*};</li>
 *     <li>the module itself, {@code import com.apple.scan}.</li>
 * </ul>
 * An import of the members of a name, or of the module, can give them another name, as in
 * {@code import com.apple.scan.range as interval}. The import refers to the declaration of its module, so a target
 * can tell where the imported members live. A reference to an imported member refers to the member itself, so it does
 * not need the import.
 */
@API(API.Status.EXPERIMENTAL)
public final class IImportFragment implements IStatementFragment {
    @Nonnull
    private final IModuleFragment module;
    @Nullable
    private final String member;
    private final boolean importsAllMembers;
    @Nullable
    private final String alias;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates an import.
     *
     * @param module the module that the import names
     * @param member the name of the members that the import names, or {@code null} if it names every member or the
     *        module itself
     * @param importsAllMembers whether the import names every member of the module, as {@code .*} does; such an
     *        import names no member and gives no other name
     * @param alias the name that the import gives the members of the name or the module, or {@code null} if it gives
     *        none
     */
    public IImportFragment(@Nonnull final IModuleFragment module, @Nullable final String member,
                           final boolean importsAllMembers, @Nullable final String alias) {
        this.module = Objects.requireNonNull(module);
        this.member = member;
        this.importsAllMembers = importsAllMembers;
        this.alias = alias;
        Preconditions.checkArgument(!importsAllMembers || (member == null && alias == null),
                "an import of every member of a module names no member and gives no other name");
        if (member != null) {
            ParserHelpers.checkWritableName(member);
        }
        if (alias != null) {
            ParserHelpers.checkWritableName(alias);
        }
    }

    /**
     * {@return the module that the import names}
     */
    @Nonnull
    public IModuleFragment module() {
        return module;
    }

    /**
     * {@return the name of the members that the import names, or empty if it names every member or the module}
     */
    @Nonnull
    public Optional<String> member() {
        return Optional.ofNullable(member);
    }

    /**
     * {@return whether the import names every member that the module has at the import}
     */
    public boolean importsAllMembers() {
        return importsAllMembers;
    }

    /**
     * {@return the name that the import gives the members of the name or the module, or empty if it gives none}
     */
    @Nonnull
    public Optional<String> alias() {
        return Optional.ofNullable(alias);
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
        return other instanceof IImportFragment that && hashCode() == that.hashCode()
                && module.equals(that.module)
                && Objects.equals(member, that.member) && importsAllMembers == that.importsAllMembers
                && Objects.equals(alias, that.alias);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("import", module, member, importsAllMembers, alias);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IImportFragment[module=" + module + ", member=" + member + ", importsAllMembers="
                + importsAllMembers + ", alias=" + alias + "]";
    }
}
