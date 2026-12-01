/*
 * ITypeDeclarationFragment.java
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
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A type declaration, {@code extern type range}: a type that the runtime provides, for the values that extern functions
 * take and return. FRL-IR knows nothing about such a type but its name, and the type has no type parameters. Every use
 * of the type, an {@link IExternType}, refers back to this declaration, so that a target can find out from the
 * annotations, and from those of the {@linkplain #packageStatement() package}, what the type is outside FRL-IR. A type
 * can be a member of an operator, so two types of the same name in two operators are two types, see
 * {@link #operator()}.
 */
@API(API.Status.EXPERIMENTAL)
public final class ITypeDeclarationFragment implements IStatementFragment {
    @Nonnull
    private final String name;
    @Nonnull
    private final ImmutableList<IAnnotationFragment> annotations;
    @Nullable
    private final IPackageStatementFragment packageStatement;
    @Nullable
    private final IOperatorFragment operator;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a type declaration that is not a member of an operator.
     *
     * @param name the name of the type
     * @param annotations the annotations of the declaration, in order
     * @param packageStatement the package of the program that declares the type, or {@code null} if the program has
     *        none
     */
    public ITypeDeclarationFragment(@Nonnull final String name, @Nonnull final List<IAnnotationFragment> annotations,
                                    @Nullable final IPackageStatementFragment packageStatement) {
        this(name, annotations, packageStatement, null);
    }

    /**
     * Creates a type declaration.
     *
     * @param name the name of the type
     * @param annotations the annotations of the declaration, in order
     * @param packageStatement the package of the program that declares the type, or {@code null} if the program has
     *        none
     * @param operator the operator that the type is a member of, or {@code null} if it is none
     */
    public ITypeDeclarationFragment(@Nonnull final String name, @Nonnull final List<IAnnotationFragment> annotations,
                                    @Nullable final IPackageStatementFragment packageStatement,
                                    @Nullable final IOperatorFragment operator) {
        this.name = Objects.requireNonNull(name);
        this.annotations = ImmutableList.copyOf(annotations);
        this.packageStatement = packageStatement;
        this.operator = operator;
        ParserHelpers.checkWritableName(name);
    }

    /**
     * {@return the name of the type}
     */
    @Nonnull
    public String name() {
        return name;
    }

    /**
     * {@return the annotations of the declaration, in order}
     */
    @Nonnull
    public List<IAnnotationFragment> annotations() {
        return annotations;
    }

    /**
     * {@return the package of the program that declares the type, or {@code null} if the program has none}
     */
    @Nullable
    public IPackageStatementFragment packageStatement() {
        return packageStatement;
    }

    /**
     * {@return the operator that the type is a member of, or empty if it is none}
     */
    @Nonnull
    public Optional<IOperatorFragment> operator() {
        return Optional.ofNullable(operator);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof ITypeDeclarationFragment that && name.equals(that.name)
                && annotations.equals(that.annotations) && Objects.equals(packageStatement, that.packageStatement)
                && Objects.equals(operator, that.operator);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("type declaration", name, annotations, packageStatement, operator);
    }

    @Nonnull
    @Override
    public String toString() {
        return "ITypeDeclarationFragment[name=" + name + ", annotations=" + annotations + ", packageStatement="
                + packageStatement + ", operator=" + operator + "]";
    }
}
