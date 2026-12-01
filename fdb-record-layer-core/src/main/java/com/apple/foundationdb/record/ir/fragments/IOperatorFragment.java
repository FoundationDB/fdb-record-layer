/*
 * IOperatorFragment.java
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
import java.util.function.Supplier;

/**
 * An operator of the runtime, {@code @java(class: "com.apple.foundationdb.record.ir.Scans") operator scan}: a name for
 * a group of declarations and definitions of types and functions, as a class is in Java. The name of a member has the
 * name of the operator as a part: in {@code package com.apple}, the function {@code foo} of the operator {@code scan}
 * is {@code com.apple.scan.foo}. Every member records its operator, so two members of the same name in two operators
 * are different. The operator is also the statement {@code operator scan}, which declares an operator without
 * members. A block, {@code operator scan { … }}, declares an operator with members, see
 * {@link IOperatorBlockFragment}. A member with a qualified name, {@code extern func scan.foo()}, declares its
 * operator, without annotations, if no statement before it does.
 */
@API(API.Status.EXPERIMENTAL)
public final class IOperatorFragment implements IStatementFragment {
    @Nonnull
    private final String name;
    @Nonnull
    private final ImmutableList<IAnnotationFragment> annotations;
    @Nullable
    private final IPackageStatementFragment packageStatement;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates an operator.
     *
     * @param name the name of the operator
     * @param annotations the annotations of the operator, in order
     * @param packageStatement the package of the program that declares the operator, or {@code null} if the program
     *        has none
     */
    public IOperatorFragment(@Nonnull final String name, @Nonnull final List<IAnnotationFragment> annotations,
                             @Nullable final IPackageStatementFragment packageStatement) {
        this.name = Objects.requireNonNull(name);
        this.annotations = ImmutableList.copyOf(annotations);
        this.packageStatement = packageStatement;
        ParserHelpers.checkWritableName(name);
    }

    /**
     * {@return the name of the operator}
     */
    @Nonnull
    public String name() {
        return name;
    }

    /**
     * {@return the annotations of the operator, in order}
     */
    @Nonnull
    public List<IAnnotationFragment> annotations() {
        return annotations;
    }

    /**
     * {@return the package of the program that declares the operator, or {@code null} if the program has none}
     */
    @Nullable
    public IPackageStatementFragment packageStatement() {
        return packageStatement;
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IOperatorFragment that && name.equals(that.name)
                && annotations.equals(that.annotations) && Objects.equals(packageStatement, that.packageStatement);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("operator", name, annotations, packageStatement);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IOperatorFragment[name=" + name + ", annotations=" + annotations + ", packageStatement="
                + packageStatement + "]";
    }
}
