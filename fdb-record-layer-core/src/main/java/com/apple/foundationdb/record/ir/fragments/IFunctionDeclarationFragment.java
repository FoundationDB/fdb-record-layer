/*
 * IFunctionDeclarationFragment.java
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
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A function declaration, {@code extern func lookup(key: bigint) -> string?}: the signature of a function that the
 * runtime provides, like an external function in MLIR. Calls and references treat a declared function like a defined
 * one; it just has no body. Its annotations, and those of its {@linkplain #packageStatement() package}, tell a target
 * what to call. A declaration can be a variant of an overloaded function, as {@code extern variant <int, int> -> int}
 * in the block of {@code add} is, see {@link #variant()}, and it can be a member of a module, see {@link #module()}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IFunctionDeclarationFragment implements IFunctionFragment {
    @Nonnull
    private final String name;
    @Nonnull
    private final ImmutableList<IGenericType> typeParameters;
    @Nonnull
    private final ImmutableList<IFunctionDefinitionFragment.Parameter> parameters;
    @Nonnull
    private final IType resultType;
    @Nonnull
    private final ImmutableList<IAnnotationFragment> annotations;
    @Nullable
    private final IPackageStatementFragment packageStatement;
    @Nullable
    private final IOverloadedFunctionFragment.Variant variant;
    @Nullable
    private final IModuleFragment module;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a function declaration without annotations, in a program without a package.
     *
     * @param name the name of the function
     * @param typeParameters the type parameters of a generic function, in order, and empty otherwise
     * @param parameters the parameters in order, with distinct names
     * @param resultType the result type, which is {@code void} if the declaration does not state one
     */
    public IFunctionDeclarationFragment(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                                        @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                        @Nonnull final IType resultType) {
        this(name, typeParameters, parameters, resultType, ImmutableList.of(), null);
    }

    /**
     * Creates a function declaration that is not a variant.
     *
     * @param name the name of the function
     * @param typeParameters the type parameters of a generic function, in order, and empty otherwise
     * @param parameters the parameters in order, with distinct names
     * @param resultType the result type, which is {@code void} if the declaration does not state one
     * @param annotations the annotations of the declaration, in order
     * @param packageStatement the package of the program that declares the function, or {@code null} if the program
     *        has none
     */
    public IFunctionDeclarationFragment(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                                        @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                        @Nonnull final IType resultType,
                                        @Nonnull final List<IAnnotationFragment> annotations,
                                        @Nullable final IPackageStatementFragment packageStatement) {
        this(name, typeParameters, parameters, resultType, annotations, packageStatement, null);
    }

    /**
     * Creates a function declaration that is not a member of a module.
     *
     * @param name the name of the function
     * @param typeParameters the type parameters of a generic function, in order, and empty otherwise
     * @param parameters the parameters in order, with distinct names
     * @param resultType the result type, which is {@code void} if the declaration does not state one
     * @param annotations the annotations of the declaration, in order
     * @param packageStatement the package of the program that declares the function, or {@code null} if the program
     *        has none
     * @param variant the overloaded function that the function is a variant of, with its key, or {@code null} if the
     *        function is not a variant; the signature must be that of the variant, see
     *        {@link IOverloadedFunctionFragment.Variant}
     */
    public IFunctionDeclarationFragment(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                                        @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                        @Nonnull final IType resultType,
                                        @Nonnull final List<IAnnotationFragment> annotations,
                                        @Nullable final IPackageStatementFragment packageStatement,
                                        @Nullable final IOverloadedFunctionFragment.Variant variant) {
        this(name, typeParameters, parameters, resultType, annotations, packageStatement, variant, null);
    }

    /**
     * Creates a function declaration.
     *
     * @param name the name of the function
     * @param typeParameters the type parameters of a generic function, in order, and empty otherwise
     * @param parameters the parameters in order, with distinct names
     * @param resultType the result type, which is {@code void} if the declaration does not state one
     * @param annotations the annotations of the declaration, in order
     * @param packageStatement the package of the program that declares the function, or {@code null} if the program
     *        has none
     * @param variant the overloaded function that the function is a variant of, with its key, or {@code null} if the
     *        function is not a variant; the signature must be that of the variant, see
     *        {@link IOverloadedFunctionFragment.Variant}
     * @param module the module that the function is a member of, or {@code null} if it is none; a variant is a
     *        member of the module of its overloaded function
     */
    public IFunctionDeclarationFragment(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                                        @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                        @Nonnull final IType resultType,
                                        @Nonnull final List<IAnnotationFragment> annotations,
                                        @Nullable final IPackageStatementFragment packageStatement,
                                        @Nullable final IOverloadedFunctionFragment.Variant variant,
                                        @Nullable final IModuleFragment module) {
        this.name = Objects.requireNonNull(name);
        this.typeParameters = ImmutableList.copyOf(typeParameters);
        this.parameters = ImmutableList.copyOf(parameters);
        this.resultType = Objects.requireNonNull(resultType);
        this.annotations = ImmutableList.copyOf(annotations);
        this.packageStatement = packageStatement;
        this.variant = variant;
        this.module = module;
        Preconditions.checkArgument(this.parameters.stream()
                        .map(IFunctionDefinitionFragment.Parameter::name)
                        .distinct()
                        .count() == this.parameters.size(),
                "the parameters of a function must have distinct names");
        if (variant != null) {
            variant.checkSignature(name, this.typeParameters, this.parameters);
            variant.checkModule(module);
        }
    }

    /**
     * {@return the name of the function}
     */
    @Nonnull
    @Override
    public String name() {
        return name;
    }

    /**
     * {@return the type parameters of a generic function, in order, and an empty list otherwise}
     */
    @Nonnull
    @Override
    public List<IGenericType> typeParameters() {
        return typeParameters;
    }

    /**
     * {@return the parameters in order}
     */
    @Nonnull
    @Override
    public List<IFunctionDefinitionFragment.Parameter> parameters() {
        return parameters;
    }

    /**
     * {@return the result type, which is {@code void} if the declaration does not state one}
     */
    @Nonnull
    @Override
    public IType resultType() {
        return resultType;
    }

    /**
     * {@return the annotations of the declaration, in order}
     */
    @Nonnull
    @Override
    public List<IAnnotationFragment> annotations() {
        return annotations;
    }

    /**
     * {@return the package of the program that declares the function, or {@code null} if the program has none}
     */
    @Nullable
    public IPackageStatementFragment packageStatement() {
        return packageStatement;
    }

    /**
     * {@return the overloaded function that the function is a variant of, with its key, or empty if it is none}
     */
    @Nonnull
    @Override
    public Optional<IOverloadedFunctionFragment.Variant> variant() {
        return Optional.ofNullable(variant);
    }

    /**
     * {@return the module that the function is a member of, or empty if it is none}
     */
    @Nonnull
    @Override
    public Optional<IModuleFragment> module() {
        return Optional.ofNullable(module);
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
        return other instanceof IFunctionDeclarationFragment that && hashCode() == that.hashCode()
                && name.equals(that.name)
                && typeParameters.equals(that.typeParameters) && parameters.equals(that.parameters)
                && resultType.equals(that.resultType) && annotations.equals(that.annotations)
                && Objects.equals(packageStatement, that.packageStatement) && Objects.equals(variant, that.variant)
                && Objects.equals(module, that.module);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("function declaration", name, typeParameters, parameters, resultType, annotations,
                packageStatement, variant, module);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IFunctionDeclarationFragment[name=" + name + ", typeParameters=" + typeParameters + ", parameters="
                + parameters + ", resultType=" + resultType + ", annotations=" + annotations + ", packageStatement="
                + packageStatement + ", variant=" + variant + ", module=" + module + "]";
    }
}
