/*
 * IFunctionTemplateFragment.java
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
 * A template: a generic function whose body has a call that depends on its type parameters, as {@code equals(a, b)}
 * with {@code a: T} in {@code func same<T>(_ a: T, _ b: T) -> boolean}. Such a call has a variant only for concrete
 * types, so the checker checks the body for each list of concrete type arguments that a reference gives, as a
 * compiler of C++ checks a template for each template instance. The fragment has the signature of the function, but no
 * body. A reference with concrete type arguments refers to a template instance instead, an
 * {@link IFunctionDefinitionFragment} without type parameters, which {@link #instantiate} gives. The reference names
 * the template instance by its identity, see {@link IFunctionIdentityFragment#instance}, and the table of definitions
 * of the program has the template instance.
 *
 * <p>A template is a declaration: it does not run. Resolution drops it, and lowering lowers only its template
 * instances. Only the top level of a program and a module can declare a template, so its module, its name with the
 * labels, and for a variant its key identify it in a program, see {@link IFunctionIdentityFragment}. Two templates are
 * equal if their signatures, their annotations, their variants, and their modules are equal. {@link #equals} compares
 * the hash codes first, which are memoized, and then the parts. The instantiator is not a part, and the hash code comes
 * from the parts, so it is stable.</p>
 *
 * <p>The fragment does not contain the body, so two templates with different bodies can be equal. In one check, this
 * has no effect: two templates of one program always differ in their modules, their names, or their keys. A reference
 * names a template instance, and the table of definitions contains the template instance with its checked body, so two
 * programs whose template instances have different bodies are not equal. But a template that its program does not call
 * has no template instance in the table. So two equal programs from two checks can still differ in the body of such a
 * template. Example: two versions of a file of a library whose template {@code less} differs only in its body give
 * equal programs, but the scripts that call {@code less} get different results. The equality of the programs of two
 * checks therefore does not show a change in the body of a template that the programs do not call.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IFunctionTemplateFragment implements IFunctionFragment {
    /**
     * The result type of a template that does not state its result type: the checker infers the result type of each
     * template instance from the returns of its body, at the call that needs the template instance, see
     * {@link #infersResultType()}. It is a type parameter of a name that no program is expected to give a type
     * parameter, as the dependent type of the checker. A name between backticks can hold almost any text, so no name
     * is reserved.
     */
    @Nonnull
    public static final IGenericType INFERRED_RESULT_TYPE =
            new IGenericType("the result type of each template instance", false);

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
    private final IOverloadedFunctionFragment.Variant variant;
    @Nullable
    private final IModuleFragment module;
    @Nonnull
    private final Instantiator instantiator;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Gives the template instance of a template for concrete type arguments: the function that the checker checks for
     * these types. The checker implements it, since it checks the body of the template for each template instance. The
     * checker asks for each template instance once. For a template that states its result type, it asks after the
     * statement that needs the template instance, so that this check does not run inside the check of another template
     * instance. For a template that does not state it, it asks at the call, because the call needs the result type.
     */
    @FunctionalInterface
    public interface Instantiator {
        /**
         * Checks the body of the template for the given type arguments, and returns the template instance.
         *
         * @param typeArguments one concrete type for each type parameter of the template, in order
         * @return the template instance: a function definition without type parameters, whose types are those of the
         *         template with the type arguments in place of the type parameters
         * @throws IllegalArgumentException if the body of the template does not check for these types
         */
        @Nonnull
        IFunctionDefinitionFragment instantiate(@Nonnull List<IType> typeArguments);
    }

    /**
     * Creates a template.
     *
     * @param name the name of the function
     * @param typeParameters the type parameters, which a template has at least one of
     * @param parameters the parameters in order, with distinct names
     * @param resultType the result type, or {@link #INFERRED_RESULT_TYPE} if the template does not state one
     * @param annotations the annotations of the function
     * @param variant the overloaded function that the template is a variant of, with its pattern key, or
     *        {@code null} if the template is not a variant; the type parameters of the template are those of the key
     * @param module the module that the function is a member of, or {@code null} if it is none
     * @param instantiator gives the template instance for concrete type arguments
     */
    public IFunctionTemplateFragment(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                                     @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                     @Nonnull final IType resultType,
                                     @Nonnull final List<IAnnotationFragment> annotations,
                                     @Nullable final IOverloadedFunctionFragment.Variant variant,
                                     @Nullable final IModuleFragment module,
                                     @Nonnull final Instantiator instantiator) {
        this.name = Objects.requireNonNull(name);
        this.typeParameters = ImmutableList.copyOf(typeParameters);
        this.parameters = ImmutableList.copyOf(parameters);
        this.resultType = Objects.requireNonNull(resultType);
        this.annotations = ImmutableList.copyOf(annotations);
        this.variant = variant;
        this.module = module;
        this.instantiator = Objects.requireNonNull(instantiator);
        Preconditions.checkArgument(!this.typeParameters.isEmpty(), "a template has type parameters");
        if (variant != null) {
            variant.checkSignature(name, this.typeParameters, this.parameters);
            variant.checkModule(module);
        }
    }

    /**
     * Checks the body of the template for concrete type arguments, and returns the template instance, see
     * {@link Instantiator#instantiate}.
     *
     * @param typeArguments one concrete type for each type parameter, in order
     * @return the template instance
     * @throws IllegalArgumentException if the number of the type arguments is wrong, or if the body of the template
     *         does not check for these types
     */
    @Nonnull
    public IFunctionDefinitionFragment instantiate(@Nonnull final List<IType> typeArguments) {
        Preconditions.checkArgument(typeArguments.size() == typeParameters.size(),
                "a template needs one type argument for each of its type parameters");
        return instantiator.instantiate(ImmutableList.copyOf(typeArguments));
    }

    @Nonnull
    @Override
    public String name() {
        return name;
    }

    @Nonnull
    @Override
    public List<IGenericType> typeParameters() {
        return typeParameters;
    }

    @Nonnull
    @Override
    public List<IFunctionDefinitionFragment.Parameter> parameters() {
        return parameters;
    }

    @Nonnull
    @Override
    public IType resultType() {
        return resultType;
    }

    /**
     * Returns whether the template states no result type, so that the checker infers the result type of each template
     * instance, see {@link #INFERRED_RESULT_TYPE}.
     *
     * @return whether the result type of the template is {@link #INFERRED_RESULT_TYPE}
     */
    public boolean infersResultType() {
        return isInferredResultType(resultType);
    }

    /**
     * Returns whether a result type is the result type of a template that does not state its result type, see
     * {@link #INFERRED_RESULT_TYPE}. The signature of a variant that the checker has not probed yet can have it too.
     *
     * @param type a result type
     * @return whether the type is {@link #INFERRED_RESULT_TYPE}
     */
    public static boolean isInferredResultType(@Nonnull final IType type) {
        return INFERRED_RESULT_TYPE.equals(type);
    }

    @Nonnull
    @Override
    public List<IAnnotationFragment> annotations() {
        return annotations;
    }

    /**
     * {@return the overloaded function that the template is a variant of, with its pattern key, or empty if it is not
     * a variant; its template instances are variants with concrete keys, see
     * {@link IOverloadedFunctionFragment.Variant#instance}}
     */
    @Nonnull
    @Override
    public Optional<IOverloadedFunctionFragment.Variant> variant() {
        return Optional.ofNullable(variant);
    }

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
        // the hash codes are memoized: if they differ, the templates differ, and the parts are not compared
        return other instanceof IFunctionTemplateFragment that && hashCode() == that.hashCode()
                && name.equals(that.name) && typeParameters.equals(that.typeParameters)
                && parameters.equals(that.parameters) && resultType.equals(that.resultType)
                && annotations.equals(that.annotations) && Objects.equals(variant, that.variant)
                && Objects.equals(module, that.module);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("function template", name, typeParameters, parameters, resultType, annotations, variant,
                module);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IFunctionTemplateFragment[name=" + name + ", typeParameters=" + typeParameters + ", parameters="
                + parameters + ", resultType=" + resultType + "]";
    }
}
