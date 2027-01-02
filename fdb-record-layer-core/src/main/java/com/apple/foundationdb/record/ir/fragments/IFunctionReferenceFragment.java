/*
 * IFunctionReferenceFragment.java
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
 * A reference to a function, as the callee of a call, {@code f} in {@code f(1)}, or as a value of function type,
 * {@code f} in {@code let g = f}. The name of a function is resolved once, while parsing. A reference names the
 * function in one of two ways:
 *
 * <ul>
 *     <li>By its identity, see {@link IFunctionIdentityFragment}: a function that FRL-IR defines and that is a member
 *     of a module, a variant, or a template instance. The reference has the signature of the function, and the table
 *     of definitions of the program has the definition, see {@link IProgramFragment#definitions()}. So the reference
 *     does not contain the body of the function, and it can exist before the definition, as a reference from the body
 *     of a template instance to the template instance itself does.</li>
 *     <li>By its fragment, see {@link #function()}: an extern function, whose declaration says what to call, and a
 *     function outside a module that is neither a variant nor a template, whose definition lowering compiles.</li>
 * </ul>
 *
 * <p>A reference to a generic function fixes its type arguments, which are inferred from where the reference is used:
 * in {@code id(42)} for {@code func id<T>(x: T) -> T}, the reference is to {@code id} with the type argument
 * {@code int}, and its type is {@code (int) -> int}. A reference to a template refers to the template instance of the
 * template for the type arguments: the identity of the template instance has the type arguments, and the reference has
 * none, because the template instance has no type parameters. A reference to an overloaded function, also as the
 * function of a symbolic operator, refers to the variant that the parser selected.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IFunctionReferenceFragment implements IExpressionFragment {
    @Nullable
    private final IFunctionFragment function;
    @Nullable
    private final IFunctionIdentityFragment identity;
    @Nonnull
    private final ImmutableList<IGenericType> typeParameters;
    @Nonnull
    private final ImmutableList<IFunctionDefinitionFragment.Parameter> parameters;
    @Nonnull
    private final IType resultType;
    @Nonnull
    private final ImmutableList<IType> typeArguments;
    @Nonnull
    private final IFunctionType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a reference to a function by its fragment.
     *
     * @param function the function that the reference refers to, which a reference does not name by its identity, see
     *        {@link IFunctionIdentityFragment#isNamedByIdentity}
     * @param typeArguments the types for the type parameters of the function, in order, and empty if the function is not
     *        generic; a type parameter that occurs as {@code T?} in the type of the function cannot have a nullable
     *        one, see {@link IGenericType#checkNotNullableTwice}
     * @param type the type of the function for these type arguments
     */
    public IFunctionReferenceFragment(@Nonnull final IFunctionFragment function,
                                      @Nonnull final List<IType> typeArguments,
                                      @Nonnull final IFunctionType type) {
        this(Objects.requireNonNull(function), null, function.typeParameters(), function.parameters(),
                function.resultType(), typeArguments, type);
        Preconditions.checkArgument(!IFunctionIdentityFragment.isNamedByIdentity(function),
                "a reference names a member of a module, a variant, and a template by its identity");
    }

    /**
     * Creates a reference to a function by its identity.
     *
     * @param identity the identity of the function
     * @param typeParameters the type parameters of the function, in order, and empty if the function is not generic,
     *        which a template instance is not
     * @param parameters the parameters of the function, in order, with their labels and with types in terms of the type
     *        parameters
     * @param resultType the result type of the function, in terms of the type parameters
     * @param typeArguments the types for the type parameters of the function, in order; a type parameter that occurs as
     *        {@code T?} in the type of the function cannot have a nullable one, see
     *        {@link IGenericType#checkNotNullableTwice}
     * @param type the type of the function for these type arguments
     */
    public IFunctionReferenceFragment(@Nonnull final IFunctionIdentityFragment identity,
                                      @Nonnull final List<IGenericType> typeParameters,
                                      @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                      @Nonnull final IType resultType,
                                      @Nonnull final List<IType> typeArguments,
                                      @Nonnull final IFunctionType type) {
        this(null, Objects.requireNonNull(identity), typeParameters, parameters, resultType, typeArguments, type);
        Preconditions.checkArgument(!identity.isInstance() || this.typeParameters.isEmpty(),
                "a template instance has no type parameters");
    }

    private IFunctionReferenceFragment(@Nullable final IFunctionFragment function,
                                       @Nullable final IFunctionIdentityFragment identity,
                                       @Nonnull final List<IGenericType> typeParameters,
                                       @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                       @Nonnull final IType resultType,
                                       @Nonnull final List<IType> typeArguments,
                                       @Nonnull final IFunctionType type) {
        this.function = function;
        this.identity = identity;
        this.typeParameters = ImmutableList.copyOf(typeParameters);
        this.parameters = ImmutableList.copyOf(parameters);
        this.resultType = Objects.requireNonNull(resultType);
        this.typeArguments = ImmutableList.copyOf(typeArguments);
        this.type = Objects.requireNonNull(type);
        Preconditions.checkArgument(this.typeArguments.size() == this.typeParameters.size(),
                "a reference to a function has a type argument for each type parameter of the function");
        IGenericType.checkNotNullableTwice(this.typeParameters, this.typeArguments, ImmutableList.of(declaredType()));
    }

    /**
     * Creates a reference to a template instance by its identity. The signature of the template instance is that of the
     * template, with the types of the template instance: each parameter has the name and the label of the parameter of
     * the template, and the parameter type of the type of the template instance at its position.
     *
     * @param identity the identity of the template instance, see {@link IFunctionIdentityFragment#instance}
     * @param templateParameters the parameters of the template, in order
     * @param type the type of the template instance: the type of the template with the type arguments of the template
     *        instance in place of the type parameters
     * @return the reference, which has no type arguments
     */
    @Nonnull
    public static IFunctionReferenceFragment toInstance(
            @Nonnull final IFunctionIdentityFragment identity,
            @Nonnull final List<IFunctionDefinitionFragment.Parameter> templateParameters,
            @Nonnull final IFunctionType type) {
        Preconditions.checkArgument(identity.isInstance(), "the identity must be that of a template instance");
        Preconditions.checkArgument(templateParameters.size() == type.parameterTypes().size(),
                "the type of a template instance has one parameter type for each parameter of the template");
        final ImmutableList.Builder<IFunctionDefinitionFragment.Parameter> parameters = ImmutableList.builder();
        for (int i = 0; i < templateParameters.size(); i++) {
            final IFunctionDefinitionFragment.Parameter parameter = templateParameters.get(i);
            parameters.add(new IFunctionDefinitionFragment.Parameter(parameter.label().orElse(null), parameter.name(),
                    type.parameterTypes().get(i)));
        }
        return new IFunctionReferenceFragment(identity, ImmutableList.of(), parameters.build(), type.resultType(),
                ImmutableList.of(), type);
    }

    /**
     * {@return the function that the reference refers to by its fragment, or empty if the reference names the function
     * by its identity, see {@link #identity()}}
     */
    @Nonnull
    public Optional<IFunctionFragment> function() {
        return Optional.ofNullable(function);
    }

    /**
     * {@return the identity of the function that the reference names, or empty if the reference refers to the fragment
     * of the function, see {@link #function()}}
     */
    @Nonnull
    public Optional<IFunctionIdentityFragment> identity() {
        return Optional.ofNullable(identity);
    }

    /**
     * {@return the name of the function}
     */
    @Nonnull
    public String name() {
        return identity != null ? identity.name() : Objects.requireNonNull(function).name();
    }

    /**
     * {@return the type parameters of the function, in order}
     */
    @Nonnull
    public List<IGenericType> typeParameters() {
        return typeParameters;
    }

    /**
     * {@return the parameters of the function, in order, with their labels and with types in terms of the type
     * parameters}
     */
    @Nonnull
    public List<IFunctionDefinitionFragment.Parameter> parameters() {
        return parameters;
    }

    /**
     * {@return the result type of the function, in terms of the type parameters}
     */
    @Nonnull
    public IType resultType() {
        return resultType;
    }

    /**
     * {@return the types for the type parameters of the function, in order}
     */
    @Nonnull
    public List<IType> typeArguments() {
        return typeArguments;
    }

    @Nonnull
    @Override
    public IFunctionType type() {
        return type;
    }

    /**
     * Returns a reference to the same function with other type arguments, as a substitution of types gives it. The
     * reference names the function in the same way as this one.
     *
     * @param typeArguments the new type arguments, one for each type parameter of the function
     * @param type the type of the function for the new type arguments
     * @return the new reference
     */
    @Nonnull
    public IFunctionReferenceFragment withTypeArguments(@Nonnull final List<IType> typeArguments,
                                                        @Nonnull final IFunctionType type) {
        return new IFunctionReferenceFragment(function, identity, typeParameters, parameters, resultType,
                typeArguments, type);
    }

    /**
     * Returns the type of the function in terms of its type parameters.
     */
    @Nonnull
    private IFunctionType declaredType() {
        return new IFunctionType(false, parameters.stream()
                .map(IFunctionDefinitionFragment.Parameter::type)
                .collect(ImmutableList.toImmutableList()), resultType);
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitFunctionReference(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        // the fragment of a function contains its signature, but a reference by identity has a signature of its own
        return other instanceof IFunctionReferenceFragment that && hashCode() == that.hashCode()
                && Objects.equals(function, that.function) && Objects.equals(identity, that.identity)
                && typeParameters.equals(that.typeParameters) && parameters.equals(that.parameters)
                && resultType.equals(that.resultType) && typeArguments.equals(that.typeArguments)
                && type.equals(that.type);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // the hash code of the fragment of a function covers the signature, so a reference by the fragment does not
        // add the signature to its hash code
        return identity == null
                ? Objects.hash("function reference", function, typeArguments, type)
                : Objects.hash("function reference by identity", identity, typeParameters, parameters, resultType,
                        typeArguments, type);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IFunctionReferenceFragment[name=" + name() + ", typeArguments=" + typeArguments + ", type=" + type
                + "]";
    }
}
