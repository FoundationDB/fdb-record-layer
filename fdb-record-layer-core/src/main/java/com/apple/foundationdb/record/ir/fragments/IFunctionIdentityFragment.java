/*
 * IFunctionIdentityFragment.java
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
 * The identity of a function that FRL-IR defines, which a reference names instead of the fragment of the function,
 * see {@link IFunctionReferenceFragment}. The table of definitions of the program maps each identity to the
 * definition, see {@link IProgramFragment#definitions()}.
 *
 * <p>A reference can name a function by its identity before the definition of the function exists: a template
 * instance can refer to itself from its own body.</p>
 *
 * <p>An identity has five parts: the fully qualified name of the module of the function, or none outside a module;
 * the name of the function; the labels of its parameters, see {@link IFunctionFragment#labels}; the key of the
 * function if it is a variant; and the type arguments if it is a template instance. These parts identify one
 * function, because the checker allows a function with an identity only where they are unique:</p>
 *
 * <ul>
 *     <li>A module has one member of a full name, the name with the labels, an overloaded function has one variant of
 *     a key, and a module belongs to one file.</li>
 *     <li>The top level of a program declares a full name only once. A block cannot declare an overloaded function or
 *     a template, and a variant is in the block of its overloaded function. So each variant and each template is at
 *     the top level of a program or in a module.</li>
 *     <li>A file of a library declares overloaded functions, variants, and templates only in modules. So two files of
 *     a library, or a file and a script, cannot declare two functions with the same identity.</li>
 * </ul>
 *
 * <p>The identity is a value: two identities are equal if their parts are equal. {@link #equals} compares the hash
 * codes first, which are memoized, and then the parts. No part is a fragment, so no part is compared as an
 * object.</p>
 *
 * <p>The identity of a template instance is the identity of its template, together with the type arguments of the
 * template instance, see {@link #instance}. Example: the template instance of {@code variant<T> <T?> -> int} in the
 * block of {@code overloaded func q<A>(_ x: A)} for {@code int} is the function {@code q} outside a module, with the
 * key {@code T?} and the type argument {@code int}.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IFunctionIdentityFragment implements IFragment {
    @Nullable
    private final ImmutableList<String> module;
    @Nonnull
    private final String name;
    @Nonnull
    private final ImmutableList<String> labels;
    @Nonnull
    private final ImmutableList<IType> key;
    @Nonnull
    private final ImmutableList<IType> typeArguments;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    private IFunctionIdentityFragment(@Nullable final ImmutableList<String> module, @Nonnull final String name,
                                      @Nonnull final ImmutableList<String> labels,
                                      @Nonnull final ImmutableList<IType> key,
                                      @Nonnull final ImmutableList<IType> typeArguments) {
        this.module = module;
        this.name = Objects.requireNonNull(name);
        this.labels = labels;
        this.key = key;
        this.typeArguments = typeArguments;
    }

    /**
     * Returns whether a reference names a function by its identity: a function that FRL-IR defines and that is a
     * member of a module, a variant, or a template. A reference names each other function by its fragment: an extern
     * function, which has no definition, and a function outside a module that is neither a variant nor a template.
     *
     * @param function the function
     * @return whether the identity of the function names it, see {@link #of}
     */
    public static boolean isNamedByIdentity(@Nonnull final IFunctionFragment function) {
        return !(function instanceof IFunctionDeclarationFragment)
                && (function.module().isPresent() || function.variant().isPresent()
                            || function instanceof IFunctionTemplateFragment);
    }

    /**
     * Returns the identity of a function that a reference names by its identity, see {@link #isNamedByIdentity}. For a
     * template, this is the identity of the template, whose template instances extend it with their type arguments, see
     * {@link #instance}.
     *
     * @param function the function
     * @return the identity
     * @throws IllegalArgumentException if a reference names the function by its fragment
     */
    @Nonnull
    public static IFunctionIdentityFragment of(@Nonnull final IFunctionFragment function) {
        Preconditions.checkArgument(isNamedByIdentity(function), "only a function that FRL-IR defines and that is a "
                + "member of a module, a variant, or a template has an identity");
        return of(function.module().orElse(null), function.name(), function.parameters(), function.variant()
                .map(IOverloadedFunctionFragment.Variant::typeArguments)
                .orElse(ImmutableList.of()));
    }

    /**
     * Returns the identity of a function from its parts: the identity that {@link #of(IFunctionFragment)} gives for
     * the function. The checker needs it for a member of a module whose body it has not checked yet, so that the
     * definition of the function does not exist yet.
     *
     * @param module the module of the function, or {@code null} for a function outside a module
     * @param name the name of the function
     * @param parameters the parameters of the function, whose labels are a part of the identity
     * @param key the key of a variant, or empty for a function that is not a variant
     * @return the identity
     */
    @Nonnull
    public static IFunctionIdentityFragment of(@Nullable final IModuleFragment module, @Nonnull final String name,
                                               @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                               @Nonnull final List<IType> key) {
        return new IFunctionIdentityFragment(module == null ? null : module.fullyQualifiedName(), name,
                IFunctionFragment.labels(parameters), ImmutableList.copyOf(key), ImmutableList.of());
    }

    /**
     * Returns the identity of the template instance of this template for type arguments: this identity, with the type
     * arguments.
     *
     * @param typeArguments one concrete type for each type parameter of the template, in order
     * @return the identity of the template instance
     * @throws IllegalArgumentException if this identity is already that of a template instance, or if there are no type
     *         arguments, since a template has at least one type parameter
     */
    @Nonnull
    public IFunctionIdentityFragment instance(@Nonnull final List<IType> typeArguments) {
        Preconditions.checkArgument(this.typeArguments.isEmpty(), "a template instance is not a template");
        Preconditions.checkArgument(!typeArguments.isEmpty(), "a template has at least one type parameter");
        return new IFunctionIdentityFragment(module, name, labels, key, ImmutableList.copyOf(typeArguments));
    }

    /**
     * {@return the fully qualified name of the module, as {@link IModuleFragment#fullyQualifiedName} gives it, or empty
     * if the function is not a member of a module}
     */
    @Nonnull
    public Optional<List<String>> module() {
        return Optional.ofNullable(module);
    }

    /**
     * {@return the name of the function}
     */
    @Nonnull
    public String name() {
        return name;
    }

    /**
     * {@return the labels of the parameters of the function, as a full name writes them, see
     * {@link IFunctionFragment#labels}}
     */
    @Nonnull
    public List<String> labels() {
        return labels;
    }

    /**
     * {@return the full name of the function: its name and the labels of its parameters, as in {@code f(x:)}, see
     * {@link IFunctionFragment#fullName(String, List)}}
     */
    @Nonnull
    public String fullName() {
        return IFunctionFragment.fullName(name, labels);
    }

    /**
     * {@return the key of a variant, which is a pattern key for a variant with type parameters, or empty if the
     * function is not a variant}
     */
    @Nonnull
    public List<IType> key() {
        return key;
    }

    /**
     * {@return the type arguments of a template instance, in order, or empty if this is not the identity of a template
     * instance}
     */
    @Nonnull
    public List<IType> typeArguments() {
        return typeArguments;
    }

    /**
     * {@return whether this is the identity of a template instance, see {@link #instance}}
     */
    public boolean isInstance() {
        return !typeArguments.isEmpty();
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        // the hash codes are memoized: if they differ, the identities differ, and the parts are not compared
        return other instanceof IFunctionIdentityFragment that && hashCode() == that.hashCode()
                && Objects.equals(module, that.module) && name.equals(that.name) && labels.equals(that.labels)
                && key.equals(that.key) && typeArguments.equals(that.typeArguments);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("function identity", module, name, labels, key, typeArguments);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IFunctionIdentityFragment[module=" + (module == null ? "none" : module) + ", name=" + name
                + ", labels=" + labels + ", key=" + key + ", typeArguments=" + typeArguments + "]";
    }
}
