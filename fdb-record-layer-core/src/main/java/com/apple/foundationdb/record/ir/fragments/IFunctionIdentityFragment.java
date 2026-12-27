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
 * instance can refer to itself from its own body. An identity has one of three owners:</p>
 *
 * <ul>
 *     <li>A member of a module: the fully qualified name of the module, the name of the function, and the key of the
 *     function if it is a variant. A module has one member of a name, and one variant of a key.</li>
 *     <li>A variant outside a module: the overloaded function and the key of the variant. The overloaded function is
 *     declared before its variants, and no two variants of one overloaded function have the same key.</li>
 *     <li>A template outside a module that is not a variant: the template itself.</li>
 * </ul>
 *
 * <p>Outside a module, a name does not identify a function: a body can declare a name again, and two files can each
 * declare a function of the same name that only the file can use. So the identity compares the overloaded function
 * or the template as the same object, as two templates are equal only if they are the same object, see
 * {@link IFunctionTemplateFragment}. Its hash code comes from their hash codes, which are stable.</p>
 *
 * <p>The identity of a template instance is the identity of its template, together with the type arguments of the
 * instance, see {@link #instance}. Example: the instance of {@code variant<T> func q<T?>(_ x: T?) -> int} for
 * {@code int} is the overloaded function {@code q}, the key {@code T?}, and the type argument {@code int}.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IFunctionIdentityFragment implements IFragment {
    @Nullable
    private final ImmutableList<String> module;
    @Nullable
    private final IOverloadedFunctionFragment overloadedFunction;
    @Nullable
    private final IFunctionTemplateFragment template;
    @Nonnull
    private final String name;
    @Nonnull
    private final ImmutableList<IType> key;
    @Nonnull
    private final ImmutableList<IType> typeArguments;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    private IFunctionIdentityFragment(@Nullable final ImmutableList<String> module,
                                      @Nullable final IOverloadedFunctionFragment overloadedFunction,
                                      @Nullable final IFunctionTemplateFragment template, @Nonnull final String name,
                                      @Nonnull final ImmutableList<IType> key,
                                      @Nonnull final ImmutableList<IType> typeArguments) {
        this.module = module;
        this.overloadedFunction = overloadedFunction;
        this.template = template;
        this.name = Objects.requireNonNull(name);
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
     * template, this is the identity of the template, whose instances extend it with their type arguments, see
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
        final ImmutableList<IType> key = function.variant()
                .map(variant -> ImmutableList.copyOf(variant.typeArguments()))
                .orElse(ImmutableList.of());
        final Optional<IModuleFragment> module = function.module();
        if (module.isPresent()) {
            return new IFunctionIdentityFragment(module.get().fullyQualifiedName(), null, null, function.name(), key,
                    ImmutableList.of());
        }
        final Optional<IOverloadedFunctionFragment.Variant> variant = function.variant();
        if (variant.isPresent()) {
            return new IFunctionIdentityFragment(null, variant.get().overloadedFunction(), null, function.name(), key,
                    ImmutableList.of());
        }
        return new IFunctionIdentityFragment(null, null, (IFunctionTemplateFragment)function, function.name(), key,
                ImmutableList.of());
    }

    /**
     * Returns the identity of the instance of this template for type arguments: this identity, with the type
     * arguments.
     *
     * @param typeArguments one concrete type for each type parameter of the template, in order
     * @return the identity of the instance
     * @throws IllegalArgumentException if this identity is already that of an instance, or if there are no type
     *         arguments, since a template has at least one type parameter
     */
    @Nonnull
    public IFunctionIdentityFragment instance(@Nonnull final List<IType> typeArguments) {
        Preconditions.checkArgument(this.typeArguments.isEmpty(), "an instance of a template is not a template");
        Preconditions.checkArgument(!typeArguments.isEmpty(), "a template has at least one type parameter");
        return new IFunctionIdentityFragment(module, overloadedFunction, template, name, key,
                ImmutableList.copyOf(typeArguments));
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
     * {@return the overloaded function of a variant outside a module, or empty for another function}
     */
    @Nonnull
    public Optional<IOverloadedFunctionFragment> overloadedFunction() {
        return Optional.ofNullable(overloadedFunction);
    }

    /**
     * {@return the template outside a module that is not a variant, or empty for another function}
     */
    @Nonnull
    public Optional<IFunctionTemplateFragment> template() {
        return Optional.ofNullable(template);
    }

    /**
     * {@return the name of the function}
     */
    @Nonnull
    public String name() {
        return name;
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
        // the overloaded function and the template are compared as objects, see the class comment
        return other instanceof IFunctionIdentityFragment that && Objects.equals(module, that.module)
                && overloadedFunction == that.overloadedFunction && template == that.template
                && name.equals(that.name) && key.equals(that.key) && typeArguments.equals(that.typeArguments);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("function identity", module, overloadedFunction, template, name, key, typeArguments);
    }

    @Nonnull
    @Override
    public String toString() {
        final String owner;
        if (module != null) {
            owner = "module=" + module;
        } else if (overloadedFunction != null) {
            owner = "overloadedFunction=" + overloadedFunction.name();
        } else {
            owner = "template=" + Objects.requireNonNull(template).name();
        }
        return "IFunctionIdentityFragment[" + owner + ", name=" + name + ", key=" + key + ", typeArguments="
                + typeArguments + "]";
    }
}
