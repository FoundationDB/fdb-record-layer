/*
 * ITypeAliasFragment.java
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
import com.google.common.collect.ImmutableMap;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A type alias, {@code typealias row = record<id: bigint>}: a name for a type, as in Swift. The alias is not a type of
 * its own: a type that names the alias is parsed as the type that the alias stands for, so no type of a fragment refers
 * to an alias, and a value of type {@code row} is a value of the record type. The alias remains a statement of the
 * block that declares it, as in the text of the program. An alias can be a member of a module, see
 * {@link #module()}.
 *
 * <p>A type alias can have type parameters, {@code typealias pair<T> = record<first: T, second: T>}, as a generic type
 * alias of Swift can. A type that names such an alias gives a type argument for each type parameter, {@code pair<int>},
 * and it stands for the type of the alias with the type arguments in place of the type parameters, see
 * {@link #instantiate}. A use without the type arguments is an error, because FRL-IR does not infer the type arguments
 * of a type. Each type parameter must occur in the type, because a type parameter that does not occur would have no
 * effect.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class ITypeAliasFragment implements IStatementFragment {
    @Nonnull
    private static final String TYPE_ARGUMENTS =
            "a type that names a type alias gives one type argument for each type parameter of the alias";
    @Nonnull
    private static final String NULLABLE_TWICE = "a type argument cannot be nullable where its type parameter occurs "
            + "as T? in the type of the alias, since that type would be nullable twice";

    @Nonnull
    private final String name;
    @Nonnull
    private final ImmutableList<IGenericType> typeParameters;
    @Nonnull
    private final IType type;
    @Nullable
    private final IModuleFragment module;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a type alias that is not a member of a module.
     *
     * @param name the name of the alias
     * @param type the type that the alias stands for
     */
    public ITypeAliasFragment(@Nonnull final String name, @Nonnull final IType type) {
        this(name, type, null);
    }

    /**
     * Creates a type alias.
     *
     * @param name the name of the alias
     * @param type the type that the alias stands for
     * @param module the module that the alias is a member of, or {@code null} if it is none
     */
    public ITypeAliasFragment(@Nonnull final String name, @Nonnull final IType type,
                              @Nullable final IModuleFragment module) {
        this(name, ImmutableList.of(), type, module);
    }

    /**
     * Creates a type alias that can have type parameters.
     *
     * @param name the name of the alias
     * @param typeParameters the type parameters of the alias, in order, which must have distinct names, be written
     *        without a {@code ?}, and each occur in the type; none for an alias that is not generic
     * @param type the type that the alias stands for, in terms of its type parameters
     * @param module the module that the alias is a member of, or {@code null} if it is none
     */
    public ITypeAliasFragment(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                              @Nonnull final IType type, @Nullable final IModuleFragment module) {
        this.name = Objects.requireNonNull(name);
        this.typeParameters = ImmutableList.copyOf(typeParameters);
        this.type = Objects.requireNonNull(type);
        this.module = module;
        ParserHelpers.checkWritableName(name);
        Preconditions.checkArgument(
                this.typeParameters.stream().map(IGenericType::name).distinct().count() == this.typeParameters.size(),
                "duplicate type parameter");
        Preconditions.checkArgument(this.typeParameters.stream().noneMatch(IGenericType::isNullable),
                "a type parameter is declared without a ?");
        Preconditions.checkArgument(this.typeParameters
                        .stream()
                        .allMatch(typeParameter -> IGenericType.occursIn(typeParameter.name(), type)),
                "each type parameter of a type alias must occur in its type");
    }

    /**
     * {@return the name of the alias}
     */
    @Nonnull
    public String name() {
        return name;
    }

    /**
     * {@return the type parameters of the alias, in order, which are none for an alias that is not generic}
     */
    @Nonnull
    public List<IGenericType> typeParameters() {
        return typeParameters;
    }

    /**
     * {@return the type that the alias stands for, in terms of its type parameters for a generic alias}
     */
    @Nonnull
    public IType type() {
        return type;
    }

    /**
     * Returns the type that a type naming this alias stands for: the type of the alias, with each type argument in
     * place of its type parameter. A type parameter that occurs as {@code T?} becomes the nullable type of its
     * argument, so its argument cannot be nullable, as for the type arguments of a function, see
     * {@link IGenericType#checkNotNullableTwice}. An alias that is not generic takes no type arguments, and it stands
     * for its type.
     *
     * @param typeArguments the type arguments, one for each type parameter, in order
     * @return the type with the type arguments
     * @throws IllegalArgumentException if the number of type arguments is not the number of type parameters, or if a
     *         type parameter that occurs as {@code T?} has a nullable type argument
     */
    @Nonnull
    public IType instantiate(@Nonnull final List<IType> typeArguments) {
        Preconditions.checkArgument(typeArguments.size() == typeParameters.size(), TYPE_ARGUMENTS);
        if (typeParameters.isEmpty()) {
            return type;
        }
        IGenericType.checkNotNullableTwice(typeParameters, typeArguments, ImmutableList.of(type), NULLABLE_TWICE);
        final ImmutableMap.Builder<String, IType> arguments = ImmutableMap.builder();
        for (int i = 0; i < typeParameters.size(); i++) {
            arguments.put(typeParameters.get(i).name(), typeArguments.get(i));
        }
        return IGenericType.substitute(arguments.build(), type);
    }

    /**
     * {@return the module that the alias is a member of, or empty if it is none}
     */
    @Nonnull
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
        return other instanceof ITypeAliasFragment that && hashCode() == that.hashCode()
                && name.equals(that.name) && typeParameters.equals(that.typeParameters) && type.equals(that.type)
                && Objects.equals(module, that.module);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // an alias without type parameters keeps the hash code that it had before an alias could have them
        return typeParameters.isEmpty()
                ? Objects.hash("type alias", name, type, module)
                : Objects.hash("generic type alias", name, typeParameters, type, module);
    }

    @Nonnull
    @Override
    public String toString() {
        return "ITypeAliasFragment[name=" + name
                + (typeParameters.isEmpty() ? "" : ", typeParameters=" + typeParameters)
                + ", type=" + type + ", module=" + module + "]";
    }
}
