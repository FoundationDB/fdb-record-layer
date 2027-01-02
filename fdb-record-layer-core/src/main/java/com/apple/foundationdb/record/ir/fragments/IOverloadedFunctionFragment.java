/*
 * IOverloadedFunctionFragment.java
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
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * An overloaded function, {@code overloaded func add<A, B>(a: A, b: B) { … }}: a name whose variants are functions of
 * their own, one for each key of concrete type arguments. The declaration states what all variants have in common: the
 * type parameters and the parameters, with their labels. It has no body and no result type, because each variant has
 * its own implementation and its own result type, see {@link Variant}. An overloaded function can be a member of a
 * module, and its variants are members of the same module, see {@link #module()}.
 *
 * <p>The variants are in the block of the declaration. The statement is an {@link IOverloadedFunctionBlockFragment},
 * which holds this fragment and the variants. This fragment does not hold the variants, so the variant part of each
 * variant can refer to it, see {@link Variant#overloadedFunction()}, and no fragment contains itself. So this fragment
 * is not a statement of its own.</p>
 *
 * <p>A call of an overloaded function calls one of its variants. The parser selects the variant from the types of the
 * arguments and the type that the context of the call requires, so a reference to the function, an
 * {@link IFunctionReferenceFragment}, refers to the selected variant, not to this declaration.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IOverloadedFunctionFragment implements IFragment {
    @Nonnull
    private final String name;
    @Nonnull
    private final ImmutableList<IGenericType> typeParameters;
    @Nonnull
    private final ImmutableList<IFunctionDefinitionFragment.Parameter> parameters;
    @Nonnull
    private final ImmutableList<IAnnotationFragment> annotations;
    @Nullable
    private final IModuleFragment module;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates an overloaded function that is not a member of a module.
     *
     * @param name the name of the function and of its variants
     * @param typeParameters the type parameters, in order; there is at least one, because the type arguments of a
     *        variant are its key
     * @param parameters the parameters of every variant, in order, with distinct names
     * @param annotations the annotations of the declaration, in order
     */
    public IOverloadedFunctionFragment(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                                       @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                       @Nonnull final List<IAnnotationFragment> annotations) {
        this(name, typeParameters, parameters, annotations, null);
    }

    /**
     * Creates an overloaded function.
     *
     * @param name the name of the function and of its variants
     * @param typeParameters the type parameters, in order; there is at least one, because the type arguments of a
     *        variant are its key
     * @param parameters the parameters of every variant, in order, with distinct names
     * @param annotations the annotations of the declaration, in order
     * @param module the module that the function and its variants are members of, or {@code null} if it is none
     */
    public IOverloadedFunctionFragment(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                                       @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                       @Nonnull final List<IAnnotationFragment> annotations,
                                       @Nullable final IModuleFragment module) {
        this.name = Objects.requireNonNull(name);
        this.typeParameters = ImmutableList.copyOf(typeParameters);
        this.parameters = ImmutableList.copyOf(parameters);
        this.annotations = ImmutableList.copyOf(annotations);
        this.module = module;
        Preconditions.checkArgument(!this.typeParameters.isEmpty(), "an overloaded function must have type parameters");
        Preconditions.checkArgument(this.parameters.stream()
                        .map(IFunctionDefinitionFragment.Parameter::name)
                        .distinct()
                        .count() == this.parameters.size(),
                "the parameters of a function must have distinct names");
    }

    /**
     * {@return the name of the function and of its variants}
     */
    @Nonnull
    public String name() {
        return name;
    }

    /**
     * {@return the full name of the function and of its variants: the name and the labels of the parameters, as in
     * {@code add(a:b:)}, see {@link IFunctionFragment#fullName(String, List)}}
     */
    @Nonnull
    public String fullName() {
        return IFunctionFragment.fullName(name, IFunctionFragment.labels(parameters));
    }

    /**
     * {@return the type parameters, in order}
     */
    @Nonnull
    public List<IGenericType> typeParameters() {
        return typeParameters;
    }

    /**
     * {@return the parameters of every variant, in order}
     */
    @Nonnull
    public List<IFunctionDefinitionFragment.Parameter> parameters() {
        return parameters;
    }

    /**
     * {@return the annotations of the declaration, in order}
     */
    @Nonnull
    public List<IAnnotationFragment> annotations() {
        return annotations;
    }

    /**
     * {@return the module that the function and its variants are members of, or empty if it is none}
     */
    @Nonnull
    public Optional<IModuleFragment> module() {
        return Optional.ofNullable(module);
    }

    /**
     * Returns the parameters of the variant with the given type arguments: the parameters of this function, with each
     * type parameter replaced by its type argument. A variant must have exactly these parameters.
     *
     * <p>Example: for {@code overloaded func add<A, B>(a: A, b: B?)}, the type arguments {@code int} and
     * {@code bigint} give the parameters {@code a: int} and {@code b: bigint?}.</p>
     *
     * @param typeArguments one type for each type parameter, in order
     * @return the parameters of the variant, in order
     */
    @Nonnull
    public List<IFunctionDefinitionFragment.Parameter> parametersOfVariant(@Nonnull final List<IType> typeArguments) {
        Preconditions.checkArgument(typeArguments.size() == typeParameters.size(),
                "a variant has one type argument for each type parameter of its overloaded function");
        final ImmutableMap.Builder<String, IType> substitution = ImmutableMap.builder();
        for (int i = 0; i < typeParameters.size(); i++) {
            substitution.put(typeParameters.get(i).name(), typeArguments.get(i));
        }
        final Map<String, IType> typeArgumentsByName = substitution.build();
        return parameters.stream()
                .map(parameter -> new IFunctionDefinitionFragment.Parameter(parameter.label().orElse(null),
                        parameter.name(), substitute(parameter.type(), typeArgumentsByName)))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns a type with each type parameter in it replaced by its type argument. A type parameter that occurs as
     * {@code T?} becomes its type argument made nullable, as in the inference of the parser: for {@code T := int?}, it
     * is {@code int?}.
     */
    @Nonnull
    private static IType substitute(@Nonnull final IType type, @Nonnull final Map<String, IType> typeArguments) {
        if (type instanceof IGenericType genericType) {
            final IType typeArgument = typeArguments.get(genericType.name());
            if (typeArgument == null) {
                // a type parameter of a function that the overloaded function is nested in
                return type;
            }
            return genericType.isNullable() ? typeArgument.withNullability(true) : typeArgument;
        }
        if (type instanceof IArrayType arrayType) {
            return new IArrayType(arrayType.isNullable(), substitute(arrayType.elementType(), typeArguments));
        }
        if (type instanceof IRecordType recordType) {
            return new IRecordType(recordType.isNullable(), recordType.fields()
                    .stream()
                    .map(field -> new IRecordType.Field(substitute(field.type(), typeArguments), field.name(),
                            field.number()))
                    .collect(ImmutableList.toImmutableList()));
        }
        if (type instanceof IFunctionType functionType) {
            return new IFunctionType(functionType.isNullable(), functionType.parameterTypes()
                    .stream()
                    .map(parameterType -> substitute(parameterType, typeArguments))
                    .collect(ImmutableList.toImmutableList()), substitute(functionType.resultType(), typeArguments));
        }
        if (type instanceof IStreamType streamType) {
            return new IStreamType(substitute(streamType.elementType(), typeArguments));
        }
        if (type instanceof IMetaType metaType) {
            return new IMetaType(substitute(metaType.type(), typeArguments));
        }
        if (type instanceof IUnionType || type instanceof ITagType || type instanceof ITagsType) {
            return IGenericType.substitute(typeArguments, type);
        }
        return type;
    }

    /**
     * Returns whether a type contains a type parameter that is not one of the given ones. The given ones are the type
     * parameters of a variant, which can occur in its key, see {@link Variant}.
     */
    private static boolean hasTypeParameterOtherThan(@Nonnull final IType type, @Nonnull final Set<String> names) {
        if (type instanceof IGenericType genericType) {
            return !names.contains(genericType.name());
        }
        if (type instanceof IArrayType arrayType) {
            return hasTypeParameterOtherThan(arrayType.elementType(), names);
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().anyMatch(field -> hasTypeParameterOtherThan(field.type(), names));
        }
        if (type instanceof IFunctionType functionType) {
            return functionType.parameterTypes()
                    .stream()
                    .anyMatch(parameterType -> hasTypeParameterOtherThan(parameterType, names))
                    || hasTypeParameterOtherThan(functionType.resultType(), names);
        }
        if (type instanceof IStreamType streamType) {
            return hasTypeParameterOtherThan(streamType.elementType(), names);
        }
        if (type instanceof IMetaType metaType) {
            return hasTypeParameterOtherThan(metaType.type(), names);
        }
        if (type instanceof IUnionType || type instanceof ITagType || type instanceof ITagsType) {
            return IGenericType.parts(type).stream().anyMatch(part -> hasTypeParameterOtherThan(part, names));
        }
        return false;
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IOverloadedFunctionFragment that && hashCode() == that.hashCode()
                && name.equals(that.name)
                && typeParameters.equals(that.typeParameters) && parameters.equals(that.parameters)
                && annotations.equals(that.annotations) && Objects.equals(module, that.module);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("overloaded function", name, typeParameters, parameters, annotations, module);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IOverloadedFunctionFragment[name=" + name + ", typeParameters=" + typeParameters + ", parameters="
                + parameters + ", annotations=" + annotations + ", module=" + module + "]";
    }

    /**
     * What makes a function a variant of an overloaded function: the overloaded function, and the type arguments that
     * select the variant, its key. A variant is an {@link IFunctionDefinitionFragment}, an
     * {@link IFunctionDeclarationFragment}, or an {@link IFunctionTemplateFragment} that holds such a part, see
     * {@link IFunctionFragment#variant()}. None of the type arguments is {@code void}. The function has the type
     * parameters of the variant, and its parameters are those of the overloaded function for its type arguments, see
     * {@link IOverloadedFunctionFragment#parametersOfVariant}. The result type and the implementation belong to the
     * function.
     *
     * <p>Example: {@code variant <int, bigint> -> bigint { … }} in the block of
     * {@code overloaded func add<A, B>(a: A, b: B)} is the variant with the key {@code <int, bigint>}. Its parameters
     * are {@code a: int} and {@code b: bigint}.</p>
     *
     * <p>A variant with type parameters has a pattern key: the key contains the type parameters of the variant, and
     * no other type parameters. A call fits the key if the type parameters of the variant can stand for types that make
     * the key the type arguments of the call. Example: {@code variant<T> <[T], [T]> -> int} in the block of
     * {@code overloaded func compare<A, B>(_ a: A, _ b: B)} is the variant for two arrays of the same element type,
     * and a call with two {@code [string?]} arrays binds {@code T} to {@code string?}. Each type parameter of the
     * variant must occur in the key, so that the key of a call binds it. A variant without type parameters has a
     * concrete key. No list of type arguments fits the keys of two variants of one overloaded function, see
     * {@link #overlaps}.</p>
     */
    public static final class Variant implements IFragment {
        @Nonnull
        private final IOverloadedFunctionFragment overloadedFunction;
        @Nonnull
        private final ImmutableList<IGenericType> typeParameters;
        @Nonnull
        private final ImmutableList<IType> typeArguments;
        @Nonnull
        private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

        /**
         * Creates the variant part of a function with a concrete key.
         *
         * @param overloadedFunction the overloaded function that the function is a variant of
         * @param typeArguments the key of the variant: one concrete type for each type parameter of the overloaded
         *        function, in order; a type parameter that occurs as {@code A?} in the parameters of the overloaded
         *        function cannot have a nullable one, see {@link IGenericType#checkNotNullableTwice}
         */
        public Variant(@Nonnull final IOverloadedFunctionFragment overloadedFunction,
                       @Nonnull final List<IType> typeArguments) {
            this(overloadedFunction, ImmutableList.of(), typeArguments);
        }

        /**
         * Creates the variant part of a function.
         *
         * @param overloadedFunction the overloaded function that the function is a variant of
         * @param typeParameters the type parameters of the variant, which are the type parameters of the function, with
         *        distinct names; empty for a concrete key
         * @param typeArguments the key of the variant: one type for each type parameter of the overloaded function, in
         *        order, which contains no type parameters other than those of the variant; each type parameter of the
         *        variant must occur in it; a type parameter that occurs as {@code A?} in the parameters of the
         *        overloaded function cannot have a nullable one, see {@link IGenericType#checkNotNullableTwice}
         */
        public Variant(@Nonnull final IOverloadedFunctionFragment overloadedFunction,
                       @Nonnull final List<IGenericType> typeParameters, @Nonnull final List<IType> typeArguments) {
            this.overloadedFunction = Objects.requireNonNull(overloadedFunction);
            this.typeParameters = ImmutableList.copyOf(typeParameters);
            this.typeArguments = ImmutableList.copyOf(typeArguments);
            Preconditions.checkArgument(this.typeArguments.size() == overloadedFunction.typeParameters().size(),
                    "a variant has one type argument for each type parameter of its overloaded function");
            final ImmutableSet<String> names = this.typeParameters.stream()
                    .map(IGenericType::name)
                    .collect(ImmutableSet.toImmutableSet());
            Preconditions.checkArgument(names.size() == this.typeParameters.size(),
                    "the type parameters of a function must have distinct names");
            Preconditions.checkArgument(this.typeArguments.stream()
                            .noneMatch(typeArgument -> typeArgument.isVoid()
                                    || hasTypeParameterOtherThan(typeArgument, names)),
                    this.typeParameters.isEmpty()
                            ? "the type arguments of a variant are concrete types that are not void"
                            : "the type arguments of a variant are not void, and they contain no type parameters "
                                    + "other than those of the variant");
            Preconditions.checkArgument(names.stream()
                            .allMatch(name -> this.typeArguments.stream()
                                    .anyMatch(typeArgument -> IGenericType.occursIn(name, typeArgument))),
                    "each type parameter of a variant must occur in its type arguments");
            IGenericType.checkNotNullableTwice(overloadedFunction.typeParameters(), this.typeArguments,
                    overloadedFunction.parameters()
                            .stream()
                            .map(IFunctionDefinitionFragment.Parameter::type)
                            .collect(ImmutableList.toImmutableList()));
        }

        /**
         * {@return the overloaded function that the function is a variant of}
         */
        @Nonnull
        public IOverloadedFunctionFragment overloadedFunction() {
            return overloadedFunction;
        }

        /**
         * {@return the key of the variant: one concrete type for each type parameter of the overloaded function}
         */
        @Nonnull
        public List<IType> typeArguments() {
            return typeArguments;
        }

        /**
         * {@return the type parameters of the variant, which its key contains, and which are empty for a concrete key}
         */
        @Nonnull
        public List<IGenericType> typeParameters() {
            return typeParameters;
        }

        /**
         * Returns the variant part of a template instance of this variant: the key with the given types in place of the
         * type parameters of the variant, which is a concrete key.
         *
         * <p>Example: for the key {@code <[T], [T]>} and {@code T := int}, the template instance has the key
         * {@code <[int], [int]>}.</p>
         *
         * @param typeArguments one concrete type for each type parameter of the variant, in order
         * @return the variant part with the concrete key
         */
        @Nonnull
        public Variant instance(@Nonnull final List<IType> typeArguments) {
            Preconditions.checkArgument(typeArguments.size() == typeParameters.size(),
                    "a template instance of a variant needs one type for each type parameter of the variant");
            final ImmutableMap.Builder<String, IType> substitution = ImmutableMap.builder();
            for (int i = 0; i < typeParameters.size(); i++) {
                substitution.put(typeParameters.get(i).name(), typeArguments.get(i));
            }
            final Map<String, IType> arguments = substitution.build();
            return new Variant(overloadedFunction, this.typeArguments.stream()
                    .map(typeArgument -> IGenericType.substitute(arguments, typeArgument))
                    .collect(ImmutableList.toImmutableList()));
        }

        /**
         * Returns whether one list of type arguments fits the keys of this variant and of another variant. A type
         * parameter of a variant can stand for each type, also a nullable one; every other part of the two keys must
         * be the same, also in its nullability. So {@code <[T]>} and {@code <[int]>} overlap, with {@code T := int},
         * but {@code <[T]>} and {@code <[T]?>} do not, since a type argument is either a nullable array or not. Two
         * concrete keys overlap if they are equal.
         *
         * @param other the other variant, of the same overloaded function
         * @return whether the two keys overlap
         */
        public boolean overlaps(@Nonnull final Variant other) {
            return VariantKeys.overlap(typeParameters, typeArguments, other.typeParameters, other.typeArguments);
        }

        /**
         * Checks that a function with the given signature can be this variant. The function must have the name of
         * the overloaded function, the type parameters of this variant, and the parameters of the overloaded function
         * for the type arguments of this variant, with the same names and labels.
         *
         * @param name the name of the function
         * @param typeParameters the type parameters of the function
         * @param parameters the parameters of the function, in order
         */
        void checkSignature(@Nonnull final String name, @Nonnull final List<IGenericType> typeParameters,
                            @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters) {
            Preconditions.checkArgument(name.equals(overloadedFunction.name())
                            && typeParameters.equals(this.typeParameters),
                    this.typeParameters.isEmpty()
                            ? "a variant has the name of its overloaded function and no type parameters of its own"
                            : "a variant has the name of its overloaded function and the type parameters of its key");
            Preconditions.checkArgument(parameters.equals(overloadedFunction.parametersOfVariant(typeArguments)),
                    "a variant has the parameters of its overloaded function, with its type arguments in place of the "
                            + "type parameters");
        }

        /**
         * Checks that a function that is this variant is a member of the module of the overloaded function, or of no
         * module if the overloaded function is not a member of one.
         *
         * @param module the module that the function is a member of, or {@code null} if it is none
         */
        void checkModule(@Nullable final IModuleFragment module) {
            Preconditions.checkArgument(Objects.equals(module, overloadedFunction.module),
                    "a variant is a member of the module of its overloaded function");
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            return other instanceof Variant that && hashCode() == that.hashCode()
                    && overloadedFunction.equals(that.overloadedFunction)
                    && typeParameters.equals(that.typeParameters) && typeArguments.equals(that.typeArguments);
        }

        @Override
        public int hashCode() {
            return hashCodeSupplier.get();
        }

        private int computeHashCode() {
            // a concrete key keeps the hash code that it had before variants had type parameters, so that stable hash
            // codes of programs without pattern keys stay the same
            return typeParameters.isEmpty()
                    ? Objects.hash("variant", overloadedFunction, typeArguments)
                    : Objects.hash("variant", overloadedFunction, typeParameters, typeArguments);
        }

        @Nonnull
        @Override
        public String toString() {
            return "Variant[overloadedFunction=" + overloadedFunction.name() + ", typeParameters=" + typeParameters
                    + ", typeArguments=" + typeArguments + "]";
        }
    }
}
