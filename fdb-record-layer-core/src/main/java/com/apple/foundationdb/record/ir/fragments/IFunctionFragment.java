/*
 * IFunctionFragment.java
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
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * A function that a name can stand for: one that FRL-IR defines, an {@link IFunctionDefinitionFragment}, or one that
 * the runtime provides, an {@link IFunctionDeclarationFragment}. A reference to a function, an
 * {@link IFunctionReferenceFragment}, refers back to it, so that lowering finds the definition to compile, or the
 * declaration that says what to call. Either kind can be a variant of an {@link IOverloadedFunctionFragment}, see
 * {@link #variant()}.
 */
@API(API.Status.EXPERIMENTAL)
public sealed interface IFunctionFragment extends IStatementFragment
        permits IFunctionDefinitionFragment, IFunctionDeclarationFragment, IFunctionTemplateFragment {
    /**
     * How a full name writes a parameter without a label, see {@link #labels}.
     */
    @Nonnull
    String NO_LABEL = "_";

    /**
     * Returns the name of the function.
     *
     * @return the name
     */
    @Nonnull
    String name();

    /**
     * Returns the type parameters of the function.
     *
     * @return the type parameters of a generic function, in order, and an empty list otherwise
     */
    @Nonnull
    List<IGenericType> typeParameters();

    /**
     * Returns the parameters of the function.
     *
     * @return the parameters in order
     */
    @Nonnull
    List<IFunctionDefinitionFragment.Parameter> parameters();

    /**
     * Returns the result type of the function.
     *
     * @return the result type, which is {@code void} if the function does not state one
     */
    @Nonnull
    IType resultType();

    /**
     * Returns the annotations of the function, which say how the function lives outside FRL-IR.
     *
     * @return the annotations in order
     */
    @Nonnull
    List<IAnnotationFragment> annotations();

    /**
     * Returns what makes this function a variant of an overloaded function: the overloaded function and the type
     * arguments that select this variant. A call of the overloaded function that selects these type arguments calls
     * this function.
     *
     * @return the variant part, or empty if this function is not a variant
     */
    @Nonnull
    Optional<IOverloadedFunctionFragment.Variant> variant();

    /**
     * Returns the module that the function is a member of, see {@link IModuleFragment}.
     *
     * @return the module, or empty if the function is not a member of a module
     */
    @Nonnull
    Optional<IModuleFragment> module();

    /**
     * Returns the type of the function, in terms of its type parameters.
     *
     * @return a function type that is not nullable
     */
    @Nonnull
    default IFunctionType type() {
        return new IFunctionType(false, parameters().stream()
                .map(IFunctionDefinitionFragment.Parameter::type)
                .collect(ImmutableList.toImmutableList()), resultType());
    }

    /**
     * Returns the full name of the function, see {@link #fullName(String, List)}: the name and the labels of the
     * parameters, as in {@code range(low:high:)}.
     *
     * @return the full name
     */
    @Nonnull
    default String fullName() {
        return fullName(name(), labels(parameters()));
    }

    /**
     * Returns the labels of parameters as a full name writes them, see {@link #fullName(String, List)}: each label as
     * FRL-IR writes a name, and {@code _} for a parameter without a label. A label {@code _} is written in backticks,
     * {@code `_`}, so that it differs from no label. One scope can declare several functions of one name if they
     * differ in these labels.
     *
     * @param parameters the parameters, in order
     * @return the labels, one for each parameter
     */
    @Nonnull
    static ImmutableList<String> labels(@Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters) {
        return parameters.stream()
                .map(parameter -> parameter.label().map(IFunctionFragment::writeLabel).orElse(NO_LABEL))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns a label as a full name writes it, see {@link #labels}.
     *
     * @param label the label of a parameter
     * @return the label as FRL-IR writes a name, and in backticks if it is {@code _}
     */
    @Nonnull
    static String writeLabel(@Nonnull final String label) {
        return NO_LABEL.equals(label) ? "`" + NO_LABEL + "`" : ParserHelpers.writeName(label);
    }

    /**
     * Returns the full name of a function, as Swift writes it: the name, and in parentheses the label of each
     * parameter followed by a colon, with {@code _} for a parameter without a label. Examples:
     * {@code range(low:high:)}, {@code lt(_:_:)}, and {@code next()}. One scope can declare several functions of one
     * name, and their full names differ. The messages of the checker and of lowering name a function by its full name.
     *
     * @param name the name of the function
     * @param labels the labels of its parameters, as {@link #labels} gives them
     * @return the full name
     */
    @Nonnull
    static String fullName(@Nonnull final String name, @Nonnull final List<String> labels) {
        return ParserHelpers.writeName(name) + labels.stream()
                .map(label -> label + ":")
                .collect(Collectors.joining("", "(", ")"));
    }
}
