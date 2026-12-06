/*
 * TypeSubstitution.java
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

package com.apple.foundationdb.record.ir.lowering;

import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import javax.annotation.Nonnull;
import java.util.List;

/**
 * The substitution of the type arguments of a reference to a generic function for the type parameters of the
 * function, in a type and in the code of the body of the function. Lowering uses it for each copy of the body, so that
 * the copy has the concrete types of its reference. A type parameter {@code T} that occurs as {@code T?} becomes the
 * nullable type of its argument; checking makes sure that the argument is not nullable then.
 *
 * <p>The rewriting rebuilds each fragment that holds a type, and each fragment around it, see
 * {@link FragmentRewriter}. A fragment without type parameters stays the same object. The declarations in the body stay
 * as they are, because they do not run.</p>
 */
final class TypeSubstitution extends FragmentRewriter {
    /**
     * The type argument of each type parameter, by the name of the type parameter.
     */
    @Nonnull
    private final ImmutableMap<String, IType> arguments;

    private TypeSubstitution(@Nonnull final ImmutableMap<String, IType> arguments) {
        this.arguments = arguments;
    }

    /**
     * Creates the substitution of type arguments for type parameters.
     *
     * @param typeParameters the type parameters of a function
     * @param typeArguments the type arguments of a reference to the function, one for each type parameter, in order
     * @return the substitution
     */
    @Nonnull
    static TypeSubstitution of(@Nonnull final List<IGenericType> typeParameters,
                               @Nonnull final List<IType> typeArguments) {
        Preconditions.checkArgument(typeParameters.size() == typeArguments.size(),
                "a reference gives each type parameter of its function a type argument");
        final ImmutableMap.Builder<String, IType> arguments = ImmutableMap.builder();
        for (int i = 0; i < typeParameters.size(); i++) {
            arguments.put(typeParameters.get(i).name(), typeArguments.get(i));
        }
        return new TypeSubstitution(arguments.build());
    }

    /**
     * Returns a type with the type arguments in place of the type parameters.
     *
     * @param type the type
     * @return the type with the type arguments, or the type itself if it has no type parameter of the substitution
     */
    @Nonnull
    IType substitute(@Nonnull final IType type) {
        if (arguments.isEmpty()) {
            return type;
        }
        if (type instanceof IGenericType genericType) {
            final IType argument = arguments.get(genericType.name());
            if (argument == null) {
                return type;
            }
            return genericType.isNullable() ? argument.withNullability(true) : argument;
        }
        if (type instanceof IArrayType arrayType) {
            final IType elementType = substitute(arrayType.elementType());
            return elementType == arrayType.elementType() ? type : new IArrayType(arrayType.isNullable(), elementType);
        }
        if (type instanceof IRecordType recordType) {
            final ImmutableList<IRecordType.Field> fields = recordType.fields()
                    .stream()
                    .map(field -> {
                        final IType fieldType = substitute(field.type());
                        return fieldType == field.type()
                                ? field
                                : new IRecordType.Field(fieldType, field.name(), field.number());
                    })
                    .collect(ImmutableList.toImmutableList());
            return sameObjects(fields, recordType.fields()) ? type : new IRecordType(recordType.isNullable(), fields);
        }
        if (type instanceof IFunctionType functionType) {
            final ImmutableList<IType> parameterTypes = substitute(functionType.parameterTypes());
            final IType resultType = substitute(functionType.resultType());
            return sameObjects(parameterTypes, functionType.parameterTypes()) && resultType == functionType.resultType()
                    ? type
                    : new IFunctionType(functionType.isNullable(), parameterTypes, resultType);
        }
        if (type instanceof IStreamType streamType) {
            final IType elementType = substitute(streamType.elementType());
            return elementType == streamType.elementType() ? type : new IStreamType(elementType);
        }
        if (type instanceof IMetaType metaType) {
            final IType typeArgument = substitute(metaType.type());
            return typeArgument == metaType.type() ? type : new IMetaType(typeArgument);
        }
        // a primitive type, a vector type, an enum type, and an extern type have no type parameters
        return type;
    }

    @Nonnull
    private ImmutableList<IType> substitute(@Nonnull final List<IType> types) {
        return types.stream().map(this::substitute).collect(ImmutableList.toImmutableList());
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteLiteral(@Nonnull final ILiteralFragment literal) {
        final IType type = substitute(literal.type());
        return type == literal.type() ? literal : new ILiteralFragment(literal.value(), type);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
        final IType type = substitute(reference.type());
        return type == reference.type() ? reference : new IVariableReferenceFragment(reference.name(), type);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
        final ImmutableList<IType> typeArguments = substitute(reference.typeArguments());
        final IType type = substitute(reference.type());
        return sameObjects(typeArguments, reference.typeArguments()) && type == reference.type()
                ? reference
                : new IFunctionReferenceFragment(reference.function(), typeArguments, (IFunctionType)type);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteMetaConstructor(@Nonnull final IMetaConstructorFragment constructor) {
        final IType typeArgument = substitute(constructor.typeArgument());
        return typeArgument == constructor.typeArgument() ? constructor : new IMetaConstructorFragment(typeArgument);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteArrayConstructor(@Nonnull final IArrayConstructorFragment constructor) {
        final IType type = substitute(constructor.type());
        final List<IExpressionFragment> elements = rewriteExpressions(constructor.elements());
        return type == constructor.type() && sameObjects(elements, constructor.elements())
                ? constructor
                : new IArrayConstructorFragment((IArrayType)type, elements);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteClosure(@Nonnull final IClosureFragment closure) {
        final ImmutableList<IClosureFragment.Parameter> parameters = closure.parameters()
                .stream()
                .map(parameter -> {
                    final IType type = substitute(parameter.type());
                    return type == parameter.type()
                            ? parameter
                            : new IClosureFragment.Parameter(parameter.name(), type);
                })
                .collect(ImmutableList.toImmutableList());
        final IType resultType = substitute(closure.resultType());
        final IBlockFragment body = rewriteBlock(closure.body());
        return sameObjects(parameters, closure.parameters()) && resultType == closure.resultType()
                && body == closure.body()
                ? closure
                : new IClosureFragment(parameters, resultType, body);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteStreamBlock(@Nonnull final IStreamBlockFragment streamBlock) {
        final IType elementType = substitute(streamBlock.elementType());
        final IBlockFragment body = rewriteBlock(streamBlock.body());
        return elementType == streamBlock.elementType() && body == streamBlock.body()
                ? streamBlock
                : new IStreamBlockFragment(elementType, body);
    }

    /**
     * Returns whether two lists hold the same objects at the same positions, as the rebuilds of
     * {@link FragmentRewriter} compare children.
     */
    private static boolean sameObjects(@Nonnull final List<?> rewritten, @Nonnull final List<?> original) {
        if (rewritten.size() != original.size()) {
            return false;
        }
        for (int i = 0; i < rewritten.size(); i++) {
            if (rewritten.get(i) != original.get(i)) {
                return false;
            }
        }
        return true;
    }
}
