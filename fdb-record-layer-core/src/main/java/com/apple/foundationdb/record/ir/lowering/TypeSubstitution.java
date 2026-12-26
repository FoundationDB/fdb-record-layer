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
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.ITagType;
import com.apple.foundationdb.record.ir.fragments.ITagsConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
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
        return IGenericType.substitute(arguments, type);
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
    protected IExpressionFragment rewriteTagConstructor(@Nonnull final ITagConstructorFragment constructor) {
        final IType type = substitute(constructor.type());
        return type == constructor.type()
                ? constructor
                : new ITagConstructorFragment((ITagType)type, constructor.tag().orElse(null));
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteTagsConstructor(@Nonnull final ITagsConstructorFragment constructor) {
        final IType type = substitute(constructor.type());
        return type == constructor.type() ? constructor : new ITagsConstructorFragment((ITagsType)type, constructor.tags());
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteLet(@Nonnull final ILetFragment let) {
        final IType type = substitute(let.type());
        final IExpressionFragment expression = rewriteExpression(let.expression());
        return type == let.type() && expression == let.expression()
                ? let
                : new ILetFragment(let.name(), type, expression);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteVar(@Nonnull final IVarFragment var) {
        final IType type = substitute(var.type());
        final IExpressionFragment expression = rewriteExpression(var.expression());
        return type == var.type() && expression == var.expression()
                ? var
                : new IVarFragment(var.name(), type, expression);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteAssignment(@Nonnull final IAssignmentFragment assignment) {
        final IType type = substitute(assignment.type());
        final IExpressionFragment expression = rewriteExpression(assignment.expression());
        return type == assignment.type() && expression == assignment.expression()
                ? assignment
                : new IAssignmentFragment(assignment.name(), type, expression);
    }

    @Nonnull
    @Override
    protected IConsumeFragment.State rewriteConsumeState(@Nonnull final IConsumeFragment.State state) {
        final IType type = substitute(state.type());
        final IExpressionFragment initialValue = rewriteExpression(state.initialValue());
        return type == state.type() && initialValue == state.initialValue()
                ? state
                : new IConsumeFragment.State(state.name(), type, initialValue);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteRecordConstructor(@Nonnull final IRecordConstructorFragment constructor) {
        final IType type = substitute(constructor.type());
        final ImmutableList.Builder<IRecordConstructorFragment.Field> fields = ImmutableList.builder();
        for (final IRecordConstructorFragment.Field field : constructor.fields()) {
            fields.add(rebuildRecordField(field, rewriteExpression(field.value())));
        }
        final List<IRecordConstructorFragment.Field> rewrittenFields = fields.build();
        return type == constructor.type() && sameObjects(rewrittenFields, constructor.fields())
                ? constructor
                : new IRecordConstructorFragment((IRecordType)type, rewrittenFields);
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
