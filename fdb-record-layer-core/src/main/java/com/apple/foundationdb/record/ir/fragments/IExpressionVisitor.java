/*
 * IExpressionVisitor.java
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

import javax.annotation.Nonnull;

/**
 * A visitor of expressions, with one method for each kind of expression, see {@link IExpressionFragment#accept}. A
 * phase that handles expressions, such as rewriting or evaluation, implements this interface instead of testing the
 * class of each expression. So a new kind of expression is a compile error in every phase until the phase handles it.
 *
 * @param <R> the type of the result of a visit
 */
@API(API.Status.EXPERIMENTAL)
public interface IExpressionVisitor<R> {
    R visitLiteral(@Nonnull ILiteralFragment literal);

    /**
     * Visits a reference to a variable by its name, as checking gives it. Resolution replaces each one with a resolved
     * reference.
     *
     * @param reference the reference
     * @return the result of the visit
     */
    R visitVariableReference(@Nonnull IVariableReferenceFragment reference);

    R visitResolvedLocalReference(@Nonnull IResolvedLocalReferenceFragment reference);

    R visitResolvedCaptureReference(@Nonnull IResolvedCaptureReferenceFragment reference);

    R visitFunctionReference(@Nonnull IFunctionReferenceFragment reference);

    R visitFunctionCall(@Nonnull IFunctionCallFragment call);

    R visitFieldAccess(@Nonnull IFieldAccessFragment access);

    R visitNullableFieldAccess(@Nonnull INullableFieldAccessFragment access);

    R visitSubscript(@Nonnull ISubscriptFragment subscript);

    R visitRecordConstructor(@Nonnull IRecordConstructorFragment constructor);

    R visitRecordConcatenation(@Nonnull IRecordConcatenationFragment concatenation);

    R visitArrayConstructor(@Nonnull IArrayConstructorFragment constructor);

    R visitMetaConstructor(@Nonnull IMetaConstructorFragment constructor);

    R visitTagConstructor(@Nonnull ITagConstructorFragment constructor);

    R visitTagsConstructor(@Nonnull ITagsConstructorFragment constructor);

    R visitUnionConstructor(@Nonnull IUnionConstructorFragment constructor);

    R visitNarrowing(@Nonnull INarrowingFragment narrowing);

    R visitNullable(@Nonnull INullableFragment nullable);

    /**
     * Visits a closure as checking gives it, without captures. Resolution replaces each one with a resolved closure.
     *
     * @param closure the closure
     * @return the result of the visit
     */
    R visitClosure(@Nonnull IClosureFragment closure);

    R visitResolvedClosure(@Nonnull IResolvedClosureFragment closure);

    /**
     * Visits a stream block as checking gives it, without captures. Resolution replaces each one with a resolved
     * stream block.
     *
     * @param streamBlock the stream block
     * @return the result of the visit
     */
    R visitStreamBlock(@Nonnull IStreamBlockFragment streamBlock);

    R visitResolvedStreamBlock(@Nonnull IResolvedStreamBlockFragment streamBlock);
}
