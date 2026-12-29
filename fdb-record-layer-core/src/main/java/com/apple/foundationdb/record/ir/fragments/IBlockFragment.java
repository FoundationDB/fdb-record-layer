/*
 * IBlockFragment.java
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

/**
 * The body of a function definition, a closure, or a stream block, or a block of a statement of control flow: a
 * sequence of statements, separated by line breaks or semicolons. As in Swift, the value of a block is its only
 * statement if the block has exactly one statement and that statement is an expression. Any other block has no value;
 * the body of a function or a closure then gives its result with returns, see {@link IReturnFragment}. No statement of
 * a block can follow a statement that does not complete normally, see {@link #completesNormally()}, since it would
 * never run.
 *
 * <p>A block is of one of two kinds:</p>
 * <ul>
 *     <li>Checking creates an {@link ICheckedBlockFragment}.</li>
 *     <li>Resolution replaces it with an {@link IResolvedBlockFragment}, which also has the number of slots of the
 *     block.</li>
 * </ul>
 * Resolution rebuilds a statement of control flow with its own class and the resolved blocks, see
 * {@link com.apple.foundationdb.record.ir.resolution.FragmentRewriter}. So a statement of control flow holds its
 * blocks with this type, which accepts both kinds.
 */
@API(API.Status.EXPERIMENTAL)
public sealed interface IBlockFragment extends IFragment permits ICheckedBlockFragment, IResolvedBlockFragment {
    /**
     * {@return the statements in order}
     */
    @Nonnull
    List<IStatementFragment> statements();

    /**
     * Returns a block of the same kind with other statements. A rewriting uses it to rebuild a block whose statements
     * it changes, so the block keeps its kind. A resolved block keeps its number of slots, so the new statements must
     * have the same {@code let}s as the old ones.
     *
     * @param statements the statements in order; only the last one can be a statement that does not complete normally
     * @return a block of the same kind with the statements
     */
    @Nonnull
    IBlockFragment withStatements(@Nonnull List<IStatementFragment> statements);

    /**
     * {@return the expression whose value is the value of this block: its only statement, if that is an expression}
     */
    @Nonnull
    default Optional<IExpressionFragment> value() {
        final List<IStatementFragment> statements = statements();
        return statements.size() != 1 || !(statements.get(0) instanceof IExpressionFragment value)
                ? Optional.empty()
                : Optional.of(value);
    }

    /**
     * Returns the yields of this block, the statements that add a value to the stream of the stream block that this
     * block is the body of: its yields, and those in the blocks of its statements of control flow, which run as part of
     * this block. The yields of a stream block among the statements belong to that stream block, and a function or a
     * closure has none.
     *
     * @return the yields among the statements, in order
     */
    @Nonnull
    default List<IYieldFragment> yields() {
        return Statements.runningStatements(statements())
                .filter(IYieldFragment.class::isInstance)
                .map(IYieldFragment.class::cast)
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the returns of this block, the statements that leave the function or the closure that this block is the
     * body of: its returns, and those in the blocks of its statements of control flow. The returns of a function, a
     * closure, or a stream block among the statements belong to that construct.
     *
     * @return the returns among the statements, in order
     */
    @Nonnull
    default List<IReturnFragment> returns() {
        return Statements.runningStatements(statements())
                .filter(IReturnFragment.class::isInstance)
                .map(IReturnFragment.class::cast)
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the continues of this block, the statements that end the value case of the consume whose case this block
     * is, see {@link IContinueFragment}: its continues, and those in the blocks of its ifs, switches, and for loops,
     * which run as part of this block. The continues in the cases of a consume among the statements belong to that
     * consume, and a function, a closure, or a stream block has none of this block. A for loop cannot have one, but it
     * is part of the result, so that the for loop can reject it.
     *
     * @return the continues among the statements, in order
     */
    @Nonnull
    default List<IContinueFragment> continues() {
        return Statements.continues(statements()).collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns whether this block can complete normally, that is, whether a path through it reaches its end. A block
     * cannot complete normally if its last statement cannot, see
     * {@link Statements#completesNormally(IStatementFragment)}. So the body of a function or a closure that cannot
     * complete normally gives its result with a return on every path.
     *
     * @return {@code true} if a path through this block reaches its end
     */
    default boolean completesNormally() {
        final List<IStatementFragment> statements = statements();
        return statements.isEmpty() || Statements.completesNormally(statements.get(statements.size() - 1));
    }

    /**
     * Returns whether this block can implement a function or a closure of the given result type. If the result type is
     * {@code void}, the returns have no value, and the block discards the value of a single expression. Otherwise each
     * return has a value of a subtype of the result type, see {@link IType#isSubtypeOf}. The block is a single
     * expression of such a type, or it cannot complete normally, so that every path gives a value. Neither kind of body
     * can yield, consume, or continue, also not in the blocks of its statements of control flow: a yield belongs to a
     * stream block, a consume stops the stream block it is in when the consumed stream stops, and a continue belongs to
     * a consume, while a function or a closure can be called when no stream block is running. A break and a continue
     * without a value are only in the loops of the body, since no loop is around the body.
     *
     * @param resultType the result type of the function or the closure
     * @return {@code true} if this block does not yield or consume, and if it gives a value of a subtype of the result
     *         type on every path, or the result type is {@code void} and no return has a value
     */
    default boolean isBodyOf(@Nonnull final IType resultType) {
        if (Statements.hasStreamStatements(statements()) || Statements.loopControls(statements()).findAny().isPresent()) {
            return false;
        }
        final List<IReturnFragment> returns = returns();
        if (resultType.isVoid()) {
            return returns.stream().allMatch(returnStatement -> returnStatement.value().isEmpty());
        }
        return returns.stream().allMatch(returnStatement -> returnStatement.value()
                        .map(IExpressionFragment::type)
                        .filter(type -> type.isSubtypeOf(resultType))
                        .isPresent())
                && (value().map(IExpressionFragment::type).filter(type -> type.isSubtypeOf(resultType)).isPresent()
                        || !completesNormally());
    }

    /**
     * Returns whether this block is the body of a function with the given result type: as {@link #isBodyOf}, but a
     * function gives its value only with {@code return}. So a single expression of the block is no value of the
     * function, and each path of a body whose result type is not {@code void} ends with a return. A closure can give
     * the value of a single expression, see {@link #isBodyOf}.
     *
     * @param resultType the result type of the function
     * @return whether the block is such a body
     */
    default boolean isFunctionBodyOf(@Nonnull final IType resultType) {
        return isBodyOf(resultType) && (resultType.isVoid() || !completesNormally());
    }
}
