/*
 * Statements.java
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

import com.google.common.base.Preconditions;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.stream.Stream;

/**
 * The analyses of statements that blocks and programs share. Both kinds of blocks, see {@link IBlockFragment}, and
 * both kinds of programs, see {@link IProgramFragment} and {@link IResolvedProgramFragment}, check their statements
 * with them. They are not members of {@link IBlockFragment}, because every member of an interface is public. The
 * checks of for loops and consumes are here too, because both kinds of each statement share them.
 */
final class Statements {
    private Statements() {
    }

    /**
     * Checks the statements of a block: no statement can follow a statement that does not complete normally, see
     * {@link #completesNormally(IStatementFragment)}, since it would never run.
     *
     * @param statements the statements of the block, in order
     * @throws IllegalArgumentException if a statement follows a statement that does not complete normally
     */
    static void checkBlock(@Nonnull final List<IStatementFragment> statements) {
        Preconditions.checkArgument(statements.subList(0, Math.max(0, statements.size() - 1))
                        .stream()
                        .allMatch(Statements::completesNormally),
                "no statement can follow a statement that does not complete normally, such as a return");
    }

    /**
     * Checks the statements of a program: only the first one can be a package statement, and none can yield, consume,
     * or return, also not in the blocks of a statement of control flow. A yield, a yield break, and a consume belong
     * to a stream block, and a return belongs to a function or a closure.
     *
     * @param statements the statements of the program, in order
     * @throws IllegalArgumentException if the statements cannot be the statements of a program
     */
    static void checkProgram(@Nonnull final List<IStatementFragment> statements) {
        Preconditions.checkArgument(statements.stream().skip(1).noneMatch(IPackageStatementFragment.class::isInstance),
                "a package statement can only be the first statement of a program");
        Preconditions.checkArgument(!hasStreamStatements(statements),
                "a yield, a yield break, a consume, and a continue must be in a stream block");
        Preconditions.checkArgument(!hasReturns(statements), "a return must be in a function or a closure");
    }

    /**
     * Checks the parts of a for loop of either kind, see {@link IForFragment} and {@link IResolvedForFragment}. The
     * array is of an array type that is not nullable, since there is no promotion. The body has no continue, because a
     * continue would leave the for loop, and then end the case of the consume around it.
     *
     * @param sequence the array whose elements the loop variable takes
     * @param body the block that runs for each element
     * @throws IllegalArgumentException if the parts cannot be the parts of a for loop
     */
    static void checkFor(@Nonnull final IExpressionFragment sequence, @Nonnull final IBlockFragment body) {
        Preconditions.checkArgument(sequence.type() instanceof IArrayType arrayType && !arrayType.isNullable(),
                "a for loop must iterate over an array that is not nullable");
        Preconditions.checkArgument(body.continues().isEmpty(), "a continue cannot be in a for loop");
    }

    /**
     * Checks the parts of a consume of either kind, see {@link IConsumeFragment} and {@link IResolvedConsumeFragment}.
     * The rules are these:
     * <ul>
     *     <li>The stream is of a stream type.</li>
     *     <li>The stopped case ends with a yield break on every path.</li>
     *     <li>Only the value case can continue.</li>
     *     <li>Without a state, the value case cannot continue either. With a state, the value case ends with a continue
     *     or a yield break on every path, and each continue gives a value of the type of the state.</li>
     * </ul>
     *
     * @param stream the stream whose elements the consume pulls
     * @param stateType the type of the state, or {@code null} if the consume has no state
     * @param valueCase the block of the value case
     * @param endCase the block of the end case, or {@code null} if there is none
     * @param stoppedCase the block of the stopped case
     * @throws IllegalArgumentException if the parts cannot be the parts of a consume
     */
    static void checkConsume(@Nonnull final IExpressionFragment stream, @Nullable final IType stateType,
                             @Nonnull final IBlockFragment valueCase, @Nullable final IBlockFragment endCase,
                             @Nonnull final IBlockFragment stoppedCase) {
        Preconditions.checkArgument(stream.type() instanceof IStreamType, "a consume must consume a stream");
        // a stream block cannot return, so a stopped case that cannot complete normally ends with a yield break on
        // every path
        Preconditions.checkArgument(!stoppedCase.completesNormally(),
                "the stopped case of a consume must end with a yield break on every path");
        Preconditions.checkArgument((endCase == null || endCase.continues().isEmpty())
                        && stoppedCase.continues().isEmpty(),
                "only the value case of a consume can continue; the loop ends in the end case and the stopped case");
        if (stateType == null) {
            Preconditions.checkArgument(valueCase.continues().isEmpty(),
                    "only a consume with a state can continue, which gives the state for the next element");
        } else {
            // a continue and a yield break cannot complete normally, so a value case that cannot complete normally
            // gives the next state or breaks the stream on every path
            Preconditions.checkArgument(!valueCase.completesNormally(),
                    "the value case of a consume with a state must end with a continue or a yield break on every "
                            + "path");
            Preconditions.checkArgument(valueCase.continues()
                            .stream()
                            .allMatch(continueStatement -> continueStatement.value().type().isSubtypeOf(stateType)),
                    "the type of the value of a continue must be a subtype of the type of the state of its consume");
        }
    }

    /**
     * Returns whether a statement can complete normally, so that a statement after it can run. A return, a yield
     * break, and a continue cannot. An if or an if let with an else cannot if both of its blocks cannot, and a switch
     * cannot if none of its blocks can, since it always runs one of them. A consume cannot if it has an end case that
     * cannot: its stopped case cannot, and its value case returns to its loop, also with a continue. Every other
     * statement can: a for loop, since its array can be empty, and a stream block or a closure, whose returns and yield
     * breaks are their own.
     *
     * @param statement the statement
     * @return {@code true} if the statement can complete normally
     */
    static boolean completesNormally(@Nonnull final IStatementFragment statement) {
        if (statement instanceof IReturnFragment || statement instanceof IYieldBreakFragment
                || statement instanceof IContinueFragment) {
            return false;
        }
        if (statement instanceof IIfFragment conditional) {
            return conditional.elseBlock().isEmpty() || conditional.thenBlock().completesNormally()
                    || conditional.elseBlock().get().completesNormally();
        }
        if (statement instanceof IIfLetFragment binding) {
            return binding.elseBlock().isEmpty() || binding.thenBlock().completesNormally()
                    || binding.elseBlock().get().completesNormally();
        }
        if (statement instanceof IResolvedIfLetFragment binding) {
            return binding.elseBlock().isEmpty() || binding.thenBlock().completesNormally()
                    || binding.elseBlock().get().completesNormally();
        }
        if (statement instanceof ISwitchFragment switchStatement) {
            return switchStatement.blocks().stream().anyMatch(IBlockFragment::completesNormally);
        }
        if (statement instanceof IConsumeFragment consume) {
            return consume.endCase().isEmpty() || consume.endCase().get().body().completesNormally();
        }
        if (statement instanceof IResolvedConsumeFragment consume) {
            return consume.endCase().isEmpty() || consume.endCase().get().completesNormally();
        }
        return true;
    }

    /**
     * Returns whether statements can only be those of a stream block: whether they, or the statements in the blocks of
     * their statements of control flow, yield, break the stream with a yield break, consume a stream, or continue a
     * consume. A yield and a yield break belong to a stream block, a consume stops the stream block it is in when the
     * consumed stream stops, and a continue belongs to a consume, while a function, a closure, or a program can run
     * when no stream block is running.
     *
     * @param statements the statements
     * @return {@code true} if one of the statements, or of the statements in their blocks of control flow, is a yield,
     *         a yield break, a consume, or a continue
     */
    static boolean hasStreamStatements(@Nonnull final List<IStatementFragment> statements) {
        return runningStatements(statements).anyMatch(statement -> statement instanceof IYieldFragment
                || statement instanceof IYieldBreakFragment || statement instanceof IConsumeFragment
                || statement instanceof IResolvedConsumeFragment || statement instanceof IContinueFragment);
    }

    /**
     * Returns whether statements, or the statements in the blocks of their statements of control flow, return. A
     * return belongs to a function or a closure, so a program cannot have one.
     *
     * @param statements the statements
     * @return {@code true} if one of the statements, or of the statements in their blocks of control flow, is a return
     */
    static boolean hasReturns(@Nonnull final List<IStatementFragment> statements) {
        return runningStatements(statements).anyMatch(IReturnFragment.class::isInstance);
    }

    /**
     * Returns statements, each followed by the statements in its blocks if it is a statement of control flow,
     * recursively: the statements that run as part of a block that has the given statements. A function, a closure, or
     * a stream block runs its block when the function or closure is called, or as the stream is consumed, so its
     * statements are not among them.
     *
     * @param statements the statements
     * @return the statements and the statements in their blocks of control flow, in order
     */
    @Nonnull
    static Stream<IStatementFragment> runningStatements(@Nonnull final List<IStatementFragment> statements) {
        return statements.stream().flatMap(statement -> statement instanceof IControlFlowFragment controlFlow
                ? Stream.concat(Stream.of(statement), controlFlow.blocks()
                        .stream()
                        .flatMap(block -> runningStatements(block.statements())))
                : Stream.of(statement));
    }

    /**
     * Returns the continues of statements: the continues among them, and those in the blocks of their statements of
     * control flow other than a consume. The continues in the cases of a consume belong to that consume.
     *
     * @param statements the statements
     * @return the continues, in order
     */
    @Nonnull
    static Stream<IContinueFragment> continues(@Nonnull final List<IStatementFragment> statements) {
        return statements.stream().flatMap(statement -> {
            if (statement instanceof IContinueFragment continueStatement) {
                return Stream.of(continueStatement);
            }
            if (statement instanceof IControlFlowFragment controlFlow && !(statement instanceof IConsumeFragment)
                    && !(statement instanceof IResolvedConsumeFragment)) {
                return controlFlow.blocks().stream().flatMap(block -> continues(block.statements()));
            }
            return Stream.empty();
        });
    }
}
