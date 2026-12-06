/*
 * Inlining.java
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

import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Inlining, the third step of lowering: it replaces a call of a closure expression with the statements of the
 * closure, in the block of the call. After linearization, each call is the whole expression of a {@code let}, of an
 * expression statement, or of a return. A call is the value of a return if the call is the value of the body of a
 * closure, and linearization gives that body more statements, see {@link Linearization}. So the statements of the
 * closure take the place of the statement of the call, in this order:
 * <ol>
 *     <li>a {@code let} for each parameter, with the argument as its value;</li>
 *     <li>the statements of the body, without its final return;</li>
 *     <li>the value of the closure in a statement of the same kind as the statement of the call: the {@code let},
 *     the expression statement, or the return.</li>
 * </ol>
 * The order of evaluation stays the same: the arguments, then the body, and then the value.
 *
 * <p>Two calls stay calls of their closures:</p>
 * <ul>
 *     <li>A call of a closure that returns before its last statement, because the statements of a block cannot leave
 *     the block early.</li>
 *     <li>A call of a closure that is a value, such as a variable or a parameter, because the call does not hold the
 *     closure.</li>
 * </ul>
 * Each copy of a body gives its variables new names: the name, {@code @}, and the number of the copy. Two copies can be
 * in one block, as in {@code plus(g(1), g(2))}, so without these names a copy could name a variable of the other copy.
 */
final class Inlining extends FragmentRewriter {
    /**
     * The number of the last copy of a body.
     */
    private int copies;

    private Inlining() {
    }

    /**
     * Inlines the calls of closure expressions of a linearized program.
     *
     * @param program the program, after linearization
     * @return the program in which each call of a closure expression that can be inlined has the statements of the
     *         closure in its place
     */
    @Nonnull
    static IProgramFragment inline(@Nonnull final IProgramFragment program) {
        final Inlining inlining = new Inlining();
        return rebuildProgram(program, inlining.rewriteStatements(program.statements()));
    }

    @Nonnull
    @Override
    protected List<IStatementFragment> rewriteStatements(@Nonnull final List<IStatementFragment> statements) {
        final ImmutableList.Builder<IStatementFragment> rewritten = ImmutableList.builder();
        for (final IStatementFragment statement : statements) {
            // the calls in the blocks of the statement first, also in the body of a closure that the statement calls
            final IStatementFragment inner = rewriteStatement(statement);
            final List<IStatementFragment> inlined = inlined(inner);
            if (inlined == null) {
                rewritten.add(inner);
            } else {
                rewritten.addAll(inlined);
            }
        }
        return rewritten.build();
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteClosure(@Nonnull final IClosureFragment closure) {
        final IBlockFragment body = rewriteBlock(closure.body());
        return rebuildClosure(closure, Linearization.withValueAsReturn(closure.resultType(), closure.body(), body));
    }

    /**
     * Returns the statements that take the place of a statement whose expression is a call of a closure expression,
     * or {@code null} if the statement stays. The statement is a {@code let}, an expression statement, or a return.
     */
    @Nullable
    private List<IStatementFragment> inlined(@Nonnull final IStatementFragment statement) {
        final IExpressionFragment expression;
        if (statement instanceof IAssignmentFragment assignment) {
            expression = assignment.expression();
        } else if (statement instanceof IReturnFragment aReturn) {
            expression = aReturn.value().orElse(null);
        } else if (statement instanceof IExpressionFragment anExpression) {
            expression = anExpression;
        } else {
            return null;
        }
        if (!(expression instanceof IFunctionCallFragment call) || !(call.callee() instanceof IClosureFragment closure)
                || hasEarlyReturn(closure.body())) {
            return null;
        }
        final CopyRenaming renaming = new CopyRenaming("@" + ++copies);
        final ImmutableList.Builder<IStatementFragment> statements = ImmutableList.builder();
        for (int i = 0; i < closure.parameters().size(); i++) {
            statements.add(new IAssignmentFragment(renaming.declare(closure.parameters().get(i).name()),
                    call.arguments().get(i)));
        }
        final List<IStatementFragment> body = renaming.rewriteStatements(closure.body().statements());
        final IStatementFragment last = body.isEmpty() ? null : body.get(body.size() - 1);
        final List<IStatementFragment> before;
        final IExpressionFragment value;
        if (last instanceof IReturnFragment aReturn) {
            before = body.subList(0, body.size() - 1);
            value = aReturn.value().orElse(null);
        } else if (!closure.resultType().isVoid() && closure.body().value().isPresent()) {
            before = ImmutableList.of();
            value = (IExpressionFragment)last;
        } else {
            before = body;
            value = null;
        }
        if (statement instanceof IAssignmentFragment assignment) {
            statements.addAll(before);
            statements.add(new IAssignmentFragment(assignment.name(), Objects.requireNonNull(value)));
        } else if (statement instanceof IReturnFragment) {
            // the return leaves the enclosing closure with the value of the inlined body
            statements.addAll(before);
            statements.add(new IReturnFragment(value));
        } else if (value != null) {
            // an expression statement keeps the value of the call: it is the value of a program that ends with it
            statements.addAll(before);
            statements.add(value);
        } else {
            statements.addAll(withoutValue(before, renaming.suffix));
        }
        return statements.build();
    }

    /**
     * Returns the statements of the body of a closure without a value, for a call that is an expression statement. A
     * call without a value gives no value to a program that ends with it. But the last statement of the body can be
     * an expression with a value, which would then be the value of the program, so it gets a {@code let}.
     */
    @Nonnull
    private static List<IStatementFragment> withoutValue(@Nonnull final List<IStatementFragment> statements,
                                                         @Nonnull final String suffix) {
        if (statements.isEmpty() || !(statements.get(statements.size() - 1) instanceof IExpressionFragment expression)
                || expression.type().isVoid()) {
            return statements;
        }
        final List<IStatementFragment> withLet = new ArrayList<>(statements.subList(0, statements.size() - 1));
        withLet.add(new IAssignmentFragment("#" + suffix, expression));
        return withLet;
    }

    /**
     * Returns whether a body of a closure has a return before its last statement, also in the blocks of its
     * statements of control flow.
     */
    private static boolean hasEarlyReturn(@Nonnull final IBlockFragment body) {
        final List<IStatementFragment> statements = body.statements();
        final IStatementFragment last = statements.isEmpty() ? null : statements.get(statements.size() - 1);
        return body.returns().stream().anyMatch(aReturn -> aReturn != last);
    }

    /**
     * The new names of the variables of one copy of a body: each variable that the copy declares gets the suffix of
     * the copy. The new names of lowering are unique, so a reference to a variable outside of the copy keeps its name.
     */
    private static final class CopyRenaming extends FragmentRewriter {
        @Nonnull
        private final String suffix;
        @Nonnull
        private final Map<String, String> names = new HashMap<>();

        private CopyRenaming(@Nonnull final String suffix) {
            this.suffix = suffix;
        }

        @Nonnull
        private String declare(@Nonnull final String name) {
            final String newName = name + suffix;
            names.put(name, newName);
            return newName;
        }

        /**
         * Rewrites statements, as the rewriter does. The override is in this package, so the inlining can call it.
         */
        @Nonnull
        @Override
        protected List<IStatementFragment> rewriteStatements(@Nonnull final List<IStatementFragment> statements) {
            return super.rewriteStatements(statements);
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteAssignment(@Nonnull final IAssignmentFragment assignment) {
            final IExpressionFragment expression = rewriteExpression(assignment.expression());
            return new IAssignmentFragment(declare(assignment.name()), expression);
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteIfLet(@Nonnull final IIfLetFragment ifLet) {
            final IExpressionFragment value = rewriteExpression(ifLet.value());
            final String variable = declare(ifLet.variable());
            final IBlockFragment thenBlock = rewriteBlock(ifLet.thenBlock());
            final IBlockFragment elseBlock = ifLet.elseBlock().map(this::rewriteBlock).orElse(null);
            return new IIfLetFragment(variable, value, thenBlock, elseBlock);
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteFor(@Nonnull final IForFragment loop) {
            final IExpressionFragment sequence = rewriteExpression(loop.sequence());
            final String variable = declare(loop.variable());
            return new IForFragment(variable, sequence, rewriteBlock(loop.body()));
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteConsume(@Nonnull final IConsumeFragment consume) {
            final IExpressionFragment stream = rewriteExpression(consume.stream());
            IConsumeFragment.State state = null;
            if (consume.state().isPresent()) {
                // the initial value of the state is outside of the cases, so it cannot name the state
                final IExpressionFragment initialValue = rewriteExpression(consume.state().get().initialValue());
                state = new IConsumeFragment.State(declare(consume.state().get().name()), initialValue);
            }
            final IConsumeFragment.Case valueCase = rewriteConsumeCase(consume.valueCase());
            final IConsumeFragment.Case endCase = consume.endCase().map(this::rewriteConsumeCase).orElse(null);
            final IConsumeFragment.Case stoppedCase = rewriteConsumeCase(consume.stoppedCase());
            return new IConsumeFragment(stream, state, valueCase, endCase, stoppedCase);
        }

        @Nonnull
        @Override
        protected IConsumeFragment.Case rewriteConsumeCase(@Nonnull final IConsumeFragment.Case aCase) {
            final String binding = aCase.binding().isPresent() ? declare(aCase.binding().get()) : null;
            return new IConsumeFragment.Case(binding, rewriteBlock(aCase.body()));
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteClosure(@Nonnull final IClosureFragment closure) {
            final ImmutableList.Builder<IClosureFragment.Parameter> parameters = ImmutableList.builder();
            for (final IClosureFragment.Parameter parameter : closure.parameters()) {
                parameters.add(new IClosureFragment.Parameter(declare(parameter.name()), parameter.type()));
            }
            return new IClosureFragment(parameters.build(), closure.resultType(), rewriteBlock(closure.body()));
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
            final String name = names.get(reference.name());
            return name == null ? reference : new IVariableReferenceFragment(name, reference.type());
        }
    }
}
