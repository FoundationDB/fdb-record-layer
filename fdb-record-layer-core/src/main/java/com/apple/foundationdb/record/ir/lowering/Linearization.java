/*
 * Linearization.java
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

import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IWhileFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;

/**
 * Linearization, the second step of lowering: it gives each call a statement of its own, so that the order of the
 * statements is the order in which the calls run, as in the operations of MLIR. A call that is the whole expression
 * of a {@code let}, of an expression statement, or of a return stays where it is. Every other call gets a {@code let}
 * of its own before its statement, and a reference to that {@code let} takes its place:
 * <ul>
 *     <li>{@code let x = f(g(5), 3)} becomes {@code let #1 = g(5)} and {@code let x = f(#1, 3)};</li>
 *     <li>{@code for i in foo() { ... }} becomes {@code let #2 = foo()} and {@code for i in #2 { ... }}, and so for
 *     the expressions of an if, an if let, a switch, a consume, a yield, a yield break, and a continue.</li>
 * </ul>
 * The order of the new statements is the order of evaluation: the callee of a call, then its arguments from left to
 * right, and then the call. FRL-IR evaluates each expression of a statement exactly once, when the statement runs, so
 * the program does the same. A {@code let} of a call is named {@code #} and a number; the new names of lowering always
 * start with a written name, so no two variables have one name. Only calls move: the other expressions stay where they
 * are. The blocks of closures and stream blocks are linearized in their own statements.
 *
 * <p>A function gives its value with a return. A call that is the whole value of a return does not get a
 * {@code let}, so if the callee of the call is a closure expression, inlining can replace the return, see
 * {@link Inlining}. The body of a closure that is one expression gives the value of the closure. If its calls get
 * {@code let}s, the body has more than one statement and no value any more, so its expression becomes the value of a
 * return, as in a function.</p>
 */
final class Linearization extends FragmentRewriter {
    /**
     * The statements that the current statement needs before it: a {@code let} for each call in it that moves, in the
     * order of evaluation.
     */
    @Nonnull
    private List<IStatementFragment> moved = new ArrayList<>();
    /**
     * The number of the last {@code let} of a call.
     */
    private int count;

    private Linearization() {
    }

    /**
     * Linearizes a lowered program.
     *
     * @param program the program, after the first step of lowering
     * @return the program in which each call is the whole expression of a statement
     */
    @Nonnull
    static IProgramFragment linearize(@Nonnull final IProgramFragment program) {
        final Linearization linearization = new Linearization();
        return rebuildProgram(program, linearization.rewriteStatements(program.statements()));
    }

    /**
     * Linearizes statements. A block statement gives the statements of its block in its place, see
     * {@link IBlockStatementFragment}: its block is a scope of its own only so that the checker can declare the same
     * written names in each copy of the body of a pack loop, and the first step of lowering gives each variable a name
     * that no other variable has. So the statements mean the same in the enclosing block, and they run once, in
     * order, as in the block statement. The blocks of the block statements inside are flattened first, so none remains.
     * A block in which each statement but the last can complete normally keeps that property, so the enclosing block
     * stays a valid block.
     */
    @Nonnull
    @Override
    protected List<IStatementFragment> rewriteStatements(@Nonnull final List<IStatementFragment> statements) {
        final ImmutableList.Builder<IStatementFragment> rewritten = ImmutableList.builder();
        for (final IStatementFragment statement : statements) {
            final List<IStatementFragment> enclosing = moved;
            moved = new ArrayList<>();
            final IStatementFragment linearized = rewriteStatement(statement);
            rewritten.addAll(moved);
            if (linearized instanceof IBlockStatementFragment blockStatement) {
                rewritten.addAll(blockStatement.block().statements());
            } else {
                rewritten.add(linearized);
            }
            moved = enclosing;
        }
        return rewritten.build();
    }

    /**
     * Linearizes a statement. A call that is the whole expression of an expression statement stays where it is.
     */
    @Nonnull
    @Override
    public IStatementFragment rewriteStatement(@Nonnull final IStatementFragment statement) {
        if (statement instanceof IFunctionCallFragment call) {
            return rewriteChildrenOf(call);
        }
        return super.rewriteStatement(statement);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteLet(@Nonnull final ILetFragment let) {
        // a call that is the whole expression of a let stays where it is
        final IExpressionFragment expression = let.expression() instanceof IFunctionCallFragment call
                ? rewriteChildrenOf(call)
                : rewriteExpression(let.expression());
        return rebuildLet(let, expression);
    }

    /**
     * Linearizes a return. A call that is the whole value of a return stays where it is, as in a {@code let}, so that
     * inlining can replace the return if the callee is a closure expression.
     */
    @Nonnull
    @Override
    protected IStatementFragment rewriteReturn(@Nonnull final IReturnFragment aReturn) {
        return aReturn.value().orElse(null) instanceof IFunctionCallFragment call
                ? rebuildReturn(aReturn, rewriteChildrenOf(call))
                : super.rewriteReturn(aReturn);
    }

    /**
     * Linearizes a var. A call of an extern function that is the whole initial value stays where it is, so that a
     * resume does not call it again: a resume computes the {@code let}s on its path again, but it takes the value of a
     * var from the continuation. Any other call moves to a {@code let}, so that inlining can replace a call of a
     * closure, which it does only for the whole expression of a {@code let}.
     */
    @Nonnull
    @Override
    protected IStatementFragment rewriteVar(@Nonnull final IVarFragment var) {
        return rebuildVar(var, linearizeValue(var.expression()));
    }

    /**
     * Linearizes an assignment, as a var, see {@link #rewriteVar}.
     */
    @Nonnull
    @Override
    protected IStatementFragment rewriteAssignment(@Nonnull final IAssignmentFragment assignment) {
        return rebuildAssignment(assignment, linearizeValue(assignment.expression()));
    }

    /**
     * Linearizes the value of a var or an assignment, see {@link #rewriteVar}.
     */
    @Nonnull
    private IExpressionFragment linearizeValue(@Nonnull final IExpressionFragment value) {
        return value instanceof IFunctionCallFragment call && call.callee() instanceof IFunctionReferenceFragment
                ? rewriteChildrenOf(call)
                : rewriteExpression(value);
    }

    /**
     * Linearizes a while loop. The loop evaluates its condition before each run of its body, so the calls of the
     * condition cannot move before the loop, where they would run once. If the condition has calls, the loop becomes
     * {@code while true { lets of the calls; if c { } else { break }; body }}: the calls run before each run of the
     * body, and a continue in the body runs them again.
     */
    @Nonnull
    @Override
    protected IStatementFragment rewriteWhile(@Nonnull final IWhileFragment loop) {
        final List<IStatementFragment> enclosing = moved;
        moved = new ArrayList<>();
        final IExpressionFragment condition = rewriteExpression(loop.condition());
        final List<IStatementFragment> conditionLets = moved;
        moved = enclosing;
        final IBlockFragment body = rewriteBlock(loop.body());
        if (conditionLets.isEmpty()) {
            return rebuildWhile(loop, condition, body);
        }
        final IIfFragment exit = new IIfFragment(condition, body.withStatements(ImmutableList.of()),
                body.withStatements(ImmutableList.of(new IBreakFragment())));
        return new IWhileFragment(new ILiteralFragment(true, new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false)),
                body.withStatements(ImmutableList.<IStatementFragment>builder()
                        .addAll(conditionLets)
                        .add(exit)
                        .addAll(body.statements())
                        .build()));
    }

    /**
     * Moves a call to a {@code let} of its own, before the current statement, and puts a reference to the
     * {@code let} in its place. A call has a value here, since a call without one can only be a statement.
     */
    @Nonnull
    @Override
    protected IExpressionFragment rewriteFunctionCall(@Nonnull final IFunctionCallFragment call) {
        final IExpressionFragment linearized = rewriteChildrenOf(call);
        final String name = "#" + ++count;
        moved.add(new ILetFragment(name, linearized));
        return new IVariableReferenceFragment(name, linearized.type());
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteClosure(@Nonnull final IClosureFragment closure) {
        final IBlockFragment body = rewriteBlock(closure.body());
        return rebuildClosure(closure, withValueAsReturn(closure.resultType(), closure.body(), body));
    }

    /**
     * Linearizes the callee and the arguments of a call, which moves the calls in them, and keeps the call where it
     * is.
     */
    @Nonnull
    private IExpressionFragment rewriteChildrenOf(@Nonnull final IFunctionCallFragment call) {
        return super.rewriteFunctionCall(call);
    }

    /**
     * Returns the new body of a closure in which the value of the body is still the value of the closure. A body of
     * one expression that gets statements before the expression has no value, so the expression becomes the value of
     * a return. Inlining uses this as well.
     *
     * @param resultType the result type of the closure
     * @param original the body before the rewriting
     * @param rewritten the body after the rewriting, whose last statement is the expression of the original body if the
     *        original body is one expression
     * @return the rewritten body, with a return of the expression if the closure needs one
     */
    @Nonnull
    static IBlockFragment withValueAsReturn(@Nonnull final IType resultType, @Nonnull final IBlockFragment original,
                                            @Nonnull final IBlockFragment rewritten) {
        final List<IStatementFragment> statements = rewritten.statements();
        if (resultType.isVoid() || original.value().isEmpty() || statements.size() == 1) {
            return rewritten;
        }
        final IExpressionFragment value = (IExpressionFragment)statements.get(statements.size() - 1);
        return rewritten.withStatements(ImmutableList.<IStatementFragment>builder()
                .addAll(statements.subList(0, statements.size() - 1))
                .add(new IReturnFragment(value))
                .build());
    }
}
