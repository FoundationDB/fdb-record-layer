/*
 * FragmentRewriter.java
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

package com.apple.foundationdb.record.ir.resolution;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueLoopFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConcatenationFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedVarFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IWhileFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionVisitor;
import com.apple.foundationdb.record.ir.fragments.IFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFragment;
import com.apple.foundationdb.record.ir.fragments.INarrowingFragment;
import com.apple.foundationdb.record.ir.fragments.IUnionConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagsConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedCaptureReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedForFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLocalReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementVisitor;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.ISubscriptFragment;
import com.apple.foundationdb.record.ir.fragments.ISwitchFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Optional;

/**
 * A rewriting of the code of a program: a walk over its statements and expressions that can replace fragments. Each
 * kind of fragment has a {@code rewrite} method. The method rewrites the children of the fragment and then rebuilds
 * the fragment from the rewritten children with the {@code rebuild} method of the kind. A rebuild returns the fragment
 * itself if every rewritten child is the same object as the child that it replaces, and otherwise a new fragment with
 * the rewritten children and the other parts of the fragment. So a rewriting that changes nothing returns its input,
 * and a rewritten tree shares each subtree that did not change with its input. This is safe because fragments are
 * immutable. A rebuild keeps the kind of a fragment: a rebuilt resolved block is a resolved block with the same number
 * of slots, see {@link IBlockFragment#withStatements}, a rebuilt resolved closure is a resolved closure with the
 * same captures, and the rebuilt resolved kind of a statement is of the same resolved kind.
 *
 * <p>A statement or an expression reaches the method of its kind through a visitor, see {@link IStatementVisitor} and
 * {@link IExpressionVisitor}. So a new kind of fragment is a compile error here until the rewriting handles it.</p>
 *
 * <p>On its own, the class changes nothing, because it keeps every leaf. A subclass overrides the methods of the kinds
 * that it changes. For example, resolution replaces the references to variables. A subclass that rewrites the
 * children of a fragment in another way, for example in a scope of its own, calls the {@code rebuild} method of the
 * kind itself.</p>
 *
 * <p>The rewriting covers the code that runs: the statements of a program and of blocks, and the expressions in
 * them. A declaration stays as it is, see {@link #rewriteDeclaration}, and so do types and the captures of resolved
 * closures and resolved stream blocks, see {@link #rewriteResolvedClosure}.</p>
 */
@API(API.Status.EXPERIMENTAL)
public class FragmentRewriter {
    /**
     * Calls the {@code rewrite} method of the kind of a statement.
     */
    @Nonnull
    private final IStatementVisitor<IStatementFragment> statementDispatch = new IStatementVisitor<>() {
        @Nonnull
        @Override
        public IStatementFragment visitExpression(@Nonnull final IExpressionFragment expression) {
            return rewriteExpression(expression);
        }

        @Nonnull
        @Override
        public IStatementFragment visitLet(@Nonnull final ILetFragment let) {
            return rewriteLet(let);
        }

        @Nonnull
        @Override
        public IStatementFragment visitResolvedLet(@Nonnull final IResolvedLetFragment let) {
            return rewriteResolvedLet(let);
        }

        @Nonnull
        @Override
        public IStatementFragment visitVar(@Nonnull final IVarFragment var) {
            return rewriteVar(var);
        }

        @Nonnull
        @Override
        public IStatementFragment visitResolvedVar(@Nonnull final IResolvedVarFragment var) {
            return rewriteResolvedVar(var);
        }

        @Nonnull
        @Override
        public IStatementFragment visitAssignment(@Nonnull final IAssignmentFragment assignment) {
            return rewriteAssignment(assignment);
        }

        @Nonnull
        @Override
        public IStatementFragment visitResolvedAssignment(@Nonnull final IResolvedAssignmentFragment assignment) {
            return rewriteResolvedAssignment(assignment);
        }

        @Nonnull
        @Override
        public IStatementFragment visitWhile(@Nonnull final IWhileFragment loop) {
            return rewriteWhile(loop);
        }

        @Nonnull
        @Override
        public IStatementFragment visitIf(@Nonnull final IIfFragment anIf) {
            return rewriteIf(anIf);
        }

        @Nonnull
        @Override
        public IStatementFragment visitBlockStatement(@Nonnull final IBlockStatementFragment blockStatement) {
            return rewriteBlockStatement(blockStatement);
        }

        @Nonnull
        @Override
        public IStatementFragment visitIfLet(@Nonnull final IIfLetFragment ifLet) {
            return rewriteIfLet(ifLet);
        }

        @Nonnull
        @Override
        public IStatementFragment visitResolvedIfLet(@Nonnull final IResolvedIfLetFragment ifLet) {
            return rewriteResolvedIfLet(ifLet);
        }

        @Nonnull
        @Override
        public IStatementFragment visitSwitch(@Nonnull final ISwitchFragment aSwitch) {
            return rewriteSwitch(aSwitch);
        }

        @Nonnull
        @Override
        public IStatementFragment visitFor(@Nonnull final IForFragment loop) {
            return rewriteFor(loop);
        }

        @Nonnull
        @Override
        public IStatementFragment visitResolvedFor(@Nonnull final IResolvedForFragment loop) {
            return rewriteResolvedFor(loop);
        }

        @Nonnull
        @Override
        public IStatementFragment visitConsume(@Nonnull final IConsumeFragment consume) {
            return rewriteConsume(consume);
        }

        @Nonnull
        @Override
        public IStatementFragment visitResolvedConsume(@Nonnull final IResolvedConsumeFragment consume) {
            return rewriteResolvedConsume(consume);
        }

        @Nonnull
        @Override
        public IStatementFragment visitReturn(@Nonnull final IReturnFragment aReturn) {
            return rewriteReturn(aReturn);
        }

        @Nonnull
        @Override
        public IStatementFragment visitYield(@Nonnull final IYieldFragment aYield) {
            return rewriteYield(aYield);
        }

        @Nonnull
        @Override
        public IStatementFragment visitYieldBreak(@Nonnull final IYieldBreakFragment yieldBreak) {
            return rewriteYieldBreak(yieldBreak);
        }

        @Nonnull
        @Override
        public IStatementFragment visitContinue(@Nonnull final IContinueFragment aContinue) {
            return rewriteContinue(aContinue);
        }

        @Nonnull
        @Override
        public IStatementFragment visitContinueLoop(@Nonnull final IContinueLoopFragment aContinue) {
            return rewriteContinueLoop(aContinue);
        }

        @Nonnull
        @Override
        public IStatementFragment visitBreak(@Nonnull final IBreakFragment aBreak) {
            return rewriteBreak(aBreak);
        }

        @Nonnull
        @Override
        public IStatementFragment visitDeclaration(@Nonnull final IStatementFragment declaration) {
            return rewriteDeclaration(declaration);
        }
    };

    /**
     * Calls the {@code rewrite} method of the kind of an expression.
     */
    @Nonnull
    private final IExpressionVisitor<IExpressionFragment> expressionDispatch = new IExpressionVisitor<>() {
        @Nonnull
        @Override
        public IExpressionFragment visitLiteral(@Nonnull final ILiteralFragment literal) {
            return rewriteLiteral(literal);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitVariableReference(@Nonnull final IVariableReferenceFragment reference) {
            return rewriteVariableReference(reference);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitResolvedLocalReference(
                @Nonnull final IResolvedLocalReferenceFragment reference) {
            return rewriteResolvedReference(reference);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitResolvedCaptureReference(
                @Nonnull final IResolvedCaptureReferenceFragment reference) {
            return rewriteResolvedReference(reference);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
            return rewriteFunctionReference(reference);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitFunctionCall(@Nonnull final IFunctionCallFragment call) {
            return rewriteFunctionCall(call);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitFieldAccess(@Nonnull final IFieldAccessFragment access) {
            return rewriteFieldAccess(access);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitNullableFieldAccess(@Nonnull final INullableFieldAccessFragment access) {
            return rewriteNullableFieldAccess(access);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitSubscript(@Nonnull final ISubscriptFragment subscript) {
            return rewriteSubscript(subscript);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitRecordConstructor(@Nonnull final IRecordConstructorFragment constructor) {
            return rewriteRecordConstructor(constructor);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitRecordConcatenation(
                @Nonnull final IRecordConcatenationFragment concatenation) {
            return rewriteRecordConcatenation(concatenation);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitArrayConstructor(@Nonnull final IArrayConstructorFragment constructor) {
            return rewriteArrayConstructor(constructor);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitMetaConstructor(@Nonnull final IMetaConstructorFragment constructor) {
            return rewriteMetaConstructor(constructor);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitNullable(@Nonnull final INullableFragment nullable) {
            return rewriteNullable(nullable);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitTagConstructor(@Nonnull final ITagConstructorFragment constructor) {
            return rewriteTagConstructor(constructor);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitTagsConstructor(@Nonnull final ITagsConstructorFragment constructor) {
            return rewriteTagsConstructor(constructor);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitUnionConstructor(@Nonnull final IUnionConstructorFragment constructor) {
            return rewriteUnionConstructor(constructor);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitNarrowing(@Nonnull final INarrowingFragment narrowing) {
            return rewriteNarrowing(narrowing);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitClosure(@Nonnull final IClosureFragment closure) {
            return rewriteClosure(closure);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
            return rewriteResolvedClosure(closure);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitStreamBlock(@Nonnull final IStreamBlockFragment streamBlock) {
            return rewriteStreamBlock(streamBlock);
        }

        @Nonnull
        @Override
        public IExpressionFragment visitResolvedStreamBlock(@Nonnull final IResolvedStreamBlockFragment streamBlock) {
            return rewriteResolvedStreamBlock(streamBlock);
        }
    };


    /**
     * Rewrites a program.
     *
     * @param program the program
     * @return the program with its statements rewritten, see {@link #rewriteStatements}
     */
    @Nonnull
    public IProgramFragment rewriteProgram(@Nonnull final IProgramFragment program) {
        return rebuildProgram(program, rewriteStatements(program.statements()));
    }

    /**
     * Rewrites a resolved program.
     *
     * @param program the resolved program
     * @return the resolved program with its statements rewritten, see {@link #rewriteStatements}, and with the same
     *         number of slots
     */
    @Nonnull
    public IResolvedProgramFragment rewriteResolvedProgram(@Nonnull final IResolvedProgramFragment program) {
        return rebuildResolvedProgram(program, rewriteStatements(program.statements()));
    }

    /**
     * Rewrites a block of either kind: a block of a statement of control flow, or the body of a closure or a stream
     * block before resolution.
     *
     * @param block the block
     * @return the block with its statements rewritten, see {@link #rewriteStatements}
     */
    @Nonnull
    public IBlockFragment rewriteBlock(@Nonnull final IBlockFragment block) {
        return rebuildBlock(block, rewriteStatements(block.statements()));
    }

    /**
     * Rewrites a resolved block that a resolved fragment holds: the body of a resolved closure or a resolved stream
     * block, or a block of a resolved if let, for, or consume. The block stays a resolved block.
     *
     * @param block the resolved block
     * @return the resolved block with its statements rewritten, see {@link #rewriteStatements}, and with the same
     *         number of slots
     */
    @Nonnull
    protected IResolvedBlockFragment rewriteResolvedBlock(@Nonnull final IResolvedBlockFragment block) {
        return rebuildResolvedBlock(block, rewriteStatements(block.statements()));
    }

    /**
     * Rewrites statements in their order. A subclass can rely on the order: in FRL-IR, a declaration is in scope from
     * the next statement on, so a subclass that tracks declarations visits each statement after the statements
     * before it.
     *
     * @param statements the statements
     * @return the rewritten statements, in the same order
     */
    @Nonnull
    protected List<IStatementFragment> rewriteStatements(@Nonnull final List<IStatementFragment> statements) {
        final ImmutableList.Builder<IStatementFragment> rewritten =
                ImmutableList.builderWithExpectedSize(statements.size());
        for (final IStatementFragment statement : statements) {
            rewritten.add(rewriteStatement(statement));
        }
        return rewritten.build();
    }

    /**
     * Rewrites a statement with the method of its kind. An expression is also a statement, see
     * {@link #rewriteExpression}.
     *
     * @param statement the statement
     * @return the rewritten statement
     */
    @Nonnull
    public IStatementFragment rewriteStatement(@Nonnull final IStatementFragment statement) {
        return statement.accept(statementDispatch);
    }

    /**
     * Rewrites an expression with the method of its kind.
     *
     * @param expression the expression
     * @return the rewritten expression
     */
    @Nonnull
    public IExpressionFragment rewriteExpression(@Nonnull final IExpressionFragment expression) {
        return expression.accept(expressionDispatch);
    }

    /**
     * Rewrites expressions in their order.
     *
     * @param expressions the expressions
     * @return the rewritten expressions, in the same order
     */
    @Nonnull
    protected List<IExpressionFragment> rewriteExpressions(@Nonnull final List<IExpressionFragment> expressions) {
        final ImmutableList.Builder<IExpressionFragment> rewritten =
                ImmutableList.builderWithExpectedSize(expressions.size());
        for (final IExpressionFragment expression : expressions) {
            rewritten.add(rewriteExpression(expression));
        }
        return rewritten.build();
    }

    @Nonnull
    protected IStatementFragment rewriteLet(@Nonnull final ILetFragment let) {
        return rebuildLet(let, rewriteExpression(let.expression()));
    }

    @Nonnull
    protected IStatementFragment rewriteResolvedLet(@Nonnull final IResolvedLetFragment let) {
        return rebuildResolvedLet(let, rewriteExpression(let.expression()));
    }

    @Nonnull
    protected IStatementFragment rewriteVar(@Nonnull final IVarFragment var) {
        return rebuildVar(var, rewriteExpression(var.expression()));
    }

    @Nonnull
    protected IStatementFragment rewriteResolvedVar(@Nonnull final IResolvedVarFragment var) {
        return rebuildResolvedVar(var, rewriteExpression(var.expression()));
    }

    @Nonnull
    protected IStatementFragment rewriteAssignment(@Nonnull final IAssignmentFragment assignment) {
        return rebuildAssignment(assignment, rewriteExpression(assignment.expression()));
    }

    /**
     * Rewrites a resolved assignment. The target is an address, which the rewriting keeps; only the value is
     * rewritten.
     */
    @Nonnull
    protected IStatementFragment rewriteResolvedAssignment(@Nonnull final IResolvedAssignmentFragment assignment) {
        return rebuildResolvedAssignment(assignment, rewriteExpression(assignment.expression()));
    }

    @Nonnull
    protected IStatementFragment rewriteIf(@Nonnull final IIfFragment anIf) {
        final IExpressionFragment condition = rewriteExpression(anIf.condition());
        final IBlockFragment thenBlock = rewriteBlock(anIf.thenBlock());
        final IBlockFragment elseBlock = anIf.elseBlock().map(this::rewriteBlock).orElse(null);
        return rebuildIf(anIf, condition, thenBlock, elseBlock);
    }

    @Nonnull
    protected IStatementFragment rewriteBlockStatement(@Nonnull final IBlockStatementFragment blockStatement) {
        final IBlockFragment block = rewriteBlock(blockStatement.block());
        return block == blockStatement.block() ? blockStatement : new IBlockStatementFragment(block);
    }

    @Nonnull
    protected IStatementFragment rewriteIfLet(@Nonnull final IIfLetFragment ifLet) {
        final IExpressionFragment value = rewriteExpression(ifLet.value());
        final IBlockFragment thenBlock = rewriteBlock(ifLet.thenBlock());
        final IBlockFragment elseBlock = ifLet.elseBlock().map(this::rewriteBlock).orElse(null);
        return rebuildIfLet(ifLet, value, thenBlock, elseBlock);
    }

    @Nonnull
    protected IStatementFragment rewriteResolvedIfLet(@Nonnull final IResolvedIfLetFragment ifLet) {
        final IExpressionFragment value = rewriteExpression(ifLet.value());
        final IResolvedBlockFragment thenBlock = rewriteResolvedBlock(ifLet.thenBlock());
        final IResolvedBlockFragment elseBlock = ifLet.elseBlock().map(this::rewriteResolvedBlock).orElse(null);
        return rebuildResolvedIfLet(ifLet, value, thenBlock, elseBlock);
    }

    @Nonnull
    protected IStatementFragment rewriteSwitch(@Nonnull final ISwitchFragment aSwitch) {
        final IExpressionFragment value = rewriteExpression(aSwitch.value());
        final ImmutableList.Builder<ISwitchFragment.Case> cases = ImmutableList.builder();
        for (final ISwitchFragment.Case aCase : aSwitch.cases()) {
            cases.add(rebuildSwitchCase(aCase, rewriteBlock(aCase.body())));
        }
        final IBlockFragment defaultBlock = aSwitch.defaultBlock().map(this::rewriteBlock).orElse(null);
        return rebuildSwitch(aSwitch, value, cases.build(), defaultBlock);
    }

    @Nonnull
    protected IStatementFragment rewriteFor(@Nonnull final IForFragment loop) {
        final IExpressionFragment sequence = rewriteExpression(loop.sequence());
        return rebuildFor(loop, sequence, rewriteBlock(loop.body()));
    }

    @Nonnull
    protected IStatementFragment rewriteWhile(@Nonnull final IWhileFragment loop) {
        final IExpressionFragment condition = rewriteExpression(loop.condition());
        return rebuildWhile(loop, condition, rewriteBlock(loop.body()));
    }

    @Nonnull
    protected IStatementFragment rewriteResolvedFor(@Nonnull final IResolvedForFragment loop) {
        final IExpressionFragment sequence = rewriteExpression(loop.sequence());
        return rebuildResolvedFor(loop, sequence, rewriteResolvedBlock(loop.body()));
    }

    @Nonnull
    protected IStatementFragment rewriteConsume(@Nonnull final IConsumeFragment consume) {
        final IExpressionFragment stream = rewriteExpression(consume.stream());
        final IConsumeFragment.State state = consume.state().map(this::rewriteConsumeState).orElse(null);
        final IConsumeFragment.Case valueCase = rewriteConsumeCase(consume.valueCase());
        final IConsumeFragment.Case endCase = consume.endCase().map(this::rewriteConsumeCase).orElse(null);
        final IConsumeFragment.Case stoppedCase = rewriteConsumeCase(consume.stoppedCase());
        return rebuildConsume(consume, stream, state, valueCase, endCase, stoppedCase);
    }

    /**
     * Rewrites the state of a consume: its initial value. The type of the state stays, as the types of the other
     * fragments do.
     */
    @Nonnull
    protected IConsumeFragment.State rewriteConsumeState(@Nonnull final IConsumeFragment.State state) {
        return rebuildConsumeState(state, rewriteExpression(state.initialValue()));
    }

    @Nonnull
    protected IConsumeFragment.Case rewriteConsumeCase(@Nonnull final IConsumeFragment.Case aCase) {
        return rebuildConsumeCase(aCase, rewriteBlock(aCase.body()));
    }

    @Nonnull
    protected IStatementFragment rewriteResolvedConsume(@Nonnull final IResolvedConsumeFragment consume) {
        final IExpressionFragment stream = rewriteExpression(consume.stream());
        final IExpressionFragment initialState = consume.initialState().map(this::rewriteExpression).orElse(null);
        final IResolvedBlockFragment valueCase = rewriteResolvedBlock(consume.valueCase());
        final IResolvedBlockFragment endCase = consume.endCase().map(this::rewriteResolvedBlock).orElse(null);
        final IResolvedBlockFragment stoppedCase = rewriteResolvedBlock(consume.stoppedCase());
        return rebuildResolvedConsume(consume, stream, initialState, valueCase, endCase, stoppedCase);
    }

    @Nonnull
    protected IStatementFragment rewriteReturn(@Nonnull final IReturnFragment aReturn) {
        return rebuildReturn(aReturn, aReturn.value().map(this::rewriteExpression).orElse(null));
    }

    @Nonnull
    protected IStatementFragment rewriteYield(@Nonnull final IYieldFragment aYield) {
        return rebuildYield(aYield, rewriteExpression(aYield.value()));
    }

    @Nonnull
    protected IStatementFragment rewriteYieldBreak(@Nonnull final IYieldBreakFragment yieldBreak) {
        return rebuildYieldBreak(yieldBreak, yieldBreak.reason().map(this::rewriteExpression).orElse(null));
    }

    @Nonnull
    protected IStatementFragment rewriteContinue(@Nonnull final IContinueFragment aContinue) {
        return rebuildContinue(aContinue, rewriteExpression(aContinue.value()));
    }

    @Nonnull
    protected IStatementFragment rewriteContinueLoop(@Nonnull final IContinueLoopFragment aContinue) {
        return aContinue;
    }

    @Nonnull
    protected IStatementFragment rewriteBreak(@Nonnull final IBreakFragment aBreak) {
        return aBreak;
    }

    /**
     * Rewrites a declaration: of a function, an overloaded function, a type, a type alias, a module, an import, or the
     * package. The rewriting keeps a declaration as it is, since it does not run: lowering replaces the calls of the
     * functions that FRL-IR defines with their bodies, so a definition is not code that runs. Resolution drops the
     * declarations, see {@link Resolution}.
     *
     * @param declaration the declaration
     * @return the declaration itself
     */
    @Nonnull
    protected IStatementFragment rewriteDeclaration(@Nonnull final IStatementFragment declaration) {
        return declaration;
    }

    @Nonnull
    protected IExpressionFragment rewriteLiteral(@Nonnull final ILiteralFragment literal) {
        return literal;
    }

    @Nonnull
    protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
        return reference;
    }

    @Nonnull
    protected IExpressionFragment rewriteResolvedReference(@Nonnull final IResolvedReferenceFragment reference) {
        return reference;
    }

    /**
     * Rewrites a reference to a function. The function is not a child of the reference: the reference only names it.
     * So the rewriting does not visit the function, and it keeps the reference as it is.
     *
     * @param reference the reference
     * @return the reference itself
     */
    @Nonnull
    protected IExpressionFragment rewriteFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
        return reference;
    }

    @Nonnull
    protected IExpressionFragment rewriteFunctionCall(@Nonnull final IFunctionCallFragment call) {
        final IExpressionFragment callee = rewriteExpression(call.callee());
        return rebuildFunctionCall(call, callee, rewriteExpressions(call.arguments()));
    }

    @Nonnull
    protected IExpressionFragment rewriteFieldAccess(@Nonnull final IFieldAccessFragment access) {
        return rebuildFieldAccess(access, rewriteExpression(access.record()));
    }

    @Nonnull
    protected IExpressionFragment rewriteNullableFieldAccess(@Nonnull final INullableFieldAccessFragment access) {
        return rebuildNullableFieldAccess(access, rewriteExpression(access.record()));
    }

    @Nonnull
    protected IExpressionFragment rewriteSubscript(@Nonnull final ISubscriptFragment subscript) {
        final IExpressionFragment array = rewriteExpression(subscript.array());
        return rebuildSubscript(subscript, array, rewriteExpression(subscript.index()));
    }

    @Nonnull
    protected IExpressionFragment rewriteRecordConstructor(@Nonnull final IRecordConstructorFragment constructor) {
        final ImmutableList.Builder<IRecordConstructorFragment.Field> fields = ImmutableList.builder();
        for (final IRecordConstructorFragment.Field field : constructor.fields()) {
            fields.add(rebuildRecordField(field, rewriteExpression(field.value())));
        }
        return rebuildRecordConstructor(constructor, fields.build());
    }

    @Nonnull
    protected IExpressionFragment rewriteRecordConcatenation(
            @Nonnull final IRecordConcatenationFragment concatenation) {
        final ImmutableList.Builder<IRecordConcatenationFragment.Part> parts = ImmutableList.builder();
        for (final IRecordConcatenationFragment.Part part : concatenation.parts()) {
            parts.add(rebuildConcatenationPart(part, rewriteExpression(part.value())));
        }
        return rebuildRecordConcatenation(concatenation, parts.build());
    }

    @Nonnull
    protected IExpressionFragment rewriteArrayConstructor(@Nonnull final IArrayConstructorFragment constructor) {
        return rebuildArrayConstructor(constructor, rewriteExpressions(constructor.elements()));
    }

    @Nonnull
    protected IExpressionFragment rewriteMetaConstructor(@Nonnull final IMetaConstructorFragment constructor) {
        return constructor;
    }

    @Nonnull
    protected IExpressionFragment rewriteNullable(@Nonnull final INullableFragment nullable) {
        return rebuildNullable(nullable, rewriteExpression(nullable.expression()));
    }

    @Nonnull
    protected IExpressionFragment rewriteTagConstructor(@Nonnull final ITagConstructorFragment constructor) {
        return constructor;
    }

    @Nonnull
    protected IExpressionFragment rewriteTagsConstructor(@Nonnull final ITagsConstructorFragment constructor) {
        return constructor;
    }

    @Nonnull
    protected IExpressionFragment rewriteUnionConstructor(@Nonnull final IUnionConstructorFragment constructor) {
        final IExpressionFragment token = rewriteExpression(constructor.token());
        final IExpressionFragment value = rewriteExpression(constructor.value());
        return token == constructor.token() && value == constructor.value()
                ? constructor
                : new IUnionConstructorFragment(token, value);
    }

    @Nonnull
    protected IExpressionFragment rewriteNarrowing(@Nonnull final INarrowingFragment narrowing) {
        final IExpressionFragment value = rewriteExpression(narrowing.value());
        final IExpressionFragment token = rewriteExpression(narrowing.token());
        return value == narrowing.value() && token == narrowing.token()
                ? narrowing
                : new INarrowingFragment(value, token);
    }

    @Nonnull
    protected IExpressionFragment rewriteClosure(@Nonnull final IClosureFragment closure) {
        return rebuildClosure(closure, rewriteBlock(closure.body()));
    }

    /**
     * Rewrites the body of a resolved closure. The captures of the closure stay as they are: a capture is resolved
     * where the closure is, so it is not part of the body, and only resolution creates captures.
     *
     * @param closure the resolved closure
     * @return the resolved closure with its body rewritten
     */
    @Nonnull
    protected IExpressionFragment rewriteResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
        return rebuildResolvedClosure(closure, rewriteResolvedBlock(closure.body()));
    }

    @Nonnull
    protected IExpressionFragment rewriteStreamBlock(@Nonnull final IStreamBlockFragment streamBlock) {
        return rebuildStreamBlock(streamBlock, rewriteBlock(streamBlock.body()));
    }

    /**
     * Rewrites the block of a resolved stream block. The captures of the stream block stay as they are, as for a
     * resolved closure, see {@link #rewriteResolvedClosure}.
     *
     * @param streamBlock the resolved stream block
     * @return the resolved stream block with its block rewritten
     */
    @Nonnull
    protected IExpressionFragment rewriteResolvedStreamBlock(@Nonnull final IResolvedStreamBlockFragment streamBlock) {
        return rebuildResolvedStreamBlock(streamBlock, rewriteResolvedBlock(streamBlock.body()));
    }

    @Nonnull
    protected static IProgramFragment rebuildProgram(@Nonnull final IProgramFragment program,
                                                     @Nonnull final List<IStatementFragment> statements) {
        // the table of definitions stays: a rewriting of the statements does not change the definitions that the
        // references name by their identities
        return sameElements(statements, program.statements())
                ? program
                : new IProgramFragment(statements, program.definitions());
    }

    @Nonnull
    protected static IResolvedProgramFragment rebuildResolvedProgram(
            @Nonnull final IResolvedProgramFragment program, @Nonnull final List<IStatementFragment> statements) {
        return sameElements(statements, program.statements())
                ? program
                : new IResolvedProgramFragment(statements, program.slotCount());
    }

    @Nonnull
    protected static IBlockFragment rebuildBlock(@Nonnull final IBlockFragment block,
                                                 @Nonnull final List<IStatementFragment> statements) {
        return sameElements(statements, block.statements()) ? block : block.withStatements(statements);
    }

    @Nonnull
    protected static IResolvedBlockFragment rebuildResolvedBlock(@Nonnull final IResolvedBlockFragment block,
                                                                 @Nonnull final List<IStatementFragment> statements) {
        return sameElements(statements, block.statements()) ? block : block.withStatements(statements);
    }

    @Nonnull
    protected static ILetFragment rebuildLet(@Nonnull final ILetFragment let,
                                             @Nonnull final IExpressionFragment expression) {
        return expression == let.expression()
                ? let
                : new ILetFragment(let.name(), let.type(), expression);
    }

    @Nonnull
    protected static IResolvedLetFragment rebuildResolvedLet(
            @Nonnull final IResolvedLetFragment let, @Nonnull final IExpressionFragment expression) {
        return expression == let.expression() ? let : new IResolvedLetFragment(expression);
    }

    @Nonnull
    protected static IVarFragment rebuildVar(@Nonnull final IVarFragment var,
                                             @Nonnull final IExpressionFragment expression) {
        return expression == var.expression() ? var : new IVarFragment(var.name(), var.type(), expression);
    }

    @Nonnull
    protected static IResolvedVarFragment rebuildResolvedVar(@Nonnull final IResolvedVarFragment var,
                                                             @Nonnull final IExpressionFragment expression) {
        return expression == var.expression() ? var : new IResolvedVarFragment(var.type(), expression);
    }

    @Nonnull
    protected static IAssignmentFragment rebuildAssignment(@Nonnull final IAssignmentFragment assignment,
                                                           @Nonnull final IExpressionFragment expression) {
        return expression == assignment.expression()
                ? assignment
                : new IAssignmentFragment(assignment.name(), assignment.type(), expression);
    }

    @Nonnull
    protected static IResolvedAssignmentFragment rebuildResolvedAssignment(
            @Nonnull final IResolvedAssignmentFragment assignment, @Nonnull final IExpressionFragment expression) {
        return expression == assignment.expression()
                ? assignment
                : new IResolvedAssignmentFragment(assignment.target(), expression);
    }

    @Nonnull
    protected static IWhileFragment rebuildWhile(@Nonnull final IWhileFragment loop,
                                                 @Nonnull final IExpressionFragment condition,
                                                 @Nonnull final IBlockFragment body) {
        return condition == loop.condition() && body == loop.body() ? loop : new IWhileFragment(condition, body);
    }

    @Nonnull
    protected static IIfFragment rebuildIf(@Nonnull final IIfFragment anIf,
                                           @Nonnull final IExpressionFragment condition,
                                           @Nonnull final IBlockFragment thenBlock,
                                           @Nullable final IBlockFragment elseBlock) {
        return condition == anIf.condition() && thenBlock == anIf.thenBlock() && sameChild(elseBlock, anIf.elseBlock())
                ? anIf
                : new IIfFragment(condition, thenBlock, elseBlock);
    }

    @Nonnull
    protected static IIfLetFragment rebuildIfLet(@Nonnull final IIfLetFragment ifLet,
                                                 @Nonnull final IExpressionFragment value,
                                                 @Nonnull final IBlockFragment thenBlock,
                                                 @Nullable final IBlockFragment elseBlock) {
        return value == ifLet.value() && thenBlock == ifLet.thenBlock() && sameChild(elseBlock, ifLet.elseBlock())
                ? ifLet
                : new IIfLetFragment(ifLet.variable(), value, thenBlock, elseBlock);
    }

    @Nonnull
    protected static IResolvedIfLetFragment rebuildResolvedIfLet(@Nonnull final IResolvedIfLetFragment ifLet,
                                                                 @Nonnull final IExpressionFragment value,
                                                                 @Nonnull final IResolvedBlockFragment thenBlock,
                                                                 @Nullable final IResolvedBlockFragment elseBlock) {
        return value == ifLet.value() && thenBlock == ifLet.thenBlock() && sameChild(elseBlock, ifLet.elseBlock())
                ? ifLet
                : new IResolvedIfLetFragment(value, thenBlock, elseBlock);
    }

    @Nonnull
    protected static ISwitchFragment.Case rebuildSwitchCase(@Nonnull final ISwitchFragment.Case aCase,
                                                            @Nonnull final IBlockFragment body) {
        return body == aCase.body() ? aCase : new ISwitchFragment.Case(aCase.values(), body);
    }

    @Nonnull
    protected static ISwitchFragment rebuildSwitch(@Nonnull final ISwitchFragment aSwitch,
                                                   @Nonnull final IExpressionFragment value,
                                                   @Nonnull final List<ISwitchFragment.Case> cases,
                                                   @Nullable final IBlockFragment defaultBlock) {
        return value == aSwitch.value() && sameElements(cases, aSwitch.cases())
                && sameChild(defaultBlock, aSwitch.defaultBlock())
                ? aSwitch
                : new ISwitchFragment(value, cases, defaultBlock);
    }

    @Nonnull
    protected static IForFragment rebuildFor(@Nonnull final IForFragment loop,
                                             @Nonnull final IExpressionFragment sequence,
                                             @Nonnull final IBlockFragment body) {
        return sequence == loop.sequence() && body == loop.body()
                ? loop
                : new IForFragment(loop.variable(), sequence, body);
    }

    @Nonnull
    protected static IResolvedForFragment rebuildResolvedFor(@Nonnull final IResolvedForFragment loop,
                                                             @Nonnull final IExpressionFragment sequence,
                                                             @Nonnull final IResolvedBlockFragment body) {
        return sequence == loop.sequence() && body == loop.body() ? loop : new IResolvedForFragment(sequence, body);
    }

    @Nonnull
    protected static IConsumeFragment.State rebuildConsumeState(@Nonnull final IConsumeFragment.State state,
                                                                @Nonnull final IExpressionFragment initialValue) {
        return initialValue == state.initialValue()
                ? state
                : new IConsumeFragment.State(state.name(), state.type(), initialValue);
    }

    @Nonnull
    protected static IConsumeFragment.Case rebuildConsumeCase(@Nonnull final IConsumeFragment.Case aCase,
                                                              @Nonnull final IBlockFragment body) {
        return body == aCase.body() ? aCase : new IConsumeFragment.Case(aCase.binding().orElse(null), body);
    }

    @Nonnull
    protected static IConsumeFragment rebuildConsume(@Nonnull final IConsumeFragment consume,
                                                     @Nonnull final IExpressionFragment stream,
                                                     @Nullable final IConsumeFragment.State state,
                                                     @Nonnull final IConsumeFragment.Case valueCase,
                                                     @Nullable final IConsumeFragment.Case endCase,
                                                     @Nonnull final IConsumeFragment.Case stoppedCase) {
        return stream == consume.stream() && sameChild(state, consume.state()) && valueCase == consume.valueCase()
                && sameChild(endCase, consume.endCase()) && stoppedCase == consume.stoppedCase()
                ? consume
                : new IConsumeFragment(stream, state, valueCase, endCase, stoppedCase, consume.isGuarded());
    }

    @Nonnull
    protected static IResolvedConsumeFragment rebuildResolvedConsume(@Nonnull final IResolvedConsumeFragment consume,
                                                                     @Nonnull final IExpressionFragment stream,
                                                                     @Nullable final IExpressionFragment initialState,
                                                                     @Nonnull final IResolvedBlockFragment valueCase,
                                                                     @Nullable final IResolvedBlockFragment endCase,
                                                                     @Nonnull final IResolvedBlockFragment stoppedCase) {
        return stream == consume.stream() && sameChild(initialState, consume.initialState())
                && valueCase == consume.valueCase() && sameChild(endCase, consume.endCase())
                && stoppedCase == consume.stoppedCase()
                ? consume
                : new IResolvedConsumeFragment(stream, consume.stateType().orElse(null), initialState, valueCase,
                        endCase, stoppedCase, consume.isGuarded());
    }

    @Nonnull
    protected static IReturnFragment rebuildReturn(@Nonnull final IReturnFragment aReturn,
                                                   @Nullable final IExpressionFragment value) {
        return sameChild(value, aReturn.value()) ? aReturn : new IReturnFragment(value);
    }

    @Nonnull
    protected static IYieldFragment rebuildYield(@Nonnull final IYieldFragment aYield,
                                                 @Nonnull final IExpressionFragment value) {
        return value == aYield.value() ? aYield : new IYieldFragment(value);
    }

    @Nonnull
    protected static IYieldBreakFragment rebuildYieldBreak(@Nonnull final IYieldBreakFragment yieldBreak,
                                                           @Nullable final IExpressionFragment reason) {
        return sameChild(reason, yieldBreak.reason()) ? yieldBreak : new IYieldBreakFragment(reason);
    }

    @Nonnull
    protected static IContinueFragment rebuildContinue(@Nonnull final IContinueFragment aContinue,
                                                       @Nonnull final IExpressionFragment value) {
        return value == aContinue.value() ? aContinue : new IContinueFragment(value);
    }

    @Nonnull
    protected static IFunctionCallFragment rebuildFunctionCall(@Nonnull final IFunctionCallFragment call,
                                                               @Nonnull final IExpressionFragment callee,
                                                               @Nonnull final List<IExpressionFragment> arguments) {
        return callee == call.callee() && sameElements(arguments, call.arguments())
                ? call
                : new IFunctionCallFragment(callee, arguments);
    }

    @Nonnull
    protected static IFieldAccessFragment rebuildFieldAccess(@Nonnull final IFieldAccessFragment access,
                                                             @Nonnull final IExpressionFragment record) {
        return record == access.record() ? access : new IFieldAccessFragment(record, access.ordinal());
    }

    @Nonnull
    protected static INullableFieldAccessFragment rebuildNullableFieldAccess(
            @Nonnull final INullableFieldAccessFragment access, @Nonnull final IExpressionFragment record) {
        return record == access.record() ? access : new INullableFieldAccessFragment(record, access.ordinal());
    }

    @Nonnull
    protected static ISubscriptFragment rebuildSubscript(@Nonnull final ISubscriptFragment subscript,
                                                         @Nonnull final IExpressionFragment array,
                                                         @Nonnull final IExpressionFragment index) {
        return array == subscript.array() && index == subscript.index()
                ? subscript
                : new ISubscriptFragment(array, index);
    }

    @Nonnull
    protected static IRecordConstructorFragment.Field rebuildRecordField(
            @Nonnull final IRecordConstructorFragment.Field field, @Nonnull final IExpressionFragment value) {
        return value == field.value()
                ? field
                : new IRecordConstructorFragment.Field(value, field.name(), field.number());
    }

    @Nonnull
    protected static IRecordConstructorFragment rebuildRecordConstructor(
            @Nonnull final IRecordConstructorFragment constructor,
            @Nonnull final List<IRecordConstructorFragment.Field> fields) {
        return sameElements(fields, constructor.fields())
                ? constructor
                : new IRecordConstructorFragment(constructor.type(), fields);
    }

    @Nonnull
    protected static IRecordConcatenationFragment.Part rebuildConcatenationPart(
            @Nonnull final IRecordConcatenationFragment.Part part, @Nonnull final IExpressionFragment value) {
        if (value == part.value()) {
            return part;
        }
        return part.addsFields()
                ? IRecordConcatenationFragment.Part.fieldsOf(value)
                : IRecordConcatenationFragment.Part.field(value, part.name());
    }

    @Nonnull
    protected static IRecordConcatenationFragment rebuildRecordConcatenation(
            @Nonnull final IRecordConcatenationFragment concatenation,
            @Nonnull final List<IRecordConcatenationFragment.Part> parts) {
        return sameElements(parts, concatenation.parts()) ? concatenation : new IRecordConcatenationFragment(parts);
    }

    @Nonnull
    protected static IArrayConstructorFragment rebuildArrayConstructor(
            @Nonnull final IArrayConstructorFragment constructor, @Nonnull final List<IExpressionFragment> elements) {
        return sameElements(elements, constructor.elements())
                ? constructor
                : new IArrayConstructorFragment(constructor.type(), elements);
    }

    @Nonnull
    protected static INullableFragment rebuildNullable(@Nonnull final INullableFragment nullable,
                                                       @Nonnull final IExpressionFragment expression) {
        return expression == nullable.expression() ? nullable : new INullableFragment(expression);
    }

    @Nonnull
    protected static IClosureFragment rebuildClosure(@Nonnull final IClosureFragment closure,
                                                     @Nonnull final IBlockFragment body) {
        return body == closure.body()
                ? closure
                : new IClosureFragment(closure.parameters(), closure.resultType(), body);
    }

    @Nonnull
    protected static IResolvedClosureFragment rebuildResolvedClosure(@Nonnull final IResolvedClosureFragment closure,
                                                                     @Nonnull final IResolvedBlockFragment body) {
        return body == closure.body()
                ? closure
                : new IResolvedClosureFragment(closure.parameterTypes(), closure.resultType(), body,
                        closure.captures());
    }

    @Nonnull
    protected static IStreamBlockFragment rebuildStreamBlock(@Nonnull final IStreamBlockFragment streamBlock,
                                                             @Nonnull final IBlockFragment body) {
        return body == streamBlock.body() ? streamBlock : new IStreamBlockFragment(streamBlock.elementType(), body);
    }

    @Nonnull
    protected static IResolvedStreamBlockFragment rebuildResolvedStreamBlock(
            @Nonnull final IResolvedStreamBlockFragment streamBlock, @Nonnull final IResolvedBlockFragment body) {
        return body == streamBlock.body()
                ? streamBlock
                : new IResolvedStreamBlockFragment(streamBlock.elementType(), body, streamBlock.captures());
    }

    /**
     * Returns whether two lists hold the same objects at the same positions. The rebuilds compare children by
     * identity, because a rewriting returns a child itself if it keeps it. Identity is also cheaper than the equality
     * of trees.
     */
    private static boolean sameElements(@Nonnull final List<?> rewritten, @Nonnull final List<?> original) {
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

    /**
     * Returns whether a rewritten optional child is the same object as the original, or whether both are absent.
     */
    private static boolean sameChild(@Nullable final Object rewritten, @Nonnull final Optional<?> original) {
        return rewritten == original.orElse(null);
    }
}
