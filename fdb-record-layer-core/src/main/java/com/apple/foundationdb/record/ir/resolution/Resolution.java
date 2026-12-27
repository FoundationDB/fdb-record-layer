/*
 * Resolution.java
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
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IImportFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedVarFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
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
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITypeAliasFragment;
import com.apple.foundationdb.record.ir.fragments.ITypeDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Resolution, the phase of compilation after lowering. It gives each reference to a variable the address of the
 * variable, each block and the program the number of their slots, and each closure and stream block its captures. So
 * the interpreter reads each variable at its address and never looks up a name. Resolution rewrites the program into
 * the resolved kinds of fragments, see {@link FragmentRewriter}:
 * <ul>
 *     <li>A reference to a variable of the current body becomes an {@link IResolvedLocalReferenceFragment}. The
 *     current body is the program, the body of a closure, or the block of a stream block. The depth of the reference
 *     is the number of blocks between the reference and the block that declares the variable. The slot follows
 *     {@link SlotLayout}.</li>
 *     <li>A reference to a variable of an enclosing body becomes an {@link IResolvedCaptureReferenceFragment}, and the
 *     variable becomes a capture of the closure or the stream block, in the order of its first use. The captures are
 *     resolved where the closure or the stream block is. So a variable that a closure uses from two bodies out is a
 *     capture of both closures: the inner closure copies it from the captures of the outer closure.</li>
 *     <li>A block becomes an {@link IResolvedBlockFragment}, and the program becomes an
 *     {@link IResolvedProgramFragment}. Each has the number of its slots: the number of its variables after its last
 *     statement, see {@link SlotLayout}.</li>
 *     <li>A closure becomes an {@link IResolvedClosureFragment}, and a stream block becomes an
 *     {@link IResolvedStreamBlockFragment}, with its captures.</li>
 *     <li>A {@code let}, a {@code var}, an if let, a for loop, and a consume become an {@link IResolvedLetFragment},
 *     an {@link IResolvedVarFragment}, an {@link IResolvedIfLetFragment}, an {@link IResolvedForFragment}, and an
 *     {@link IResolvedConsumeFragment}.</li>
 *     <li>An assignment becomes an {@link IResolvedAssignmentFragment}, with the local address of its var. Checking
 *     ensures that the var is a var of the current body.</li>
 * </ul>
 * A name stands for the newest variable of that name that is in scope, as in checking: the search starts at the
 * variables of the block of the reference and continues with the blocks around it. Each closure and each stream block
 * gets its captures, also if it captures nothing.
 *
 * <p>No resolved fragment has the name of a variable. The interpreter needs only the addresses, and a program in bytes
 * does not need to hold the names.</p>
 *
 * <p>Resolution drops the declarations of the program and of its blocks. A declaration does not run, and no code needs
 * it after lowering: lowering replaces each reference to a function that FRL-IR defines with a closure of its body,
 * and a reference to an extern function holds the declaration of the function itself.</p>
 *
 * <p>Resolution checks that each reference has the type of the variable that it names. Checking gives each reference
 * its type, so a mismatch means that the scopes of resolution and of checking differ.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class Resolution extends FragmentRewriter {
    /**
     * The body of the current position, or {@code null} outside of a program.
     */
    @Nullable
    private BodyScope currentBody;

    private Resolution() {
    }

    /**
     * Resolves a program.
     *
     * @param program a program that is not resolved: it holds no resolved references, closures, or stream blocks
     * @return the resolved program
     * @throws IllegalArgumentException if a reference names no variable in scope or has another type than its
     *         variable, or if the program holds resolved fragments
     */
    @Nonnull
    public static IResolvedProgramFragment resolve(@Nonnull final IProgramFragment program) {
        return new Resolution().resolveProgram(program);
    }

    @Nonnull
    private IResolvedProgramFragment resolveProgram(@Nonnull final IProgramFragment program) {
        currentBody = new BodyScope(null);
        final ResolvedStatements resolved = inBlock(ImmutableList.of(), program.statements());
        currentBody = null;
        return new IResolvedProgramFragment(resolved.statements(), resolved.slotCount());
    }

    /**
     * Resolves statements without their declarations, see {@link Resolution}.
     */
    @Nonnull
    @Override
    protected List<IStatementFragment> rewriteStatements(@Nonnull final List<IStatementFragment> statements) {
        return super.rewriteStatements(statements.stream()
                .filter(statement -> !isDeclaration(statement))
                .collect(ImmutableList.toImmutableList()));
    }

    /**
     * Returns whether a statement is a declaration, see
     * {@link com.apple.foundationdb.record.ir.fragments.IStatementVisitor#visitDeclaration}.
     */
    private static boolean isDeclaration(@Nonnull final IStatementFragment statement) {
        return statement instanceof IFunctionFragment || statement instanceof IOverloadedFunctionBlockFragment
                || statement instanceof ITypeDeclarationFragment || statement instanceof ITypeAliasFragment
                || statement instanceof IPackageStatementFragment || statement instanceof IModuleFragment
                || statement instanceof IModuleBlockFragment || statement instanceof IImportFragment;
    }

    /**
     * Resolves a block of an if, of an else, or of a case of a switch. Their constructs bind no variables.
     */
    @Nonnull
    @Override
    public IResolvedBlockFragment rewriteBlock(@Nonnull final IBlockFragment block) {
        return rewriteBlockWith(ImmutableList.of(), block);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteLet(@Nonnull final ILetFragment let) {
        // the variable is in scope from the next statement on, so the expression cannot name it
        final IExpressionFragment expression = rewriteExpression(let.expression());
        currentBlock().declare(let.name(), let.type());
        return new IResolvedLetFragment(expression);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedLet(@Nonnull final IResolvedLetFragment let) {
        throw new IllegalArgumentException("resolution resolves a program once, so it cannot hold resolved statements");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteVar(@Nonnull final IVarFragment var) {
        // the variable is in scope from the next statement on, as the variable of a let is
        final IExpressionFragment expression = rewriteExpression(var.expression());
        currentBlock().declare(var.name(), var.type());
        return new IResolvedVarFragment(var.type(), expression);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedVar(@Nonnull final IResolvedVarFragment var) {
        throw new IllegalArgumentException("resolution resolves a program once, so it cannot hold resolved statements");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteAssignment(@Nonnull final IAssignmentFragment assignment) {
        final IExpressionFragment expression = rewriteExpression(assignment.expression());
        if (!(resolve(assignment.name(), assignment.type()) instanceof IResolvedLocalReferenceFragment target)) {
            throw new IllegalArgumentException("an assignment must name a var of the current body");
        }
        return new IResolvedAssignmentFragment(target, expression);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedAssignment(@Nonnull final IResolvedAssignmentFragment assignment) {
        throw new IllegalArgumentException("resolution resolves a program once, so it cannot hold resolved statements");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteIfLet(@Nonnull final IIfLetFragment ifLet) {
        final IExpressionFragment value = rewriteExpression(ifLet.value());
        final IResolvedBlockFragment thenBlock =
                rewriteBlockWith(SlotLayout.boundVariables(ifLet), ifLet.thenBlock());
        final IResolvedBlockFragment elseBlock = ifLet.elseBlock().map(this::rewriteBlock).orElse(null);
        return new IResolvedIfLetFragment(value, thenBlock, elseBlock);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedIfLet(@Nonnull final IResolvedIfLetFragment ifLet) {
        throw new IllegalArgumentException("resolution resolves a program once, so it cannot hold resolved statements");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteFor(@Nonnull final IForFragment loop) {
        final IExpressionFragment sequence = rewriteExpression(loop.sequence());
        return new IResolvedForFragment(sequence, rewriteBlockWith(SlotLayout.boundVariables(loop), loop.body()));
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedFor(@Nonnull final IResolvedForFragment loop) {
        throw new IllegalArgumentException("resolution resolves a program once, so it cannot hold resolved statements");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteConsume(@Nonnull final IConsumeFragment consume) {
        final IExpressionFragment stream = rewriteExpression(consume.stream());
        // the initial value of the state is outside of the cases, so it cannot name the state
        final IExpressionFragment initialState = consume.state()
                .map(state -> rewriteExpression(state.initialValue()))
                .orElse(null);
        final IResolvedBlockFragment valueCase = rewriteCaseOf(consume, consume.valueCase());
        final IResolvedBlockFragment endCase =
                consume.endCase().map(aCase -> rewriteCaseOf(consume, aCase)).orElse(null);
        final IResolvedBlockFragment stoppedCase = rewriteCaseOf(consume, consume.stoppedCase());
        return new IResolvedConsumeFragment(stream, consume.state().map(IConsumeFragment.State::type).orElse(null),
                initialState, valueCase, endCase, stoppedCase, consume.isGuarded());
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedConsume(@Nonnull final IResolvedConsumeFragment consume) {
        throw new IllegalArgumentException("resolution resolves a program once, so it cannot hold resolved statements");
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
        return resolve(reference.name(), reference.type());
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteResolvedReference(@Nonnull final IResolvedReferenceFragment reference) {
        throw new IllegalArgumentException("resolution resolves a program once, so it cannot hold resolved references");
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteClosure(@Nonnull final IClosureFragment closure) {
        final ResolvedBody resolved = resolveBody(SlotLayout.boundVariables(closure), closure.body());
        return new IResolvedClosureFragment(closure.type().parameterTypes(), closure.resultType(), resolved.block(),
                resolved.captures());
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
        throw new IllegalArgumentException("resolution resolves a program once, so it cannot hold resolved closures");
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteStreamBlock(@Nonnull final IStreamBlockFragment streamBlock) {
        final ResolvedBody resolved = resolveBody(ImmutableList.of(), streamBlock.body());
        return new IResolvedStreamBlockFragment(streamBlock.elementType(), resolved.block(), resolved.captures());
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteResolvedStreamBlock(@Nonnull final IResolvedStreamBlockFragment streamBlock) {
        throw new IllegalArgumentException(
                "resolution resolves a program once, so it cannot hold resolved stream blocks");
    }

    /**
     * Resolves a block in a scope of its own, which starts with the variables that the construct of the block binds.
     */
    @Nonnull
    private IResolvedBlockFragment rewriteBlockWith(@Nonnull final List<SlotLayout.Variable> boundVariables,
                                                    @Nonnull final IBlockFragment block) {
        final ResolvedStatements resolved = inBlock(boundVariables, block.statements());
        return new IResolvedBlockFragment(resolved.statements(), resolved.slotCount());
    }

    @Nonnull
    private IResolvedBlockFragment rewriteCaseOf(@Nonnull final IConsumeFragment consume,
                                                 @Nonnull final IConsumeFragment.Case aCase) {
        return rewriteBlockWith(SlotLayout.boundVariables(consume, aCase), aCase.body());
    }

    /**
     * Resolves the body of a closure or of a stream block, and then its captures. The captures are resolved where the
     * closure or the stream block is, after the scope of its body has ended.
     */
    @Nonnull
    private ResolvedBody resolveBody(@Nonnull final List<SlotLayout.Variable> boundVariables,
                                     @Nonnull final IBlockFragment block) {
        final BodyScope enclosing = currentBody();
        final BodyScope body = new BodyScope(enclosing);
        currentBody = body;
        final IResolvedBlockFragment resolvedBlock = rewriteBlockWith(boundVariables, block);
        currentBody = enclosing;
        final ImmutableList<IResolvedReferenceFragment> captures = body.captures.entrySet()
                .stream()
                .map(capture -> resolve(capture.getKey(), capture.getValue().type()))
                .collect(ImmutableList.toImmutableList());
        return new ResolvedBody(resolvedBlock, captures);
    }

    /**
     * Resolves a name in the current body: in the blocks of the body from the innermost outward, and otherwise as a
     * capture of the body.
     */
    @Nonnull
    private IResolvedReferenceFragment resolve(@Nonnull final String name, @Nonnull final IType type) {
        final BodyScope body = currentBody();
        int depth = 0;
        for (final BlockScope block : body.blocks) {
            final Integer slot = block.slotOf(name);
            if (slot != null) {
                checkType(block.typeOf(slot), type);
                return new IResolvedLocalReferenceFragment(type, depth, slot);
            }
            depth++;
        }
        Preconditions.checkArgument(body.enclosing != null, "a reference must name a variable in scope");
        final IResolvedCaptureReferenceFragment known = body.captures.get(name);
        if (known != null) {
            checkType(known.type(), type);
            return known;
        }
        final IResolvedCaptureReferenceFragment capture =
                new IResolvedCaptureReferenceFragment(type, body.captures.size());
        body.captures.put(name, capture);
        return capture;
    }

    private static void checkType(@Nonnull final IType variableType, @Nonnull final IType referenceType) {
        Preconditions.checkArgument(variableType.equals(referenceType),
                "a reference must have the type of the variable that it names");
    }

    /**
     * Resolves statements in a new block of the current body, whose first variables are the bound variables. Once the
     * last statement is resolved, the block has all of its variables, so their number is the number of its slots.
     */
    @Nonnull
    private ResolvedStatements inBlock(@Nonnull final List<SlotLayout.Variable> boundVariables,
                                       @Nonnull final List<IStatementFragment> statements) {
        final BlockScope block = new BlockScope();
        for (final SlotLayout.Variable variable : boundVariables) {
            block.declare(variable.name(), variable.type());
        }
        final Deque<BlockScope> blocks = currentBody().blocks;
        blocks.push(block);
        final List<IStatementFragment> resolved = rewriteStatements(statements);
        blocks.pop();
        return new ResolvedStatements(resolved, block.size());
    }

    @Nonnull
    private BodyScope currentBody() {
        final BodyScope body = currentBody;
        if (body == null) {
            throw new IllegalStateException("resolution resolves code only within a program");
        }
        return body;
    }

    @Nonnull
    private BlockScope currentBlock() {
        return currentBody().blocks.element();
    }

    /**
     * The variables of one block, in the order of their slots, see {@link SlotLayout}.
     */
    private static final class BlockScope {
        @Nonnull
        private final List<IType> types = new ArrayList<>();
        /**
         * The newest slot of each name: a name can have two slots in a block, see {@link SlotLayout}.
         */
        @Nonnull
        private final Map<String, Integer> newestSlots = new HashMap<>();

        void declare(@Nonnull final String name, @Nonnull final IType type) {
            newestSlots.put(name, types.size());
            types.add(type);
        }

        @Nullable
        Integer slotOf(@Nonnull final String name) {
            return newestSlots.get(name);
        }

        @Nonnull
        IType typeOf(final int slot) {
            return types.get(slot);
        }

        int size() {
            return types.size();
        }
    }

    /**
     * The blocks of one body around the current position, innermost first, and the captures of the body.
     */
    private static final class BodyScope {
        /**
         * The body around this one, or {@code null} for the program, which can capture nothing.
         */
        @Nullable
        private final BodyScope enclosing;
        @Nonnull
        private final Deque<BlockScope> blocks = new ArrayDeque<>();
        /**
         * The captures of the body, by name, in the order of their first use.
         */
        @Nonnull
        private final Map<String, IResolvedCaptureReferenceFragment> captures = new LinkedHashMap<>();

        BodyScope(@Nullable final BodyScope enclosing) {
            this.enclosing = enclosing;
        }
    }

    /**
     * The resolved statements of a block or of the program, and the number of slots of the block or the program.
     */
    private record ResolvedStatements(@Nonnull List<IStatementFragment> statements, int slotCount) {
    }

    /**
     * The resolved body of a closure or of a stream block, and its captures, resolved where it is.
     */
    private record ResolvedBody(@Nonnull IResolvedBlockFragment block,
                                @Nonnull List<IResolvedReferenceFragment> captures) {
    }
}
