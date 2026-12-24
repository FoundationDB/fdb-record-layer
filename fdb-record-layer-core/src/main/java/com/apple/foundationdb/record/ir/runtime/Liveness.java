/*
 * Liveness.java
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

package com.apple.foundationdb.record.ir.runtime;

import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLocalReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedVarFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * What the continuation of a block on the path of a stream needs at a position, so that a resume continues correctly:
 * the vars of the block that the run reads after the position, the {@code let}s that the replay computes again, and the
 * statements whose inputs the continuation keeps, see {@link Activation}. A var or a {@code let} that nothing reads
 * after the position is dead there: the continuation does not store the value of a dead var, and the replay does not
 * compute a dead {@code let} again, so it needs no inputs for it.
 *
 * <p>The run reads after the position in the statements at the position and after it. In a block that is not the last
 * one of the path, the statement before the position started the next block of the path, a statement of control flow:
 * the rest of the path runs in its blocks, and a loop runs its body again, so all of that statement counts as after
 * the position too. A read is a reference to a slot of the block, with the depth of the block: each block inside a
 * statement is one environment more. A closure or a stream block reads only the references of its captures, where it
 * is created; its body reads its own environments.</p>
 *
 * <p>The replay computes the {@code let}s before the statement that it starts again, see {@code Activation.replay}. A
 * {@code let} is live if a read after the position reads it, or if the expression of a live {@code let} reads it. A
 * var is live only if a read after the position reads it: the replay computes the {@code let}s with the inputs that
 * the continuation keeps, which are the values that the vars had when the {@code let}s ran, not their values at the
 * position. The continuation keeps the inputs of each live {@code let}, and of the statement of control flow, whose
 * value the replay evaluates again.</p>
 *
 * <p>Example: in the block {@code var v = f(); let a = v; let b = g(); yield b; h(a)}, at the position after the yield,
 * {@code h(a)} reads {@code a}, so {@code a} is live, and the replay computes it with the input of {@code v} that it
 * read. {@code v} itself and {@code b} are dead: the continuation does not store {@code v}, and the replay does not
 * call {@code g} again.</p>
 *
 * <p>The encoding and the decoding of a continuation compute the same liveness from the statements and the position,
 * so they agree on what the continuation holds.</p>
 */
final class Liveness {
    /**
     * The slots of the {@code let}s and the vars of the block that a read after the position reads.
     */
    @Nonnull
    private final ImmutableSet<Integer> readSlots;
    /**
     * The indexes of the {@code let}s that the replay computes again.
     */
    @Nonnull
    private final ImmutableSet<Integer> replayedLets;
    /**
     * The index of the statement of control flow that started the next block of the path, or -1 in the last block.
     */
    private final int controlIndex;

    private Liveness(@Nonnull final ImmutableSet<Integer> readSlots, @Nonnull final ImmutableSet<Integer> replayedLets,
                     final int controlIndex) {
        this.readSlots = readSlots;
        this.replayedLets = replayedLets;
        this.controlIndex = controlIndex;
    }

    /**
     * Returns the liveness of a block at a position of a continuation.
     *
     * @param statements the statements of the block
     * @param firstLetSlot the slot of the first {@code let} or var of the block
     * @param next the index of the next statement of the block in the continuation
     * @param isLast whether the block is the last one of the path, where the run continues at the position; in every
     *        other block, the statement before the position started the next block of the path
     * @return the liveness
     */
    @Nonnull
    static Liveness of(@Nonnull final List<IStatementFragment> statements, final int firstLetSlot, final int next,
                       final boolean isLast) {
        final int controlIndex = isLast ? -1 : next - 1;
        final int limit = isLast ? next : next - 1;
        final Set<Integer> after = new HashSet<>();
        for (int i = Math.max(0, limit); i < statements.size(); i++) {
            Reads.collect(statements.get(i), after);
        }
        // the lets before the limit, from the last one to the first, since a let reads only the lets before it
        final int[] slots = letAndVarSlots(statements, firstLetSlot);
        final Set<Integer> needed = new HashSet<>(after);
        final ImmutableSet.Builder<Integer> replayedLets = ImmutableSet.builder();
        for (int i = Math.min(limit, statements.size()) - 1; i >= 0; i--) {
            if (statements.get(i) instanceof IResolvedLetFragment let && needed.contains(slots[i])) {
                replayedLets.add(i);
                Reads.collect(let.expression(), needed);
            }
        }
        return new Liveness(ImmutableSet.copyOf(after), replayedLets.build(), controlIndex);
    }

    /**
     * Returns whether the continuation stores the value of the var in a slot.
     */
    boolean isLiveVar(final int slot) {
        return readSlots.contains(slot);
    }

    /**
     * Returns whether the replay computes the {@code let} at an index again.
     */
    boolean isReplayedLet(final int statementIndex) {
        return replayedLets.contains(statementIndex);
    }

    /**
     * Returns whether the continuation keeps the inputs of the statement at an index: a {@code let} that the replay
     * computes again, or the statement of control flow, whose value the replay evaluates again.
     */
    boolean keepsInputs(final int statementIndex) {
        return statementIndex == controlIndex || replayedLets.contains(statementIndex);
    }

    /**
     * Returns the slot of each {@code let} and var of a block by the index of its statement, and -1 for the other
     * statements. The {@code let}s and the vars have the slots after the variables that the construct of the block
     * binds, in the order of the statements, as in {@code Activation.varSlots}.
     */
    @Nonnull
    private static int[] letAndVarSlots(@Nonnull final List<IStatementFragment> statements, final int firstLetSlot) {
        final int[] slots = new int[statements.size()];
        int count = 0;
        for (int i = 0; i < statements.size(); i++) {
            final IStatementFragment statement = statements.get(i);
            if (statement instanceof IResolvedLetFragment || statement instanceof IResolvedVarFragment) {
                slots[i] = firstLetSlot + count;
                count++;
            } else {
                slots[i] = -1;
            }
        }
        return slots;
    }

    /**
     * Collects the slots of a block that a statement or an expression of the block reads: the references to it, which
     * have the depth of the nested blocks around them, see {@link Liveness}.
     */
    private static final class Reads extends FragmentRewriter {
        @Nonnull
        private final Set<Integer> slots;
        /**
         * The number of blocks between the reference and the block whose slots the visitor collects.
         */
        private int depth;

        private Reads(@Nonnull final Set<Integer> slots) {
            this.slots = slots;
        }

        static void collect(@Nonnull final IStatementFragment statement, @Nonnull final Set<Integer> slots) {
            new Reads(slots).rewriteStatement(statement);
        }

        static void collect(@Nonnull final IExpressionFragment expression, @Nonnull final Set<Integer> slots) {
            new Reads(slots).rewriteExpression(expression);
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteResolvedReference(@Nonnull final IResolvedReferenceFragment reference) {
            if (reference instanceof IResolvedLocalReferenceFragment local && local.depth() == depth) {
                slots.add(local.slot());
            }
            return reference;
        }

        @Nonnull
        @Override
        public IBlockFragment rewriteBlock(@Nonnull final IBlockFragment block) {
            depth++;
            try {
                return super.rewriteBlock(block);
            } finally {
                depth--;
            }
        }

        @Nonnull
        @Override
        protected IResolvedBlockFragment rewriteResolvedBlock(@Nonnull final IResolvedBlockFragment block) {
            depth++;
            try {
                return super.rewriteResolvedBlock(block);
            } finally {
                depth--;
            }
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
            // the captures are evaluated where the closure is created; the body reads its own environments
            closure.captures().forEach(this::rewriteExpression);
            return closure;
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteResolvedStreamBlock(
                @Nonnull final IResolvedStreamBlockFragment streamBlock) {
            streamBlock.captures().forEach(this::rewriteExpression);
            return streamBlock;
        }
    }
}
