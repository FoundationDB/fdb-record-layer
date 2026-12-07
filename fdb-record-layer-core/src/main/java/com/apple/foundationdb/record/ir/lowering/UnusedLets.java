/*
 * UnusedLets.java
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
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The removal of the {@code let}s that nothing names and whose values have no effect, the last step of lowering, see
 * {@link Lowering}. The value of such a {@code let} is a closure expression or a variable. The steps before can leave
 * such a {@code let} without a use:
 * <ul>
 *     <li>{@link Inlining} replaces each call of the variable of a {@code let} of a closure with the statements of the
 *     closure.</li>
 *     <li>{@link CopyLets} gives each reference to the variable of a {@code let} of a variable the name of the variable
 *     that the {@code let} reads.</li>
 * </ul>
 * Creating a closure and reading a variable have no effect, so the removal does not change the values of the program.
 *
 * <p>The removal repeats until it removes nothing, because a {@code let} that it removes can have been the only code
 * that named another one. It keeps the last statement of each block and of the program, since the value of a block or
 * a program can depend on its last statement.</p>
 */
final class UnusedLets extends FragmentRewriter {
    /**
     * The names of the variables that the program names. The new names of lowering are unique, so a name stands for
     * one variable.
     */
    @Nonnull
    private final Set<String> usedNames;

    private UnusedLets(@Nonnull final Set<String> usedNames) {
        this.usedNames = usedNames;
    }

    /**
     * Drops the {@code let}s that nothing names and whose values have no effect from a program.
     *
     * @param program the program, after the substitution of its copy lets
     * @return the program without those {@code let}s, or the program itself if it has none
     */
    @Nonnull
    static IProgramFragment drop(@Nonnull final IProgramFragment program) {
        IProgramFragment current = program;
        while (true) {
            final IProgramFragment dropped =
                    rebuildProgram(current, new UnusedLets(usedNames(current)).rewriteStatements(current.statements()));
            if (dropped == current) {
                return current;
            }
            current = dropped;
        }
    }

    @Nonnull
    @Override
    protected List<IStatementFragment> rewriteStatements(@Nonnull final List<IStatementFragment> statements) {
        final List<IStatementFragment> rewritten = super.rewriteStatements(statements);
        final ImmutableList.Builder<IStatementFragment> kept = ImmutableList.builder();
        for (int i = 0; i < rewritten.size(); i++) {
            final IStatementFragment statement = rewritten.get(i);
            final boolean isUnused = statement instanceof IAssignmentFragment assignment
                    && hasNoEffect(assignment.expression())
                    && !usedNames.contains(assignment.name());
            if (!isUnused || i == rewritten.size() - 1) {
                kept.add(statement);
            }
        }
        return kept.build();
    }

    /**
     * Returns whether the value of a {@code let} has no effect: a closure expression or a variable.
     */
    private static boolean hasNoEffect(@Nonnull final IExpressionFragment expression) {
        return expression instanceof IClosureFragment || expression instanceof IVariableReferenceFragment;
    }

    /**
     * Returns the names of the variables that the code of a program names.
     */
    @Nonnull
    private static Set<String> usedNames(@Nonnull final IProgramFragment program) {
        final Set<String> names = new HashSet<>();
        new FragmentRewriter() {
            @Nonnull
            @Override
            protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
                names.add(reference.name());
                return reference;
            }
        }.rewriteProgram(program);
        return names;
    }
}
