/*
 * CopyLets.java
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
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;

import javax.annotation.Nonnull;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * The substitution of copy lets, a step of lowering after inlining, see {@link Lowering}. A copy let is a {@code let}
 * whose value is a variable. Inlining creates one for each parameter of a copy whose argument is a variable, and for
 * each call whose closure gives a variable as its value, see {@link Inlining}. The substitution gives each reference to
 * the variable of a copy let the name of the variable that the {@code let} reads. Then nothing names the variable of
 * the copy let, and {@link UnusedLets} drops the {@code let}. So the program has fewer statements, and its blocks have
 * fewer slots.
 *
 * <p>The new name of a reference names a variable with the same value:</p>
 * <ul>
 *     <li>A {@code let} cannot change, so the variable of a copy let always has the value of the variable that the
 *     {@code let} reads. A var can change, so a {@code let} that reads a var is not a copy let: after an assignment,
 *     the var has the new value, but the variable of the {@code let} keeps the old one.</li>
 *     <li>The reference is in the scope of the copy let, so the variable that the {@code let} reads is in scope at the
 *     reference. The new names of lowering are unique in each chain of scopes, so no other variable of that name hides
 *     it.</li>
 * </ul>
 * A reference keeps its type, because the variable of a {@code let} has the type of its value.
 */
final class CopyLets extends FragmentRewriter {
    /**
     * The name of the variable that each copy let reads, by the name of the variable of the {@code let}. The value of a
     * copy let is substituted before the {@code let} gets its entry, so the entry of a copy of a copy names the first
     * variable.
     */
    @Nonnull
    private final Map<String, String> sources = new HashMap<>();
    /**
     * The names of the vars of the program. A let that reads a var is not a copy: the var can get a new value later,
     * but the variable of the let keeps the value that the var had at the let. The new names of lowering are unique, so
     * a name stands for one variable.
     */
    @Nonnull
    private final Set<String> vars = new HashSet<>();

    private CopyLets() {
    }

    /**
     * Substitutes the copy lets of a program.
     *
     * @param program the program, after inlining
     * @return the program in which no reference names the variable of a copy let
     */
    @Nonnull
    static IProgramFragment substitute(@Nonnull final IProgramFragment program) {
        return new CopyLets().rewriteProgram(program);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteLet(@Nonnull final ILetFragment let) {
        final ILetFragment rewritten =
                rebuildLet(let, rewriteExpression(let.expression()));
        // a reference has the type of the variable that it names, so only a let of the type of its source is a copy
        if (rewritten.expression() instanceof IVariableReferenceFragment source
                && source.type().equals(rewritten.type()) && !vars.contains(source.name())) {
            sources.put(rewritten.name(), source.name());
        }
        return rewritten;
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteVar(@Nonnull final IVarFragment var) {
        vars.add(var.name());
        return super.rewriteVar(var);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
        final String source = sources.get(reference.name());
        return source == null ? reference : new IVariableReferenceFragment(source, reference.type());
    }
}
