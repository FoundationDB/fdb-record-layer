/*
 * FunctionDefinitions.java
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

package com.apple.foundationdb.record.ir;

import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableMap;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The definitions of the functions that references name by their identities, see {@link IFunctionIdentityFragment},
 * which the checker collects while it builds them. A reference by identity does not contain the definition, so the
 * checker keeps each such definition here, under its identity, and gives each program the table of the definitions
 * that it refers to, see {@link #tableOf}.
 *
 * <p>A library has one collection for all of its files, so that a file can refer to the members of the modules of
 * the files before it. Each script of the library gets a collection of its own, which also finds the definitions of
 * the library, see {@link #child}. So the template instances that a script needs stay out of the collection of the
 * library, except those that the body of a template of the library needs, which the visitor of the library file
 * checks. The collection is safe for concurrent use, since scripts can need template instances of the templates of one
 * library at the same time.</p>
 */
final class FunctionDefinitions {
    @Nullable
    private final FunctionDefinitions parent;
    @Nonnull
    private final Map<IFunctionIdentityFragment, IFunctionDefinitionFragment> definitions = new ConcurrentHashMap<>();

    /**
     * Creates a collection without definitions, for a library or for a program on its own.
     */
    FunctionDefinitions() {
        this(null);
    }

    private FunctionDefinitions(@Nullable final FunctionDefinitions parent) {
        this.parent = parent;
    }

    /**
     * Returns a new collection that finds the definitions of this one too, for a script of a library.
     *
     * @return the new collection, which has no definitions of its own yet
     */
    @Nonnull
    FunctionDefinitions child() {
        return new FunctionDefinitions(this);
    }

    /**
     * Keeps a definition under its identity. Each identity identifies one definition, so a second registration of an
     * identity must give an equal definition, as two references to one template instance do.
     *
     * @param identity the identity
     * @param definition the definition that the identity identifies
     */
    void register(@Nonnull final IFunctionIdentityFragment identity,
                  @Nonnull final IFunctionDefinitionFragment definition) {
        final Optional<IFunctionDefinitionFragment> known = lookup(identity);
        if (known.isPresent()) {
            Verify.verify(known.get().equals(definition), "one identity identifies one definition");
            return;
        }
        definitions.put(identity, definition);
    }

    /**
     * Returns the definition that an identity identifies, from this collection or from the collection of the library.
     *
     * @param identity the identity
     * @return the definition, or empty if no collection has one for the identity
     */
    @Nonnull
    Optional<IFunctionDefinitionFragment> lookup(@Nonnull final IFunctionIdentityFragment identity) {
        final IFunctionDefinitionFragment definition = definitions.get(identity);
        if (definition != null) {
            return Optional.of(definition);
        }
        return parent == null ? Optional.empty() : parent.lookup(identity);
    }

    /**
     * Returns the table of definitions of a program, see {@link
     * com.apple.foundationdb.record.ir.fragments.IProgramFragment#definitions()}. The table has the definition of
     * each identity that a reference in the statements names, also in the bodies of the functions that the
     * statements define, since lowering lowers each such function where it is defined, and in the bodies of the
     * definitions in the table, since lowering lowers these when a reference needs them.
     *
     * @param statements the statements of the program
     * @return the table, in the order of the first reference to each identity
     * @throws IllegalStateException if no collection has the definition of a referenced identity
     */
    @Nonnull
    ImmutableMap<IFunctionIdentityFragment, IFunctionDefinitionFragment> tableOf(
            @Nonnull final List<IStatementFragment> statements) {
        final TableCollector collector = new TableCollector();
        collector.collect(statements);
        return ImmutableMap.copyOf(collector.table);
    }

    /**
     * A rewriter that collects the table of definitions from the statements of a program, see {@link #tableOf}. It
     * changes nothing. Unlike a rewriting, it also visits the bodies of the function definitions.
     */
    private final class TableCollector extends FragmentRewriter {
        @Nonnull
        private final Map<IFunctionIdentityFragment, IFunctionDefinitionFragment> table = new LinkedHashMap<>();
        /**
         * The definitions whose bodies the collector has visited. Two equal definitions have equal references, so the
         * collector visits the body of only one of them.
         */
        @Nonnull
        private final Set<IFunctionDefinitionFragment> visited = new HashSet<>();

        private void collect(@Nonnull final List<IStatementFragment> statements) {
            rewriteStatements(statements);
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteDeclaration(@Nonnull final IStatementFragment declaration) {
            if (declaration instanceof IFunctionDefinitionFragment definition) {
                visitBody(definition);
            } else if (declaration instanceof IModuleBlockFragment moduleBlock) {
                moduleBlock.members().forEach(this::rewriteDeclaration);
            } else if (declaration instanceof IOverloadedFunctionBlockFragment block) {
                block.variants().forEach(this::rewriteDeclaration);
            }
            return declaration;
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
            final Optional<IFunctionIdentityFragment> identity = reference.identity();
            if (identity.isPresent() && !table.containsKey(identity.get())) {
                final IFunctionDefinitionFragment definition = lookup(identity.get()).orElseThrow(() ->
                        new IllegalStateException("the checker keeps the definition of each function that a "
                                + "reference names by its identity"));
                // into the table before the visit of the body, so that a reference of the body to its own function
                // finds the identity in the table, and the collector does not visit the body again
                table.put(identity.get(), definition);
                visitBody(definition);
            }
            reference.function()
                    .filter(IFunctionDefinitionFragment.class::isInstance)
                    .map(IFunctionDefinitionFragment.class::cast)
                    .ifPresent(this::visitBody);
            return reference;
        }

        private void visitBody(@Nonnull final IFunctionDefinitionFragment definition) {
            if (visited.add(definition)) {
                rewriteBlock(definition.body());
            }
        }
    }
}
