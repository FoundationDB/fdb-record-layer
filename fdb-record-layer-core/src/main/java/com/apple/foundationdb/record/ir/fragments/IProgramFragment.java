/*
 * IProgramFragment.java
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
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A program, the construct that parsing FRL-IR starts from: a sequence of statements, separated by line breaks or
 * semicolons as in a block. A program can belong to a package, which its first statement then names. This is a
 * placeholder that carries the statements; what a program means is yet to be designed. Resolution replaces a program
 * with an {@link IResolvedProgramFragment}.
 *
 * <p>The program also has the table of definitions: the definition of each function that a reference names by its
 * identity, see {@link IFunctionIdentityFragment}. The table has the functions that the statements refer to, also in
 * the bodies of the functions that the statements define, and the functions that these functions refer to, also from
 * a library and also template instances. Lowering reads the definitions from the table.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IProgramFragment implements IFragment {
    @Nonnull
    private final ImmutableList<IStatementFragment> statements;
    @Nonnull
    private final ImmutableMap<IFunctionIdentityFragment, IFunctionDefinitionFragment> definitions;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a program without a table of definitions, whose references therefore name no function by its identity.
     *
     * @param statements the statements in order; only the first one can be a package statement, and none can yield,
     *        consume, or return, also not in the blocks of a statement of control flow, since a yield, a yield break,
     *        and a consume belong to a stream block, and a return to a function or a closure
     */
    public IProgramFragment(@Nonnull final List<IStatementFragment> statements) {
        this(statements, ImmutableMap.of());
    }

    /**
     * Creates a program.
     *
     * @param statements the statements in order; only the first one can be a package statement, and none can yield,
     *        consume, or return, also not in the blocks of a statement of control flow, since a yield, a yield break,
     *        and a consume belong to a stream block, and a return to a function or a closure
     * @param definitions the table of definitions, see {@link #definitions()}: for each identity, the definition that
     *        it identifies
     */
    public IProgramFragment(@Nonnull final List<IStatementFragment> statements,
                            @Nonnull final Map<IFunctionIdentityFragment, IFunctionDefinitionFragment> definitions) {
        this.statements = ImmutableList.copyOf(statements);
        this.definitions = ImmutableMap.copyOf(definitions);
        Statements.checkProgram(this.statements);
        this.definitions.forEach(IProgramFragment::checkDefinition);
    }

    /**
     * Checks that an identity identifies a definition: a template instance by its name and by its lack of type
     * parameters, and each other function by its identity, see {@link IFunctionIdentityFragment#of}.
     */
    private static void checkDefinition(@Nonnull final IFunctionIdentityFragment identity,
                                        @Nonnull final IFunctionDefinitionFragment definition) {
        if (identity.isInstance()) {
            Preconditions.checkArgument(identity.name().equals(definition.name())
                            && definition.typeParameters().isEmpty(),
                    "the definition of a template instance has the name of the template and no type parameters");
        } else {
            Preconditions.checkArgument(IFunctionIdentityFragment.isNamedByIdentity(definition)
                            && IFunctionIdentityFragment.of(definition).equals(identity),
                    "a table of definitions has each definition under its own identity");
        }
    }

    /**
     * {@return the statements in order}
     */
    @Nonnull
    public List<IStatementFragment> statements() {
        return statements;
    }

    /**
     * {@return the package statement of the program, its first statement, or empty if the program has none}
     */
    @Nonnull
    public Optional<IPackageStatementFragment> packageStatement() {
        return statements.stream()
                .findFirst()
                .filter(IPackageStatementFragment.class::isInstance)
                .map(IPackageStatementFragment.class::cast);
    }

    /**
     * {@return the table of definitions: for each identity that a reference of the program names, the definition that
     * it identifies, in the order of the first reference}
     */
    @Nonnull
    public Map<IFunctionIdentityFragment, IFunctionDefinitionFragment> definitions() {
        return definitions;
    }

    /**
     * Returns the definition of a function that a reference names by its identity.
     *
     * @param identity the identity
     * @return the definition
     * @throws IllegalArgumentException if the table of definitions has no definition for the identity
     */
    @Nonnull
    public IFunctionDefinitionFragment definition(@Nonnull final IFunctionIdentityFragment identity) {
        final IFunctionDefinitionFragment definition = definitions.get(identity);
        if (definition == null) {
            throw new IllegalArgumentException("the table of definitions of the program has no definition for the "
                    + "function " + identity.name());
        }
        return definition;
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IProgramFragment that && hashCode() == that.hashCode()
                && statements.equals(that.statements) && definitions.equals(that.definitions);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        if (definitions.isEmpty()) {
            // a program without definitions keeps the hash code of a program of its statements only
            return Objects.hash("program", statements);
        }
        return Objects.hash("program", statements, definitions);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IProgramFragment[statements=" + statements + ", definitions=" + definitions.keySet() + "]";
    }
}
