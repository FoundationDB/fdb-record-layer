/*
 * SyntheticTableGenerator.java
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

package com.apple.foundationdb.relational.recordlayer.query.ddl;

import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSyntheticTable;
import com.apple.foundationdb.relational.util.Assert;

import javax.annotation.Nonnull;
import java.util.Optional;

/**
 * Generator for synthetic table an index is defined on - for the index definitions that need one.
 *
 * <p>Each kind decides for itself whether a definition needs it, what it cannot express, and how the index key reads
 * against it. {@link SyntheticTableGeneratorFactory} is the one place that picks between them, and they are mutually
 * exclusive: unnesting within a join does not compose yet.
 *
 * <p>An index need not be defined on a synthetic table of its own. If the schema template already has one producing the
 * same synthetic records as the table {@link #generate} would build, up to a renaming of their constituents,
 * {@link #rebaseOnExistingIfPossible} finds it and yields the same generator defined on that
 * table instead, without building one.
 */
abstract sealed class SyntheticTableGenerator
        permits RecordLayerJoinedSyntheticTableGenerator, RecordLayerUnnestedSyntheticTableGenerator {

    @Nonnull
    private final Type.Record syntheticType;

    private final boolean isOnExistingType;

    SyntheticTableGenerator(@Nonnull Type.Record syntheticType, final boolean isOnExistingType) {
        this.syntheticType = syntheticType;
        this.isOnExistingType = isOnExistingType;
    }

    /**
     * {@return the record type of the synthetic table the index is defined on} Either the type of a new table, or that
     * of the existing table this generator was rebased onto.
     */
    @Nonnull
    public final Type.Record getType() {
        return syntheticType;
    }

    /**
     * The same index, made of the synthetic table rather than the stored records: the projection and ordering are
     * re-expressed in the synthetic table's coordinates, so that they translate as ordinary field paths.
     *
     * @param spec what the index is made of, resolved against the stored records
     * @return the {@link IndexSpec}, in the synthetic table's coordinates
     */
    @Nonnull
    abstract IndexSpec rewrite(@Nonnull IndexSpec spec);

    /**
     * {@return a builder for the synthetic table, without any index} Its name and record type are those of
     * {@link #getType()}.
     */
    @Nonnull
    protected abstract RecordLayerSyntheticTable.Builder generate();

    /**
     * How the synthetic table {@link #generate} would build corresponds to an existing one.
     *
     * @param existing a synthetic table of the schema template, of any kind
     * @return for each of this generator's constituents, the constituent of {@code existing} it corresponds to, or
     * empty if {@code existing} does not produce the same synthetic records
     */
    @Nonnull
    protected abstract Optional<AliasMap> findMatch(@Nonnull RecordLayerSyntheticTable existing);

    /**
     * The same generator, defined on an existing synthetic table rather than on one of its own: its constituents are
     * renamed to those of the existing table, and the existing table's name and record type are used, so that
     * {@link #rewrite} expresses the index in the existing table's terms.
     *
     * @param existingType the record type of an existing synthetic table producing the same synthetic records as the
     * one {@link #generate} would build, as found by {@link #rebaseOnExistingIfPossible}
     * @param aliasMap for each of this generator's constituents, the constituent of the existing table it corresponds to
     * @return the generator defined on the existing table
     */
    @Nonnull
    protected abstract SyntheticTableGenerator forEquivalent(@Nonnull Type.Record existingType, @Nonnull AliasMap aliasMap);

    public final SyntheticTableGenerator rebaseOnExistingIfPossible(@Nonnull RecordLayerSchemaTemplate.Builder schemaTemplateBuilder) {
        // check if any of the existing synthetic table can be useful
        verifyIsNotOnExistingType();
        final SyntheticTableGenerator rebased = schemaTemplateBuilder.findSyntheticTable(existing -> findMatch(existing)
                .map(aliasMap -> forEquivalent(existing.getType(), aliasMap))
                .orElse(null));
        return rebased == null ? this : rebased;
    }

    private void verifyIsNotOnExistingType() {
        Assert.thatUnchecked(!isOnExistingType, ErrorCode.INTERNAL_ERROR,
                "SyntheticTableGenerator is already on an existing type that is registered.");
    }

    public final void registerIfNeeded(@Nonnull RecordLayerSchemaTemplate.Builder builder) {
        if (!isOnExistingType) {
            builder.addSyntheticTable(generate().build());
        }
    }
}
