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
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSyntheticTable;

import javax.annotation.Nonnull;
import java.util.Optional;
import java.util.function.Function;

/**
 * Generator for synthetic table an index is defined on - for the index definitions that need one.
 *
 * <p>Each kind decides for itself whether a definition needs it, what it cannot express, and how the index key reads
 * against it. {@link SyntheticTableGeneratorFactory} is the one place that picks between them, and they are mutually
 * exclusive: unnesting within a join does not compose yet.
 *
 * <p>An index need not be defined on a synthetic table of its own. If the schema template already has one producing the
 * same synthetic records as the table {@link #generate} would build, up to a renaming of their constituents,
 * {@link #findEquivalent} finds it, and {@link #forEquivalent} yields the same generator defined on that
 * table instead, without building one.
 */
interface SyntheticTableGenerator {

    /**
     * Rejects what this kind of synthetic table generator cannot work with, separately from the definitions
     * {@link IndexSpec#checkValidity} rejects for any index at all.
     *
     * @param spec what the index is made of
     */
    void checkSupported(@Nonnull IndexSpec spec);

    /**
     * The same index, made of the synthetic table rather than the stored records: the projection and ordering are
     * re-expressed in the synthetic table's coordinates, so that they translate as ordinary field paths.
     *
     * @param spec what the index is made of, resolved against the stored records
     * @return the {@link IndexSpec}, in the synthetic table's coordinates
     */
    @Nonnull
    IndexSpec rewrite(@Nonnull IndexSpec spec);

    @Nonnull
    Type.Record getType();

    /**
     * {@return the synthetic table, without any index} Every call builds the same table, named and typed as
     * {@link #getType()} is. Only called once the definition is known to need a synthetic table of its own.
     */
    @Nonnull
    RecordLayerSyntheticTable.Builder generate();

    /**
     * Finds the first synthetic table of the schema template producing the same synthetic records as the one
     * {@link #generate} would build, up to a renaming of their constituents.
     *
     * @param schemaTemplateBuilder the schema template to search
     * @return the existing table and how this generator's constituents correspond to its own, or empty if there is none
     */
    @Nonnull
    Optional<EquivalentTable> findEquivalent(@Nonnull RecordLayerSchemaTemplate.Builder schemaTemplateBuilder);

    /**
     * The same generator, defined on an existing synthetic table rather than on one of its own: its constituents are
     * renamed to those of the existing table, and the existing table's name and record type are used, so that
     * {@link #rewrite} expresses the index in the existing table's terms.
     *
     * @param equivalentTable an existing synthetic table producing the same synthetic records as the one
     * {@link #generate} would build, as found by {@link #findEquivalent}
     * @return the generator defined on the existing table
     */
    @Nonnull
    SyntheticTableGenerator forEquivalent(@Nonnull EquivalentTable equivalentTable);

    /**
     * {@return the first synthetic table of the schema template of the given kind that {@code findMatch} matches}
     *
     * @param schemaTemplateBuilder the schema template to search
     * @param tableClass the kind of synthetic table a generator builds
     * @param findMatch for an existing table of that kind, how the generator's constituents correspond to its own, or
     * empty if it does not produce the same synthetic records
     * @param <T> the kind of synthetic table a generator builds
     */
    @Nonnull
    static <T extends RecordLayerSyntheticTable> Optional<EquivalentTable> findFirstEquivalentTable(
            @Nonnull final RecordLayerSchemaTemplate.Builder schemaTemplateBuilder,
            @Nonnull final Class<T> tableClass,
            @Nonnull final Function<T, Optional<AliasMap>> findMatch) {
        for (final var existing : schemaTemplateBuilder.getSyntheticTables()) {
            if (tableClass.isInstance(existing)) {
                final var aliasMap = findMatch.apply(tableClass.cast(existing));
                if (aliasMap.isPresent()) {
                    return Optional.of(new EquivalentTable(existing, aliasMap.get()));
                }
            }
        }
        return Optional.empty();
    }

    /**
     * An existing synthetic table producing the same synthetic records as the one a generator would build, up to a
     * renaming of their constituents. The constituents of two such tables read the same stored tables through the same
     * fields, so they are of the same types.
     *
     * @param table the existing synthetic table
     * @param aliasMap for each of the generator's constituents, the constituent of {@code table} it corresponds to
     */
    record EquivalentTable(@Nonnull RecordLayerSyntheticTable table, @Nonnull AliasMap aliasMap) {
    }
}
