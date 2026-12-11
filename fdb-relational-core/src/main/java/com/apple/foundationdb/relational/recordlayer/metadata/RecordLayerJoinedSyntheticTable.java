/*
 * RecordLayerJoinedSyntheticTable.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2026 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.recordlayer.metadata;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Streams;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A synthetic table that joins two or more stored record types. Each combination of stored records satisfying every
 * join condition forms one synthetic record, so an index key can reference fields of several tables at once.
 *
 * <p>Every constituent is inner-joined; outer joins are not supported (yet). A join condition is an equality between a
 * column of one constituent and a column of another, which is exactly what
 * {@link com.apple.foundationdb.record.metadata.JoinedRecordTypeBuilder} accepts.
 */
@API(API.Status.EXPERIMENTAL)
public final class RecordLayerJoinedSyntheticTable extends RecordLayerSyntheticTable {

    @Nonnull
    private final List<JoinedConstituent> constituents;

    @Nonnull
    private final List<JoinCondition> joinConditions;

    private RecordLayerJoinedSyntheticTable(@Nonnull final List<JoinedConstituent> constituents,
                                            @Nonnull final List<JoinCondition> joinConditions,
                                            @Nonnull final Set<RecordLayerIndex> indexes,
                                            @Nonnull final Type.Record type) {
        super(indexes, type);
        this.constituents = List.copyOf(constituents);
        this.joinConditions = List.copyOf(joinConditions);
    }

    /**
     * The joined constituents, in the order they were registered.
     *
     * @return the constituents
     */
    @Nonnull
    public List<JoinedConstituent> getConstituents() {
        return constituents;
    }

    /**
     * The equalities relating the constituents.
     *
     * @return the join conditions
     */
    @Nonnull
    public List<JoinCondition> getJoinConditions() {
        return joinConditions;
    }

    /**
     * Every joined table, since a write to any of them maintains this table's indexes.
     */
    @Nonnull
    @Override
    public Set<String> getUnderlyingTableNames() {
        return constituents.stream()
                .map(JoinedConstituent::tableName)
                .collect(Collectors.toUnmodifiableSet());
    }

    /**
     * How a joined table of the given constituents and join conditions corresponds to an existing joined table, without
     * building it. Constituents are paired by the table they join, and a pairing is taken if it relates the paired
     * constituents by the same join conditions, whichever side of the equality each column is written on.
     *
     * @param constituents the joined constituents
     * @param joinConditions the equalities relating them
     * @param existing an existing joined table
     * @return for each of the given aliases, the alias of the constituent of {@code existing} it corresponds to, or
     * empty if {@code existing} does not produce the same synthetic records
     */
    @Nonnull
    public static Optional<AliasMap> findMatch(@Nonnull final List<JoinedConstituent> constituents,
                                               @Nonnull final List<JoinCondition> joinConditions,
                                               @Nonnull final RecordLayerJoinedSyntheticTable existing) {
        // number of join conditions do not match, bail out early
        if (joinConditions.size() != existing.joinConditions.size()) {
            return Optional.empty();
        }
        final var storageNames = storageNameByAlias(constituents);
        final var existingStorageNames = storageNameByAlias(existing.constituents);
        // constituents' stored names should match
        if (!ImmutableMultiset.copyOf(storageNames.values()).equals(ImmutableMultiset.copyOf(existingStorageNames.values()))) {
            return Optional.empty();
        }
        final var existingJoinConditions = inBothOrientations(existing.joinConditions);
        final Iterable<AliasMap> aliasMaps = AliasMap.emptyMap().findCompleteMatches(
                storageNames.keySet(), ignored -> ImmutableSet.of(),
                existingStorageNames.keySet(), ignored -> ImmutableSet.of(),
                (alias, existingAlias, ignored) -> storageNames.get(alias).equals(existingStorageNames.get(existingAlias)));
        return Streams.stream(aliasMaps)
                .filter(aliasMap -> inBothOrientations(renamed(joinConditions, aliasMap)).equals(existingJoinConditions))
                .findFirst();
    }

    /**
     * {@return the storage name of each constituent's table, by the constituent's alias, in registration order} The
     * order is the one pairings are enumerated in, so the same existing constituents are picked on every run.
     */
    @Nonnull
    private static Map<CorrelationIdentifier, String> storageNameByAlias(@Nonnull final List<JoinedConstituent> constituents) {
        final var storageNames = new LinkedHashMap<CorrelationIdentifier, String>();
        for (final var constituent : constituents) {
            storageNames.put(CorrelationIdentifier.of(constituent.alias()), constituent.tableStorageName());
        }
        return storageNames;
    }

    @Nonnull
    private static List<JoinCondition> renamed(@Nonnull final List<JoinCondition> joinConditions,
                                               @Nonnull final AliasMap aliasMap) {
        return joinConditions.stream()
                .map(condition -> new JoinCondition(
                        aliasMap.getTargetOrThrow(CorrelationIdentifier.of(condition.leftAlias())).getId(),
                        condition.leftExpression(),
                        aliasMap.getTargetOrThrow(CorrelationIdentifier.of(condition.rightAlias())).getId(),
                        condition.rightExpression()))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * {@return each join condition as written and with its sides swapped} An equality reads the same either way, so two
     * lists of join conditions relate their constituents in the same way exactly if these are equal.
     */
    @Nonnull
    private static ImmutableMultiset<JoinCondition> inBothOrientations(@Nonnull final List<JoinCondition> joinConditions) {
        final var conditions = ImmutableMultiset.<JoinCondition>builder();
        for (final var condition : joinConditions) {
            conditions.add(condition);
            conditions.add(new JoinCondition(condition.rightAlias(), condition.rightExpression(),
                    condition.leftAlias(), condition.leftExpression()));
        }
        return conditions.build();
    }

    @Nonnull
    @Override
    public RecordLayerJoinedSyntheticTable withIndex(@Nonnull final RecordLayerIndex index) {
        return new RecordLayerJoinedSyntheticTable(constituents, joinConditions, indexesWith(index), type);
    }

    @Override
    public boolean equals(final Object o) {
        return o instanceof RecordLayerJoinedSyntheticTable that
                && super.equals(o)
                && Objects.equals(constituents, that.constituents)
                && Objects.equals(joinConditions, that.joinConditions);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), constituents, joinConditions);
    }

    /**
     * One constituent of a {@link RecordLayerJoinedSyntheticTable}: a stored record type together with the correlation
     * the index definition referenced it by, which is also how the index key names it.
     *
     * @param alias the alias the constituent is registered under
     * @param tableName the joined table
     * @param tableStorageName the joined table by its protobuf storage name, which is how the record layer refers to it
     */
    @API(API.Status.EXPERIMENTAL)
    public record JoinedConstituent(@Nonnull String alias, @Nonnull String tableName,
                                    @Nonnull String tableStorageName) {
    }

    /**
     * An equality between a column of one constituent and a column of another. The expressions are the ones the record
     * layer stores and evaluates, kept verbatim so that a joined table read back out of
     * {@link com.apple.foundationdb.record.RecordMetaData} round-trips exactly.
     *
     * @param leftAlias the constituent the left column reads from
     * @param leftExpression the left column, relative to that constituent's record
     * @param rightAlias the constituent the right column reads from
     * @param rightExpression the right column, relative to that constituent's record
     */
    @API(API.Status.EXPERIMENTAL)
    public record JoinCondition(@Nonnull String leftAlias, @Nonnull KeyExpression leftExpression,
                                @Nonnull String rightAlias, @Nonnull KeyExpression rightExpression) {
    }

    @Nonnull
    public static Builder newBuilder(@Nonnull final Type.Record type) {
        return new Builder(type);
    }

    /**
     * Builder for {@link RecordLayerJoinedSyntheticTable}.
     */
    public static final class Builder implements RecordLayerSyntheticTable.Builder {

        @Nonnull
        private final List<JoinedConstituent> constituents = new ArrayList<>();
        @Nonnull
        private final List<JoinCondition> joinConditions = new ArrayList<>();
        @Nonnull
        private final ImmutableSet.Builder<RecordLayerIndex> indexes = ImmutableSet.builder();
        @Nonnull
        private final Type.Record type;

        private Builder(@Nonnull final Type.Record type) {
            this.type = type;
        }

        @Nonnull
        public Builder addConstituent(@Nonnull final JoinedConstituent constituent) {
            constituents.add(constituent);
            return this;
        }

        /**
         * Adds a constituent for a stored table, mirroring {@link RecordLayerIndex.Builder#setTableType(Type.Record)}.
         *
         * @param alias the correlation the definition referenced the table by
         * @param tableType the stored table
         * @return this builder
         */
        @Nonnull
        public Builder addConstituent(@Nonnull final String alias, @Nonnull final Type.Record tableType) {
            return addConstituent(new JoinedConstituent(alias, tableType.getName(),
                    Objects.requireNonNull(tableType.getStorageName())));
        }

        @Nonnull
        public Builder addJoinCondition(@Nonnull final JoinCondition joinCondition) {
            joinConditions.add(joinCondition);
            return this;
        }

        @Nonnull
        @Override
        public Type.Record getType() {
            return type;
        }

        @Nonnull
        @Override
        public Builder addIndex(@Nonnull final RecordLayerIndex index) {
            indexes.add(index);
            return this;
        }

        @Nonnull
        @Override
        public RecordLayerJoinedSyntheticTable build() {
            Assert.thatUnchecked(constituents.size() >= 2, ErrorCode.INVALID_SCHEMA_TEMPLATE,
                    () -> "joined table must have at least two constituents, found " + constituents.size());
            final Set<String> aliases = new LinkedHashSet<>();
            for (final JoinedConstituent constituent : constituents) {
                Assert.thatUnchecked(aliases.add(constituent.alias()), ErrorCode.INVALID_SCHEMA_TEMPLATE,
                        "duplicate constituent alias '%s' in joined table", constituent.alias());
            }
            for (final JoinCondition joinCondition : joinConditions) {
                Assert.thatUnchecked(aliases.contains(joinCondition.leftAlias()), ErrorCode.INVALID_SCHEMA_TEMPLATE,
                        () -> "join condition references unknown constituent '" + joinCondition.leftAlias() + "'");
                Assert.thatUnchecked(aliases.contains(joinCondition.rightAlias()), ErrorCode.INVALID_SCHEMA_TEMPLATE,
                        () -> "join condition references unknown constituent '" + joinCondition.rightAlias() + "'");
                Assert.thatUnchecked(!joinCondition.leftAlias().equals(joinCondition.rightAlias()),
                        ErrorCode.INVALID_SCHEMA_TEMPLATE,
                        "join condition relates constituent '%s' to itself", joinCondition.leftAlias());
                Assert.thatUnchecked(joinCondition.leftExpression().getColumnSize()
                                == joinCondition.rightExpression().getColumnSize(),
                        ErrorCode.INVALID_SCHEMA_TEMPLATE,
                        "join condition sides of constituents '%s' and '%s' are not the same size",
                        joinCondition.leftAlias(), joinCondition.rightAlias());
            }
            return new RecordLayerJoinedSyntheticTable(constituents, joinConditions, indexes.build(), type);
        }
    }
}
