/*
 * RecordLayerUnnestedSyntheticTable.java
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
import com.apple.foundationdb.record.ObjectPlanHash;
import com.apple.foundationdb.record.metadata.expressions.FieldKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.metadata.expressions.NestingKeyExpression;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Streams;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * A synthetic record type that unnests one or more struct array fields of a stored record type. Each
 * combination of a stored record and one element from each unnested array forms a single synthetic record,
 * so an index key can reference several fields of the same element without fanning out over the array once
 * per reference.
 *
 * <p>Only struct arrays become constituents; a scalar array contributes at most one key column, so it stays
 * a fan-out in the index key expression. A constituent's array lives either on the stored record or, for
 * chained unnesting, on another constituent's element type. The nesting expression that reaches the elements
 * carries the {@code FanOut}, and its shape follows how the array is stored: a nullable array is wrapped as
 * {@code { repeated T values; }}, while a non-nullable one is a plain repeated field.
 */
@API(API.Status.EXPERIMENTAL)
public final class RecordLayerUnnestedSyntheticTable extends RecordLayerSyntheticTable {

    @Nonnull
    private final String alias;

    @Nonnull
    private final String parentTableName;

    @Nonnull
    private final String parentTableStorageName;

    @Nonnull
    private final List<NestedConstituent> constituents;

    @Nonnull
    private final Supplier<Fingerprint> fingerprint;

    @Nonnull
    private final Supplier<ConstituentTree> constituentTree;

    private RecordLayerUnnestedSyntheticTable(@Nonnull final String alias,
                                              @Nonnull final String parentTableName,
                                              @Nonnull final String parentTableStorageName,
                                              @Nonnull final List<NestedConstituent> constituents,
                                              @Nonnull final Set<RecordLayerIndex> indexes,
                                              @Nonnull final Type.Record recordType) {
        super(indexes, recordType);
        this.alias = alias;
        this.parentTableName = parentTableName;
        this.parentTableStorageName = parentTableStorageName;
        this.constituents = ImmutableList.copyOf(constituents);
        this.fingerprint = Suppliers.memoize(() -> generateFingerprint(parentTableStorageName, alias, this.constituents));
        this.constituentTree = Suppliers.memoize(() -> new ConstituentTree(alias, this.constituents));
    }

    @Nonnull
    public String getAlias() {
        return alias;
    }

    @Nonnull
    public String getParentTableStorageName() {
        return parentTableStorageName;
    }

    @Nonnull
    public List<NestedConstituent> getConstituents() {
        return constituents;
    }

    @Nonnull
    @Override
    public Set<String> getUnderlyingTableNames() {
        return Set.of(parentTableName);
    }

    /**
     * {@inheritDoc}
     *
     * <p>See {@link #generateFingerprint}.
     */
    @Nonnull
    @Override
    public Fingerprint getFingerprint() {
        return fingerprint.get();
    }

    /**
     * How an unnested table of the given constituents corresponds to existing unnested tables of the same fingerprint,
     * without building it.
     *
     * @param parentAlias the alias of the parent constituent
     * @param constituents the nested constituents
     * @return for an existing unnested table of the same fingerprint, for each of the given aliases the alias of the
     * constituent it corresponds to, or empty if the existing table does not produce the same synthetic records
     */
    @Nonnull
    public static Function<RecordLayerUnnestedSyntheticTable, Optional<Map<String, String>>> matcher(
            @Nonnull final String parentAlias, @Nonnull final List<NestedConstituent> constituents) {
        final var tree = new ConstituentTree(parentAlias, constituents);
        return existing -> tree.matchOnto(existing.constituentTree.get());
    }

    /**
     * The fingerprint of an unnested table of the given constituents.
     *
     * @param parentTableStorageName the storage name of the stored table the constituents are unnested from
     * @param parentAlias the alias of the parent constituent
     * @param constituents the nested constituents
     * @return the fingerprint
     */
    @Nonnull
    public static Fingerprint generateFingerprint(
            @Nonnull final String parentTableStorageName, @Nonnull final String parentAlias,
            @Nonnull final List<NestedConstituent> constituents) {
        final Map<String, List<NestedConstituent>> childrenByAlias = new HashMap<>();
        for (final var constituent : constituents) {
            childrenByAlias.computeIfAbsent(constituent.getParentAlias(), ignored -> new ArrayList<>()).add(constituent);
        }
        return new Fingerprint(parentTableStorageName, nestingsOf(parentAlias, childrenByAlias));
    }

    @Nonnull
    private static ImmutableMultiset<Fingerprint.Nesting> nestingsOf(
            @Nonnull final String alias, @Nonnull final Map<String, List<NestedConstituent>> childrenByAlias) {
        return childrenByAlias.getOrDefault(alias, List.of()).stream()
                .map(child -> new Fingerprint.Nesting(child.getNestingExpression(),
                        nestingsOf(child.getAlias(), childrenByAlias)))
                .collect(ImmutableMultiset.toImmutableMultiset());
    }

    @Nonnull
    @Override
    public RecordLayerUnnestedSyntheticTable withIndex(@Nonnull final RecordLayerIndex index) {
        return new RecordLayerUnnestedSyntheticTable(alias, parentTableName, parentTableStorageName, constituents,
                indexesWith(index), type);
    }

    @Override
    public boolean equals(final Object o) {
        return o instanceof RecordLayerUnnestedSyntheticTable that
                && super.equals(o)
                && Objects.equals(alias, that.alias)
                && Objects.equals(parentTableName, that.parentTableName)
                && Objects.equals(parentTableStorageName, that.parentTableStorageName)
                && Objects.equals(constituents, that.constituents);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), alias, parentTableName, parentTableStorageName, constituents);
    }

    /**
     * The constituents of an unnested table as a tree rooted at the parent, each constituent depending on the one it is
     * unnested from. A correspondence is sought the way the planner matches quantifiers, the parent first and every
     * constituent after the one it is unnested from: a constituent corresponds to one reached by the same nesting
     * expression from the counterpart of its own parent.
     */
    private static final class ConstituentTree {

        /**
         * The parent's alias, then those of the nested constituents in registration order.
         */
        @Nonnull
        private final ImmutableSet<CorrelationIdentifier> aliases;

        @Nonnull
        private final Map<CorrelationIdentifier, CorrelationIdentifier> parentByAlias;

        @Nonnull
        private final Map<CorrelationIdentifier, KeyExpression> nestingByAlias;

        private ConstituentTree(@Nonnull final String parentAlias, @Nonnull final List<NestedConstituent> constituents) {
            final var aliasesBuilder = ImmutableSet.<CorrelationIdentifier>builder().add(CorrelationIdentifier.of(parentAlias));
            final var parents = ImmutableMap.<CorrelationIdentifier, CorrelationIdentifier>builder();
            final var nestings = ImmutableMap.<CorrelationIdentifier, KeyExpression>builder();
            for (final var constituent : constituents) {
                final var alias = CorrelationIdentifier.of(constituent.getAlias());
                aliasesBuilder.add(alias);
                parents.put(alias, CorrelationIdentifier.of(constituent.getParentAlias()));
                nestings.put(alias, constituent.getNestingExpression());
            }
            this.aliases = aliasesBuilder.build();
            this.parentByAlias = parents.build();
            this.nestingByAlias = nestings.build();
        }

        @Nonnull
        private Set<CorrelationIdentifier> dependsOn(@Nonnull final CorrelationIdentifier alias) {
            final var parent = parentByAlias.get(alias);
            return parent == null ? ImmutableSet.of() : ImmutableSet.of(parent);
        }

        /**
         * Matches this tree onto another one of the same fingerprint.
         *
         * @param other a tree of an unnested table of the same fingerprint
         * @return for each alias of this tree, the alias of the constituent of {@code other} it corresponds to, or empty
         * if there is no such correspondence
         */
        @Nonnull
        private Optional<Map<String, String>> matchOnto(@Nonnull final ConstituentTree other) {
            // The match predicate is handed the bindings of the constituents an alias depends on, so its parent's
            // counterpart is known by the time it is matched. The parent is the only constituent without a nesting
            // expression, so it can only correspond to the other parent.
            final Iterable<AliasMap> bijections = AliasMap.emptyMap().findCompleteMatches(
                    aliases, this::dependsOn, other.aliases, other::dependsOn,
                    (alias, otherAlias, boundParents) -> {
                        final var nesting = nestingByAlias.get(alias);
                        if (!Objects.equals(nesting, other.nestingByAlias.get(otherAlias))) {
                            return false;
                        }
                        return nesting == null
                                || Objects.equals(other.parentByAlias.get(otherAlias),
                                        boundParents.getTarget(parentByAlias.get(alias)));
                    });
            return Streams.stream(bijections)
                    .findFirst()
                    .map(bijection -> bijection.entrySet().stream()
                            .collect(ImmutableMap.toImmutableMap(entry -> entry.getKey().getId(),
                                    entry -> entry.getValue().getId())));
        }
    }

    /**
     * What two unnested tables share exactly if they produce the same synthetic records up to a renaming of their
     * constituents: the stored table they unnest, and the tree of constituents rooted at it without their aliases. Each
     * constituent is its nesting expression together with the constituents unnested from it, as a multiset, so the
     * order the constituents were registered in does not matter either.
     */
    @API(API.Status.EXPERIMENTAL)
    public static final class Fingerprint extends RecordLayerSyntheticTable.Fingerprint<RecordLayerUnnestedSyntheticTable> {
        @Nonnull
        private static final ObjectPlanHash BASE_HASH = new ObjectPlanHash("Unnested-Fingerprint");

        @Nonnull
        private final String parentTableStorageName;

        @Nonnull
        private final ImmutableMultiset<Nesting> nestings;

        /**
         * A fingerprint of an unnested table.
         *
         * @param parentTableStorageName the storage name of the stored table the constituents are unnested from
         * @param nestings the constituents unnested from the stored record
         */
        public Fingerprint(@Nonnull final String parentTableStorageName,
                           @Nonnull final ImmutableMultiset<Nesting> nestings) {
            super(RecordLayerUnnestedSyntheticTable.class);
            this.parentTableStorageName = parentTableStorageName;
            this.nestings = nestings;
        }

        @Override
        protected int structuralHashCode() {
            return Objects.hash(BASE_HASH, parentTableStorageName, nestings);
        }

        @Override
        protected boolean structurallyEquals(@Nonnull final RecordLayerSyntheticTable.Fingerprint<RecordLayerUnnestedSyntheticTable> other) {
            final var that = (Fingerprint)other;
            return parentTableStorageName.equals(that.parentTableStorageName) && nestings.equals(that.nestings);
        }

        /**
         * A constituent without its alias: how it is reached from the constituent it is unnested from, and the
         * constituents unnested from it in turn.
         *
         * @param nestingExpression the constituent's nesting expression
         * @param nestings the constituents unnested from it
         */
        @API(API.Status.EXPERIMENTAL)
        public record Nesting(@Nonnull KeyExpression nestingExpression, @Nonnull ImmutableMultiset<Nesting> nestings) {
            @Override
            public boolean equals(final Object o) {
                return o instanceof Nesting that
                        && nestingExpression.equals(that.nestingExpression)
                        && nestings.equals(that.nestings);
            }

            /**
             * Spelled out, as the hash code of a record is left to the implementation, while that of a key expression
             * is derived from its field names and fan types.
             */
            @Override
            public int hashCode() {
                return Objects.hash(nestingExpression, nestings);
            }
        }
    }

    /**
     * A nested constituent of an {@link RecordLayerUnnestedSyntheticTable}, representing one array fan-out.
     * The {@code parentAlias} is the alias of the constituent from which this one is unnested. For a
     * single-level unnesting this is the stored-record parent alias; for chained unnesting it is the
     * alias of the immediately preceding nested constituent.
     */
    public static final class NestedConstituent {

        @Nonnull
        private final String alias;

        @Nonnull
        private final String parentAlias;

        @Nonnull
        private final KeyExpression nestingExpression;

        @Nonnull
        private final List<String> fieldPath;

        public NestedConstituent(@Nonnull final String alias,
                                 @Nonnull final String parentAlias,
                                 @Nonnull final KeyExpression nestingExpression) {
            this.alias = alias;
            this.parentAlias = parentAlias;
            this.nestingExpression = nestingExpression;
            this.fieldPath = computeFieldPath(alias, nestingExpression);
        }

        @Nonnull
        public String getAlias() {
            return alias;
        }

        @Nonnull
        public String getParentAlias() {
            return parentAlias;
        }

        /**
         * Expression navigating from the owning constituent's record down to this constituent's elements. This is
         * the same expression the record layer stores and evaluates.
         */
        @Nonnull
        public KeyExpression getNestingExpression() {
            return nestingExpression;
        }

        @Override
        public boolean equals(final Object o) {
            return o instanceof NestedConstituent that
                    && Objects.equals(alias, that.alias)
                    && Objects.equals(parentAlias, that.parentAlias)
                    && Objects.equals(nestingExpression, that.nestingExpression);
        }

        @Override
        public int hashCode() {
            return Objects.hash(alias, parentAlias, nestingExpression);
        }

        /**
         * The chain of proto field names that {@link #getNestingExpression()} walks, e.g. {@code [scores]} for a
         * plain repeated field, or {@code [scores, values]} for a nullable array stored wrapped.
         */
        @Nonnull
        public List<String> getFieldPath() {
            return fieldPath;
        }

        /**
         * Walks the nesting expression into the chain of field names the serializer follows to reach the element
         * descriptor.
         *
         * @param alias the constituent's alias, for the rejection message
         * @param nestingExpression the expression navigating to the constituent's elements
         * @return the field names the expression walks, outermost first
         */
        @Nonnull
        private static List<String> computeFieldPath(@Nonnull final String alias,
                                                    @Nonnull final KeyExpression nestingExpression) {
            final ImmutableList.Builder<String> fieldPath = ImmutableList.builder();
            KeyExpression remaining = nestingExpression;
            while (remaining instanceof NestingKeyExpression nesting) {
                fieldPath.add(nesting.getParent().getFieldName());
                remaining = nesting.getChild();
            }
            Assert.thatUnchecked(remaining instanceof FieldKeyExpression, ErrorCode.INVALID_SCHEMA_TEMPLATE,
                    "unsupported nesting expression '%s' for constituent '%s'", nestingExpression, alias);
            fieldPath.add(((FieldKeyExpression)remaining).getFieldName());
            return fieldPath.build();
        }
    }

    @Nonnull
    public static Builder newBuilder(@Nonnull final Type.Record type) {
        return new Builder(type);
    }

    /**
     * Builder for {@link RecordLayerUnnestedSyntheticTable}.
     *
     * <p>{@link #build()} checks the constituents to form a tree rooted at the stored record. It rejects a
     * table with no nested constituent, a duplicate alias, and a constituent whose parent alias is not the parent
     * constituent's or an earlier constituent's.
     */
    public static final class Builder implements RecordLayerSyntheticTable.Builder {

        @Nullable
        private String alias;
        @Nullable
        private String parentTableName;
        @Nullable
        private String parentTableStorageName;
        @Nonnull
        private final List<NestedConstituent> constituents = new ArrayList<>();
        @Nonnull
        private final ImmutableSet.Builder<RecordLayerIndex> indexes = ImmutableSet.builder();
        @Nonnull
        private final Type.Record type;

        private Builder(@Nonnull final Type.Record type) {
            this.type = type;
        }

        @Nonnull
        public Builder setAlias(@Nonnull final String alias) {
            this.alias = alias;
            return this;
        }

        @Nonnull
        public Builder setParentTableType(@Nonnull final Type.Record tableType) {
            this.parentTableName = tableType.getName();
            this.parentTableStorageName = tableType.getStorageName();
            return this;
        }

        @Nonnull
        public Builder addConstituent(@Nonnull final NestedConstituent constituent) {
            constituents.add(constituent);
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
        public RecordLayerUnnestedSyntheticTable build() {
            Assert.notNullUnchecked(alias, "parent constituent alias is not set");
            Assert.notNullUnchecked(parentTableName, "parent table type is not set");
            Assert.thatUnchecked(!constituents.isEmpty(), "unnested type has no nested constituents");
            final Set<String> aliases = new LinkedHashSet<>();
            aliases.add(alias);
            for (final NestedConstituent constituent : constituents) {
                Assert.thatUnchecked(aliases.contains(constituent.getParentAlias()),
                        ErrorCode.INVALID_SCHEMA_TEMPLATE,
                        "constituent parent alias '%s' is not a known alias", constituent.getParentAlias());
                final var isUnique = aliases.add(constituent.getAlias());
                Assert.thatUnchecked(isUnique, ErrorCode.INVALID_SCHEMA_TEMPLATE,
                        "duplicate constituent alias '%s' in unnested type", constituent.getAlias());
            }
            return new RecordLayerUnnestedSyntheticTable(alias, parentTableName, parentTableStorageName,
                    constituents, indexes.build(), type);
        }
    }
}
