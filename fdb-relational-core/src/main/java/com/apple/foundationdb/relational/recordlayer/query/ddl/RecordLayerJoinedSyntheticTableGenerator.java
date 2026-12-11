/*
 * RecordLayerJoinedSyntheticTableGenerator.java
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

import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.predicates.AndPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.PredicateWithValueAndRanges;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QueriedValue;
import com.apple.foundationdb.record.query.plan.cascades.values.SimpleValueVisitor;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.util.pair.NonnullPair;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.recordlayer.metadata.DataTypeUtils;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerJoinedSyntheticTable;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSyntheticTable;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerTable;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Collection;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;

/**
 * Builds the joined synthetic table an index is defined on, for a definition whose columns come from more than one
 * stored table.
 *
 * <p>Every constituent is inner-joined, one per joined table. The equalities relating
 * the tables become the synthetic table's join conditions — a joined record is precisely the combination of stored
 * records that satisfies them, so there is nothing left to filter.
 */
final class RecordLayerJoinedSyntheticTableGenerator implements SyntheticTableGenerator {

    private static final String JOINED_TABLE_NAME_PREFIX = "__joined_";

    /**
     * Prefixes the numbered alias of each joined constituent.
     */
    private static final String CONSTITUENT_ALIAS_PREFIX = "joined_";

    /**
     * The joined tables, by the correlation each is bound to, each already named with the alias it is registered under.
     */
    @Nonnull
    private final Map<CorrelationIdentifier, ConstituentInfo> constituents;

    /**
     * What the plan's quantifiers stand for, which is the shape {@link #checkSupported} judges.
     */
    @Nonnull
    private final QuantifierValues quantifierValues;

    /**
     * The equalities relating the constituents, and the filters the definition applies on top of them. The filters are
     * stored with the index and evaluated against the joined record, so that only the joined records the definition
     * asks for are indexed.
     *
     * <p>Split on demand rather than on construction, so that {@link #checkSupported} gets to reject an unsupported
     * shape before the definition's predicates are read as a join.
     */
    @Nonnull
    private final Supplier<SplitPredicates> split;

    @Nonnull
    private final Map<String, RecordLayerTable> tableByStorageName;

    @Nonnull
    private final String syntheticTableName;

    @Nonnull
    private final Supplier<Type.Record> syntheticType;

    private RecordLayerJoinedSyntheticTableGenerator(@Nonnull final Map<CorrelationIdentifier, ConstituentInfo> constituents,
                                       @Nullable final QueryPredicate predicate,
                                       @Nonnull final Set<RecordLayerTable> sourceTables,
                                       @Nonnull final QuantifierValues quantifierValues,
                                       @Nonnull final String syntheticTableName) {
        this(constituents, quantifierValues,
                Suppliers.memoize(() -> SplitPredicates.of(predicate, constituents.keySet())),
                sourceTables.stream().collect(ImmutableMap.toImmutableMap(table ->
                        Objects.requireNonNull(table.getType().getStorageName()), Function.identity(), (first, second) -> first)),
                syntheticTableName, null);
    }

    /**
     * A generator for a synthetic table of its own, or, given the record type of an existing synthetic table, for that
     * one.
     *
     * @param existingType the record type of the existing synthetic table the index is defined on, {@code null} for a
     * synthetic table of its own
     */
    private RecordLayerJoinedSyntheticTableGenerator(@Nonnull final Map<CorrelationIdentifier, ConstituentInfo> constituents,
                                       @Nonnull final QuantifierValues quantifierValues,
                                       @Nonnull final Supplier<SplitPredicates> split,
                                       @Nonnull final Map<String, RecordLayerTable> tableByStorageName,
                                       @Nonnull final String syntheticTableName,
                                       @Nullable final Type.Record existingType) {
        this.constituents = constituents;
        this.quantifierValues = quantifierValues;
        this.split = split;
        this.tableByStorageName = tableByStorageName;
        this.syntheticTableName = syntheticTableName;
        this.syntheticType = existingType == null ? Suppliers.memoize(this::computeSyntheticType) : () -> existingType;
    }

    /**
     * A generator for the index's joined synthetic table, the definition having been found to range over more than one
     * stored table.
     *
     * @param spec what the index is made of, whose predicate carries the join conditions
     * @param indexName the name the definition gives the index
     * @param quantifierValues what the plan's quantifiers stand for, and which of them are stored tables
     * @return a generator for the synthetic table, which every join needs
     */
    @Nonnull
    static Optional<RecordLayerJoinedSyntheticTableGenerator> initIfNeeded(@Nonnull final IndexSpec spec,
                                                                           @Nonnull final String indexName,
                                                                           @Nonnull final QuantifierValues quantifierValues) {
        final var constituents = nameConstituents(quantifierValues.getConstituents());
        // A synthetic table exists for one index, so its name carries that index's.
        final var syntheticTableName = JOINED_TABLE_NAME_PREFIX + indexName;
        return Optional.of(new RecordLayerJoinedSyntheticTableGenerator(constituents, spec.predicate(),
                spec.source().tables().keySet(), quantifierValues, syntheticTableName));
    }

    /**
     * Assigns each joined table a numbered constituent alias, rather than one taken from the plan's correlations, whose
     * values differ between runs of the same DDL. The numbers follow the order the tables were found in, which is the
     * same for the same DDL, so that it always yields the same metadata.
     *
     * @param constituents the joined tables, by the correlation each is bound to
     * @return the same tables, each with the alias it is registered under
     */
    @Nonnull
    private static Map<CorrelationIdentifier, ConstituentInfo> nameConstituents(
            @Nonnull final Map<CorrelationIdentifier, NonnullPair<String, RelationalExpression>> constituents) {
        final var named = ImmutableMap.<CorrelationIdentifier, ConstituentInfo>builder();
        var ordinal = 0;
        for (final var entry : constituents.entrySet()) {
            named.put(entry.getKey(),
                    new ConstituentInfo(CONSTITUENT_ALIAS_PREFIX + ordinal++, entry.getValue().getLeft()));
        }
        return named.build();
    }

    /**
     * One joined constituent: the alias it is registered under, and the stored record type it stands for.
     */
    private record ConstituentInfo(@Nonnull String alias, @Nonnull String recordTypeName) {
    }

    /**
     * Rejects what a joined synthetic table cannot express, separately from the definitions
     * {@link IndexSpec#checkValidity} rejects for any index.
     *
     * @param spec what the index is made of
     */
    @Override
    public void checkSupported(@Nonnull final IndexSpec spec) {
        final var projection = spec.projection();
        Assert.thatUnchecked(projection.aggregate() == null, ErrorCode.UNSUPPORTED_OPERATION,
                "Unsupported index definition, an aggregate cannot be defined on a joined synthetic table");
        Assert.thatUnchecked(spec.groupBy() == null, ErrorCode.UNSUPPORTED_OPERATION,
                "Unsupported index definition, a group by cannot be defined on a joined synthetic table");
        // Reject OUTER JOINs. A null-on-empty quantifier can come either from an OUTER JOIN or from an ungrouped
        // aggregate; the latter case has already been checked above.
        Assert.thatUnchecked(!quantifierValues.hasNullOnEmptyQuantifier(), ErrorCode.UNSUPPORTED_OPERATION,
                "Unsupported index definition, an outer join is not supported on an index over a joined synthetic table");
        // A join's conditions are read off the predicates of the select its tables are quantifiers of, so every table
        // has to be a quantifier of the same one: tables in nested selects are not related by any one select's predicates.
        Assert.thatUnchecked(shareOneOwner(quantifierValues.getConstituents().values()), ErrorCode.UNSUPPORTED_OPERATION,
                "Unsupported index definition, the joined tables must be selected from directly rather than through a subquery");
        // The row version belongs to a stored record, and a joined record has none of its own: taking one constituent's
        // would make the index depend on which side it was read through.
        Assert.thatUnchecked(projection.versionValues().isEmpty(), ErrorCode.UNSUPPORTED_OPERATION,
                "Unsupported index definition, a version column cannot be part of an index over a joined synthetic table");
        final var predicates = split.get();
        // Every table has to be related to the others, directly or through another table: one left out would be joined
        // to every combination of the rest, which is never what an index wants and is maintained on every insert into it.
        Assert.thatUnchecked(relatesEveryConstituent(predicates.joinConditions(), constituents), ErrorCode.UNSUPPORTED_OPERATION,
                "Unsupported index definition, an index over more than one table requires a join condition relating them, every table to the others");
    }

    private static boolean relatesEveryConstituent(@Nonnull final List<JoinCondition> joinConditions,
                                                   @Nonnull Map<CorrelationIdentifier, ConstituentInfo> constituents) {
        final var related = new HashSet<CorrelationIdentifier>();
        related.add(constituents.keySet().iterator().next());
        var grew = true;
        while (grew) {
            grew = false;
            for (final var condition : joinConditions) {
                if (related.contains(condition.leftAlias()) || related.contains(condition.rightAlias())) {
                    grew |= related.add(condition.leftAlias());
                    grew |= related.add(condition.rightAlias());
                }
            }
        }
        return related.size() == constituents.size();
    }

    /**
     * Whether the tables are all quantifiers of one expression.
     */
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    private static boolean shareOneOwner(@Nonnull final Collection<NonnullPair<String, RelationalExpression>> constituents) {
        final var owner = constituents.iterator().next().getRight();
        return constituents.stream().allMatch(constituent -> constituent.getRight() == owner);
    }

    /**
     * Whether a predicate is an equality between columns of two different constituents. If so, represent it as a
     * {@link JoinCondition}.
     */
    @Nonnull
    private static Optional<JoinCondition> asJoinCondition(@Nonnull final QueryPredicate predicate,
                                                           @Nonnull final Set<CorrelationIdentifier> constituents) {
        if (!(predicate instanceof final PredicateWithValueAndRanges withRanges)) {
            return Optional.empty();
        }
        final var comparisons = withRanges.getComparisons();
        if (comparisons.size() != 1) {
            return Optional.empty();
        }
        final var comparison = comparisons.get(0);
        if (comparison.getType() != Comparisons.Type.EQUALS || !(comparison instanceof Comparisons.ValueComparison)) {
            return Optional.empty();
        }
        final var left = constituentColumnOf(withRanges.getValue(), constituents);
        final var right = constituentColumnOf(((Comparisons.ValueComparison)comparison).getComparandValue(), constituents);
        if (left.isEmpty() || right.isEmpty() || left.get().getLeft().equals(right.get().getLeft())) {
            return Optional.empty();
        }
        return Optional.of(new JoinCondition(left.get().getLeft(), left.get().getRight(),
                right.get().getLeft(), right.get().getRight()));
    }

    /**
     * The constituent a plain column reference reads from, and the key expression navigating to it within that
     * constituent's record. Empty when the value is not a column of one constituent.
     */
    @Nonnull
    private static Optional<NonnullPair<CorrelationIdentifier, KeyExpression>> constituentColumnOf(@Nonnull final Value value,
                                                                   @Nonnull final Set<CorrelationIdentifier> constituents) {
        if (!(value instanceof final FieldValue fieldValue)) {
            return Optional.empty();
        }
        final var correlations = fieldValue.getCorrelatedTo();
        if (correlations.size() != 1) {
            return Optional.empty();
        }
        final var alias = correlations.iterator().next();
        if (!constituents.contains(alias)) {
            return Optional.empty();
        }
        final var accessors = fieldValue.getFieldPath().getFieldAccessors();
        if (accessors.isEmpty()) {
            return Optional.empty();
        }
        KeyExpression keyExpression = null;
        for (int i = accessors.size() - 1; i >= 0; i--) {
            final var storageName = Assert.notNullUnchecked(accessors.get(i).getField().getFieldStorageName());
            keyExpression = keyExpression == null ? field(storageName) : field(storageName).nest(keyExpression);
        }
        return Optional.of(NonnullPair.of(alias, Objects.requireNonNull(keyExpression)));
    }

    /**
     * A filter the definition applies on top of the join, re-expressed against the synthetic record to be stored with
     * the index and evaluated as the joined record is maintained.
     */
    @Nonnull
    private QueryPredicate rewriteResidual(@Nonnull final QueryPredicate residual) {
        final var root = new QueriedValue(getType());
        return residual.replaceValuesMaybe(value -> Optional.ofNullable(value.replace(leafValue -> {
            if (leafValue instanceof FieldValue fieldValue && fieldValue.getChild() instanceof QuantifiedObjectValue quantified) {
                final var constituent = constituents.get(quantified.getAlias());
                if (constituent != null) {
                    final var names = ImmutableList.<String>builder().add(constituent.alias());
                    fieldValue.getFieldPath().getFieldAccessors()
                            .forEach(accessor -> names.add(accessor.getField().getFieldName()));
                    return FieldValue.ofFieldNames(root, names.build());
                }
            }
            return leafValue;
        }))).orElseThrow();
    }

    /**
     * The join conditions the definition states, and the filters it applies on top of them.
     */
    private record SplitPredicates(@Nonnull List<JoinCondition> joinConditions,
                                   @Nonnull List<QueryPredicate> residuals) {

        /**
         * Splits the definition's predicates into the equalities that relate two constituents, which become the
         * synthetic table's join conditions, and everything else, which stays a filter on the joined record.
         */
        @Nonnull
        static SplitPredicates of(@Nullable final QueryPredicate predicate,
                                  @Nonnull final Set<CorrelationIdentifier> constituents) {
            if (predicate == null) {
                return new SplitPredicates(List.of(), List.of());
            }
            final var joinConditions = ImmutableList.<JoinCondition>builder();
            final var residuals = ImmutableList.<QueryPredicate>builder();
            final var childPredicates = predicate instanceof AndPredicate andPredicate
                                        ? List.copyOf(andPredicate.getChildren())
                                        : List.of(predicate);
            for (final var conjunct : childPredicates) {
                final var joinCondition = asJoinCondition(conjunct, constituents);
                if (joinCondition.isPresent()) {
                    joinConditions.add(joinCondition.get());
                } else {
                    residuals.add(conjunct);
                }
            }
            return new SplitPredicates(joinConditions.build(), residuals.build());
        }
    }

    /**
     * The same index, made of the joined synthetic table rather than the stored records: it is the record type the index
     * is on, and the projection, ordering and residual filters are resolved against it. The join conditions are dropped
     * from the predicate, having been consumed by the synthetic table.
     *
     * @param spec what the index is made of, resolved against the stored records
     * @return the same index, in the synthetic table's coordinates
     */
    @Nonnull
    @Override
    public IndexSpec rewrite(@Nonnull final IndexSpec spec) {
        Assert.isNullUnchecked(spec.groupBy(), "group by on an index over a joined synthetic table");
        final var residualPredicates = split.get().residuals();
        final var residual = residualPredicates.isEmpty()
                             ? null
                             : IndexPredicates.conjoin(residualPredicates.stream()
                                     .map(this::rewriteResidual)
                                     .collect(ImmutableList.toImmutableList()));
        return new IndexSpec(1, IndexSpec.Source.ofSyntheticTable(getType()), residual, null,
                spec.orderBy() == null ? null : rewrite(spec.orderBy()),
                new IndexSpec.Projection(rewrite(spec.projection().values())));
    }

    /**
     * Ordering, resolved against the synthetic table.
     */
    @Nonnull
    private IndexSpec.OrderBy rewrite(@Nonnull final IndexSpec.OrderBy orderBy) {
        final var values = orderBy.values();
        final var rewritten = rewrite(values);
        final Map<Value, String> functions = new IdentityHashMap<>();
        for (int i = 0; i < values.size(); i++) {
            final var function = orderBy.orderingFunctions().get(values.get(i));
            if (function != null) {
                functions.put(rewritten.get(i), function);
            }
        }
        return new IndexSpec.OrderBy(rewritten, functions);
    }

    @Nonnull
    private List<Value> rewrite(@Nonnull final List<Value> values) {
        final var rewriter = new Rewriter(new QueriedValue(getType()));
        return values.stream()
                .map(value -> Objects.requireNonNull(value.acceptVisitor(rewriter)))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Re-roots a column at the synthetic table, naming the constituent it was read from. The constituent's correlation
     * survives resolution — {@link QuantifierValues} stops there for exactly this reason — so it is what says which of
     * the joined tables the column came from.
     */
    private final class Rewriter implements SimpleValueVisitor<Value> {

        @Nonnull
        private final Value root;

        private Rewriter(@Nonnull final Value root) {
            this.root = root;
        }

        @Nonnull
        @Override
        public Value evaluateAtValue(@Nonnull final Value value, @Nonnull final List<Value> childResults) {
            throw new RelationalException(
                    "Unsupported index definition, an index over a joined synthetic table supports only plain column references",
                    ErrorCode.UNSUPPORTED_OPERATION).toUncheckedWrappedException();
        }

        @Nonnull
        @Override
        public Value visitFieldValue(@Nonnull final FieldValue fieldValue) {
            final var correlations = fieldValue.getCorrelatedTo();
            Assert.thatUnchecked(correlations.size() == 1, ErrorCode.UNSUPPORTED_OPERATION,
                    "Unsupported index definition, an index key column must come from exactly one joined table");
            final var alias = correlations.iterator().next();
            final var constituent = Assert.notNullUnchecked(constituents.get(alias), ErrorCode.UNSUPPORTED_OPERATION,
                    "Unsupported index definition, an index key column must come from one of the joined tables");
            final var names = ImmutableList.<String>builder();
            names.add(constituent.alias());
            fieldValue.getFieldPath().getFieldAccessors()
                    .forEach(accessor -> names.add(accessor.getField().getFieldName()));
            return FieldValue.ofFieldNames(root, names.build());
        }
    }

    /**
     * The alias the given correlation's table is registered under.
     */
    @Nonnull
    private String aliasOf(@Nonnull final CorrelationIdentifier correlation) {
        return Assert.notNullUnchecked(constituents.get(correlation)).alias();
    }

    @Nonnull
    @Override
    public Type.Record getType() {
        return syntheticType.get();
    }

    /**
     * The synthetic record: one field per joined table, named by the constituent's alias, so that a column of it is an
     * ordinary field path.
     */
    @Nonnull
    private Type.Record computeSyntheticType() {
        final var fields = ImmutableList.<DataType.StructType.Field>builder();
        var fieldNumber = 1;
        for (final var constituent : constituents.values()) {
            final var tableType = tableByStorageName.get(constituent.recordTypeName()).getDatatype();
            fields.add(DataType.StructType.Field.from(constituent.alias(), tableType, fieldNumber++));
        }
        return (Type.Record)DataTypeUtils.toRecordLayerType(
                DataType.StructType.from(syntheticTableName, fields.build(), false));
    }

    /**
     * Builds the synthetic table: one inner-joined constituent per joined table, and one join for each equality
     * relating them.
     *
     * @return the synthetic table, which the caller has to register alongside the index
     */
    @Nonnull
    @Override
    public RecordLayerSyntheticTable.Builder generate() {
        final var builder = RecordLayerJoinedSyntheticTable.newBuilder(syntheticType.get());
        joinedConstituents().forEach(builder::addConstituent);
        joinConditions().forEach(builder::addJoinCondition);
        return builder;
    }

    @Nonnull
    @Override
    public Optional<EquivalentTable> findEquivalent(@Nonnull final RecordLayerSchemaTemplate.Builder schemaTemplateBuilder) {
        final var joinedConstituents = joinedConstituents();
        final var joinConditions = joinConditions();
        return SyntheticTableGenerator.findFirstEquivalentTable(schemaTemplateBuilder, RecordLayerJoinedSyntheticTable.class,
                existing -> RecordLayerJoinedSyntheticTable.findMatch(joinedConstituents, joinConditions, existing));
    }

    @Nonnull
    @Override
    public RecordLayerJoinedSyntheticTableGenerator forEquivalent(@Nonnull final EquivalentTable equivalentTable) {
        final var aliasMap = equivalentTable.aliasMap();
        final var renamed = ImmutableMap.<CorrelationIdentifier, ConstituentInfo>builder();
        constituents.forEach((correlation, constituent) -> renamed.put(correlation, new ConstituentInfo(
                aliasMap.getTargetOrThrow(CorrelationIdentifier.of(constituent.alias())).getId(),
                constituent.recordTypeName())));
        final var existing = equivalentTable.table();
        return new RecordLayerJoinedSyntheticTableGenerator(renamed.build(), quantifierValues, split, tableByStorageName,
                existing.getName(), existing.getType());
    }

    /**
     * {@return one constituent per joined table, in the order the definition names them}
     */
    @Nonnull
    private List<RecordLayerJoinedSyntheticTable.JoinedConstituent> joinedConstituents() {
        return constituents.values().stream()
                .map(constituent -> {
                    final var tableType = tableByStorageName.get(constituent.recordTypeName()).getType();
                    return new RecordLayerJoinedSyntheticTable.JoinedConstituent(constituent.alias(), tableType.getName(),
                            Objects.requireNonNull(tableType.getStorageName()));
                })
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * {@return one join condition per equality relating two constituents, each side named by its constituent's alias}
     */
    @Nonnull
    private List<RecordLayerJoinedSyntheticTable.JoinCondition> joinConditions() {
        return split.get().joinConditions().stream()
                .map(condition -> new RecordLayerJoinedSyntheticTable.JoinCondition(
                        aliasOf(condition.leftAlias()), condition.leftExpression(),
                        aliasOf(condition.rightAlias()), condition.rightExpression()))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * An equality between a column of one constituent and a column of another.
     */
    private record JoinCondition(@Nonnull CorrelationIdentifier leftAlias, @Nonnull KeyExpression leftExpression,
                                 @Nonnull CorrelationIdentifier rightAlias, @Nonnull KeyExpression rightExpression) {
    }
}
