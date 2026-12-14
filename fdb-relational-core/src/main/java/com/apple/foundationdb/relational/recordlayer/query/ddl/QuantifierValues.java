/*
 * QuantifierValues.java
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

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.SimpleExpressionVisitor;
import com.apple.foundationdb.record.query.plan.cascades.expressions.LogicalTypeFilterExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.TableFunctionExpression;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.ExplodeValue;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.SimpleValueVisitor;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.util.pair.NonnullPair;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.collect.ImmutableMap;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * What every quantifier of an index-defining plan stands for, and with it the ability to resolve a value written in terms
 * of those quantifiers down to the base record. Collected in a pass of its own, ahead of anything that needs it.
 */
final class QuantifierValues {

    @Nonnull
    private final Map<CorrelationIdentifier, Value> valuesByQuantifier;

    /**
     * The array each explode of the plan ranges over, by the quantifier ranging over the explode, in the order they were
     * found. An explode's {@link AnnotatedAccessor} marker <em>is</em> its position here.
     */
    @Nonnull
    private final ImmutableMap<CorrelationIdentifier, FieldValue> explodes;

    /**
     * The stored table behind each type-filter quantifier, by the correlation it is bound to: the storage name of its
     * record type, and the expression it is a quantifier of. In the order the traversal found them, which is the same
     * for the same definition, so that the definition always numbers a joined table's constituents the same way.
     */
    @Nonnull
    private final Map<CorrelationIdentifier, NonnullPair<String, RelationalExpression>> constituents;

    private final boolean hasNullOnEmptyQuantifier;

    private QuantifierValues(@Nonnull final Map<CorrelationIdentifier, Value> valuesByQuantifier,
                             @Nonnull final Map<CorrelationIdentifier, FieldValue> explodes,
                             @Nonnull final Map<CorrelationIdentifier, NonnullPair<String, RelationalExpression>> constituents,
                             final boolean hasNullOnEmptyQuantifier) {
        this.valuesByQuantifier = valuesByQuantifier;
        this.explodes = ImmutableMap.copyOf(explodes);
        this.constituents = ImmutableMap.copyOf(constituents);
        this.hasNullOnEmptyQuantifier = hasNullOnEmptyQuantifier;
    }


    /**
     * {@return the tables this expression sources from, by correlation}
     */
    @Nonnull
    public Map<CorrelationIdentifier, NonnullPair<String, RelationalExpression>> getConstituents() {
        return constituents;
    }

    /**
     * {@return whether there is a null-on-empty quantifier in the plan}
     */
    public boolean hasNullOnEmptyQuantifier() {
        return hasNullOnEmptyQuantifier;
    }

    /**
     * The array each explode of the plan ranges over, in the order they were found.
     *
     * @return what the traversal saw at each explode
     */
    @Nonnull
    public List<FieldValue> getExplodes() {
        return explodes.values().asList();
    }

    /**
     * Collects the mapping for a plan.
     *
     * @param expression the root of the index-defining plan
     * @return what each of its quantifiers stands for
     */
    @Nonnull
    public static QuantifierValues collect(@Nonnull final RelationalExpression expression) {
        final var collector = new Collector();
        return new QuantifierValues(collector.visit(expression), collector.explodes,
                collector.constituents, collector.hasNullOnEmptyQuantifier);
    }

    /**
     * {@return the field value with an access of the element of an explode's {@code (element, ordinal)} struct
     * rewritten into an access of the quantifier itself, or the field value unchanged} The quantifier stands for the
     * collection being unnested, so this keeps the path the one the field has in the stored record.
     */
    @Nonnull
    private Value throughExplodedElement(@Nonnull final FieldValue field) {
        if (!(field.getChild() instanceof final QuantifiedObjectValue quantified) ||
                !explodes.containsKey(quantified.getAlias()) ||
                field.getFieldOrdinals().get(0) != 0) {
            return field;
        }
        final var element = QuantifiedObjectValue.of(quantified.getAlias(), field.getFieldPathTypes().get(0));
        final var accessors = field.getFieldPath().getFieldAccessors();
        if (accessors.size() == 1) {
            return element;
        }
        return FieldValue.ofFields(element, new FieldValue.FieldPath(accessors.subList(1, accessors.size())));
    }

    /**
     * Resolves a value down to the base record and simplifies it.
     *
     * <p>An access of an exploded element can reach the quantifier over the explode through another quantifier, e.g.
     * through the select below a {@code GROUP BY} that flows the explode's struct as one of its columns. Every other
     * quantifier is therefore resolved first, which leaves each such access a field of the explode's quantifier, before
     * the explodes' quantifiers are resolved themselves.
     *
     * @param value a value written in terms of the plan's quantifiers
     * @return the same value with every quantifier replaced by what it stands for
     */
    @Nonnull
    public Value resolve(@Nonnull final Value value) {
        final var throughExplodes = simplify(Objects.requireNonNull(value.acceptVisitor(new Dereferencer(false))));
        return simplify(Objects.requireNonNull(throughExplodes.acceptVisitor(new Dereferencer(true))));
    }

    @Nonnull
    private static Value simplify(@Nonnull final Value value) {
        return value.simplify(EvaluationContext.empty(), AliasMap.emptyMap(), Set.of());
    }

    /**
     * Replaces every quantifier with what it stands for, rebuilding the values above it, or every quantifier but those
     * over an explode.
     */
    private final class Dereferencer implements SimpleValueVisitor<Value> {

        private final boolean resolvesExplodes;

        private Dereferencer(final boolean resolvesExplodes) {
            this.resolvesExplodes = resolvesExplodes;
        }

        @Nonnull
        @Override
        public Value evaluateAtValue(@Nonnull final Value value, @Nonnull final List<Value> childResults) {
            // a leaf stands for itself
            return childResults.isEmpty() ? value : value.withChildren(childResults);
        }

        @Nonnull
        @Override
        public Value visitFieldValue(@Nonnull final FieldValue element) {
            if (!resolvesExplodes) {
                return visitDefault(element);
            }
            // descend below the rewritten value rather than visit it, so that an access of the element is not taken
            // for an access of the struct
            final var throughElement = throughExplodedElement(element);
            return throughElement instanceof FieldValue ? visitDefault(throughElement) : visit(throughElement);
        }

        @Nonnull
        @Override
        public Value visitQuantifiedObjectValue(@Nonnull final QuantifiedObjectValue element) {
            // A column of a join has to keep which of the tables it is read from, so it stops at that table's
            // correlation; a single table's resolves down to its record, as for any other quantifier.
            if (constituents.size() > 1 && constituents.containsKey(element.getAlias())) {
                return element;
            }
            if (!resolvesExplodes && explodes.containsKey(element.getAlias())) {
                return element;
            }
            // what a quantifier stands for may reference another
            return visit(Assert.notNullUnchecked(valuesByQuantifier.get(element.getAlias())));
        }
    }

    /**
     * The traversal. It contributes what a node's own quantifiers stand for, merges that with its children, and validates
     * nothing.
     */
    private static final class Collector implements SimpleExpressionVisitor<Map<CorrelationIdentifier, Value>> {

        /**
         * The array each explode ranges over, by the quantifier ranging over the explode, in the order they were found. A
         * position doubles as the explode's marker, which only has to be distinct -- it numbers the unnestings so two
         * unnestings of one array field compare unequal, and never reaches the key expression.
         */
        @Nonnull
        private final Map<CorrelationIdentifier, FieldValue> explodes = new LinkedHashMap<>();

        @Nonnull
        private final Map<CorrelationIdentifier, NonnullPair<String, RelationalExpression>> constituents = new LinkedHashMap<>();

        private boolean hasNullOnEmptyQuantifier;

        @Nonnull
        @Override
        public Map<CorrelationIdentifier, Value> evaluateAtExpression(@Nonnull final RelationalExpression expression,
                                                                      @Nonnull final List<Map<CorrelationIdentifier, Value>> childResults) {
            final var merged = merge(childResults);
            for (final var quantifier : expression.getQuantifiers()) {
                if (quantifier instanceof Quantifier.ForEach forEach && forEach.isNullOnEmpty()) {
                    hasNullOnEmptyQuantifier = true;
                }
                final var rangesOver = quantifier.getRangesOver().get();
                if (rangesOver instanceof LogicalTypeFilterExpression typeFilter) {
                    final var recordTypes = typeFilter.getRecordTypes();
                    if (recordTypes.size() == 1) {
                        constituents.putIfAbsent(quantifier.getAlias(),
                                NonnullPair.of(recordTypes.iterator().next(), expression));
                    }
                }
                // a quantifier over an explode stands for the collection being unnested, not for the explode's result
                if (rangesOver instanceof final TableFunctionExpression tableFunction &&
                        tableFunction.getValue() instanceof final ExplodeValue explode) {
                    merged.put(quantifier.getAlias(), unnestedCollectionValue(quantifier.getAlias(), explode));
                } else {
                    merged.put(quantifier.getAlias(), rangesOver.getResultValue());
                }
            }
            return merged;
        }

        @Nonnull
        @Override
        public Map<CorrelationIdentifier, Value> evaluateAtRef(@Nonnull final Reference ref,
                                                               @Nonnull final List<Map<CorrelationIdentifier, Value>> memberResults) {
            return merge(memberResults);
        }

        @Nonnull
        private Value unnestedCollectionValue(@Nonnull final CorrelationIdentifier alias,
                                              @Nonnull final ExplodeValue explode) {
            final var collectionValue = explode.getCollectionValue();
            if (!(collectionValue instanceof final FieldValue field)) {
                return collectionValue;
            }
            final var collected = explodes.get(alias);
            if (collected != null) {
                return collected;
            }
            final var marker = explodes.size();
            final var fieldAccessors = new ArrayList<>(field.getFieldPath().getFieldAccessors());
            fieldAccessors.set(fieldAccessors.size() - 1,
                    AnnotatedAccessor.of(fieldAccessors.get(fieldAccessors.size() - 1), marker));
            final var annotated = FieldValue.ofFields(field.getChild(), new FieldValue.FieldPath(fieldAccessors));
            explodes.put(alias, annotated);
            return annotated;
        }

        @Nonnull
        private static Map<CorrelationIdentifier, Value> merge(@Nonnull final List<Map<CorrelationIdentifier, Value>> results) {
            final var merged = new LinkedHashMap<CorrelationIdentifier, Value>();
            results.forEach(merged::putAll);
            return merged;
        }
    }

    /**
     * A {@link FieldValue.ResolvedAccessor} tagged with which unnesting it came from, which distinguishes two unnestings
     * of the same array field and marks the field as reached through an unnest.
     *
     * <p>That tag is the marker: a small integer handed to each explode of the plan in the order the traversal finds them,
     * so that it is also the explode's position in {@link QuantifierValues#getExplodes()}. It is stamped onto the last
     * accessor of the field path that reaches the array, and so travels along with every value later built from that
     * path; a plain {@link FieldValue.ResolvedAccessor} in that position means the field was not reached through an
     * unnest at all. Two markers therefore mean two unnestings even where the field paths are identical, as in
     * {@code FROM T1, T1.A X, T1.A Y}. A consumer recovers the markers a key column reads through and looks each one up
     * against the explode it names, which is how it tells what a column was unnested from.
     */
    static final class AnnotatedAccessor extends FieldValue.ResolvedAccessor {

        private final int marker;

        private AnnotatedAccessor(@Nonnull final Type.Record.Field field, final int ordinal, final int marker) {
            super(field, ordinal);
            this.marker = marker;
        }

        /**
         * Which unnesting of the plan the field this accessor reaches was unnested by.
         *
         * @return the marker, which is that unnesting's position in {@link QuantifierValues#getExplodes()}
         */
        int getMarker() {
            return marker;
        }

        @Nonnull
        static AnnotatedAccessor of(@Nonnull final FieldValue.ResolvedAccessor accessor, final int marker) {
            return new AnnotatedAccessor(accessor.getField(), accessor.getOrdinal(), marker);
        }

        // NOTE: equals is asymmetric with ResolvedAccessor, which compares ordinal only. Annotated and plain
        // accessors must therefore never be keys of the same map.
        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass() || !super.equals(other)) {
                return false;
            }
            return marker == ((AnnotatedAccessor)other).marker;
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), marker);
        }
    }
}
