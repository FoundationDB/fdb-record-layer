/*
 * ValueIndexLikeMatchCandidate.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2021 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.query.plan.cascades;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;

import com.apple.foundationdb.record.query.plan.ScanComparisons;
import com.apple.foundationdb.record.query.plan.cascades.Ordering.Binding;
import com.apple.foundationdb.record.query.plan.cascades.OrderingPart.MatchedOrderingPart;
import com.apple.foundationdb.record.query.plan.cascades.OrderingPart.MatchedSortOrder;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.cascades.values.simplification.OrderingValueComputationRuleSet;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.Sets;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Trait to implement some default logic for {@link MatchCandidate}s that are defined over value index-like
 * data structures such as {@link PrimaryScanMatchCandidate} and {@link ValueIndexScanMatchCandidate}.
 */
public interface ValueIndexLikeMatchCandidate extends MatchCandidate, WithBaseQuantifierMatchCandidate {
    /**
     * A normalized column of this candidate's full key as a value over {@link Quantifier#current()}, in the shape of
     * the rows the plans built from this candidate produce. That shape is the base type's here, so the column is
     * translated over it; a candidate whose plans produce another shape has to state the column in that one, because
     * a {@link com.apple.foundationdb.record.query.plan.cascades.values.FieldValue} names a field by its ordinal.
     *
     * @param normalizedKeyExpression a normalized column of {@link #getFullKeyExpression()}
     *
     * @return the column as a value over the rows the plans built from this candidate produce, or
     *         {@code Optional.empty()} if those rows do not carry it
     */
    @Nonnull
    default Optional<Value> computeOrderingValueMaybe(@Nonnull final KeyExpression normalizedKeyExpression) {
        return Optional.of(new ScalarTranslationVisitor(normalizedKeyExpression).toResultValue(Quantifier.current(),
                getBaseType()));
    }

    /**
     * This synthesizes a list of {@link MatchedOrderingPart}s from the partial match and the ordering information
     * passed in. Using a list of parameter ids, each {@link MatchedOrderingPart} links together the
     * (1) normalized key expression that originally produced the key (from index, or common primary key)
     * (2) a comparison range for this parameter which is contained in the already existent partial match
     * (3) the predicate on the query part that participated and bound this parameter (and implicitly was used to
     *     synthesize the comparison range in (2)
     * (4) the candidate predicate on the candidate side that is the placeholder predicate for the parameter
     *
     * @param matchInfo a pre-existing match info structure
     * @param sortParameterIds the query should be ordered by
     * @param isReverse reversed-ness of the order
     * @return a list of bound key parts that express the order of the outgoing data stream and their respective mappings
     *         between query and match candidate
     */
    @Nonnull
    @Override
    default List<MatchedOrderingPart> computeMatchedOrderingParts(@Nonnull MatchInfo matchInfo,
                                                                  @Nonnull List<CorrelationIdentifier> sortParameterIds,
                                                                  boolean isReverse) {
        final var parameterBindingMap =
                matchInfo.getRegularMatchInfo().getParameterBindingMap();

        final var normalizedKeyExpressions =
                getFullKeyExpression().normalizeKeyForPositions();

        final var builder = ImmutableList.<MatchedOrderingPart>builder();
        final var candidateParameterIds = getOrderingAliases();
        final var normalizedValues = Sets.newHashSetWithExpectedSize(normalizedKeyExpressions.size());

        for (final var parameterId : sortParameterIds) {
            final var ordinalInCandidate = candidateParameterIds.indexOf(parameterId);
            Verify.verify(ordinalInCandidate >= 0);
            final var normalizedKeyExpression = normalizedKeyExpressions.get(ordinalInCandidate);

            Objects.requireNonNull(parameterId);
            Objects.requireNonNull(normalizedKeyExpression);
            @Nullable final var comparisonRange = parameterBindingMap.get(parameterId);

            if (normalizedKeyExpression.createsDuplicates()) {
                if (comparisonRange != null) {
                    if (comparisonRange.getRangeType() == ComparisonRange.Type.EQUALITY) {
                        continue;
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }

            //
            // Compute a Value for this normalized key.
            //
            final var valueOptional = computeOrderingValueMaybe(normalizedKeyExpression);
            if (valueOptional.isEmpty()) {
                break;
            }
            final var value = valueOptional.get();
            if (!normalizedValues.contains(value)) {
                final var matchedOrderingPart =
                        value.<MatchedSortOrder, MatchedOrderingPart>deriveOrderingPart(EvaluationContext.empty(),
                                AliasMap.emptyMap(), ImmutableSet.of(),
                                (v, sortOrder) ->
                                        MatchedOrderingPart.of(parameterId, v, comparisonRange, sortOrder),
                                OrderingValueComputationRuleSet.usingMatchedOrderingParts());
                if (normalizedValues.add(matchedOrderingPart.getValue())) {
                    builder.add(matchedOrderingPart);
                }
            }
        }

        return builder.build();
    }

    @Nonnull
    @Override
    default Ordering computeOrderingFromScanComparisons(@Nonnull final ScanComparisons scanComparisons,
                                                        final boolean isReverse,
                                                        final boolean isDistinct) {
        final var bindingMapBuilder = ImmutableSetMultimap.<Value, Binding>builder();
        final var normalizedKeyExpressions = getFullKeyExpression().normalizeKeyForPositions();
        final var equalityComparisons = scanComparisons.getEqualityComparisons();

        // We keep a set for normalized values in order to check for duplicate values in the index definition.
        // We correct here for the case where an index is defined over {a, a} since its order is still just {a}.
        final var seenValues = Sets.newHashSetWithExpectedSize(normalizedKeyExpressions.size());

        for (var i = 0; i < equalityComparisons.size(); i++) {
            final var normalizedKeyExpression = normalizedKeyExpressions.get(i);
            final var comparison = equalityComparisons.get(i);

            if (normalizedKeyExpression.createsDuplicates()) {
                continue;
            }

            final var normalizedValueOptional = computeOrderingValueMaybe(normalizedKeyExpression);
            if (normalizedValueOptional.isEmpty()) {
                continue;
            }
            final var normalizedValue = normalizedValueOptional.get();

            final var simplifiedComparisonPairOptional =
                    MatchCandidate.simplifyComparisonMaybe(normalizedValue, comparison);
            if (simplifiedComparisonPairOptional.isEmpty()) {
                continue;
            }
            final var simplifiedComparisonPair = simplifiedComparisonPairOptional.get();
            bindingMapBuilder.put(simplifiedComparisonPair.getLeft(), Binding.fixed(simplifiedComparisonPair.getRight()));
            seenValues.add(simplifiedComparisonPair.getLeft());
        }

        //
        // if this is a single-typed index then create an equality-bound record-type predicate
        // and add it to the binding map.
        //
        final var implicitEqualityBoundOrderingParts = computeEqualityBoundImplicitOrderingParts();
        implicitEqualityBoundOrderingParts.forEach(orderingPart -> {
            bindingMapBuilder.put(orderingPart.getValue(),
                    Binding.fixed(orderingPart.getComparisonRange().getEqualityComparison()));
            seenValues.add(orderingPart.getValue());
        });

        final var orderingSequenceBuilder = ImmutableList.<Value>builder();
        for (var i = scanComparisons.getEqualitySize(); i < normalizedKeyExpressions.size(); i++) {
            final var normalizedKeyExpression = normalizedKeyExpressions.get(i);

            if (normalizedKeyExpression.createsDuplicates()) {
                break;
            }

            //
            // Note that it is not really important here if the keyExpression can be normalized in a lossless way
            // or not. A key expression containing repeated fields is sort-compatible with its normalized key
            // expression. We used to refuse to compute the sort order in the presence of repeats, however,
            // I think that restriction can be relaxed.
            //
            final var normalizedValueOptional = computeOrderingValueMaybe(normalizedKeyExpression);
            if (normalizedValueOptional.isEmpty()) {
                break;
            }
            final var normalizedValue = normalizedValueOptional.get();

            final var providedOrderingPart =
                    normalizedValue.deriveOrderingPart(EvaluationContext.empty(), AliasMap.emptyMap(),
                            ImmutableSet.of(), OrderingPart.ProvidedOrderingPart::new,
                            OrderingValueComputationRuleSet.usingProvidedOrderingParts());

            final var providedOrderingValue = providedOrderingPart.getValue();
            if (!seenValues.contains(providedOrderingValue)) {
                seenValues.add(providedOrderingValue);
                bindingMapBuilder.put(providedOrderingValue,
                        Binding.sorted(providedOrderingPart.getSortOrder()
                                .flipIfReverse(isReverse)));
                orderingSequenceBuilder.add(providedOrderingValue);
            }
        }

        return Ordering.ofOrderingSequence(bindingMapBuilder.build(), orderingSequenceBuilder.build(), isDistinct);
    }
}
