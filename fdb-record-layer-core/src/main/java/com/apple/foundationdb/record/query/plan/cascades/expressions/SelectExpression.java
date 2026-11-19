/*
 * SelectExpression.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2020 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.query.plan.cascades.expressions;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.query.combinatorics.CrossProduct;
import com.apple.foundationdb.record.query.combinatorics.PartiallyOrderedSet;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.ComparisonRange;
import com.apple.foundationdb.record.query.plan.cascades.Compensation;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.GroupByMappings;
import com.apple.foundationdb.record.query.plan.cascades.IdentityBiMap;
import com.apple.foundationdb.record.query.plan.cascades.IterableHelpers;
import com.apple.foundationdb.record.query.plan.cascades.LinkedIdentityMap;
import com.apple.foundationdb.record.query.plan.cascades.MatchInfo;
import com.apple.foundationdb.record.query.plan.cascades.MatchInfo.RegularMatchInfo;
import com.apple.foundationdb.record.query.plan.cascades.PartialMatch;
import com.apple.foundationdb.record.query.plan.cascades.PredicateMap;
import com.apple.foundationdb.record.query.plan.cascades.PredicateMultiMap;
import com.apple.foundationdb.record.query.plan.cascades.PredicateMultiMap.PredicateCompensationFunction;
import com.apple.foundationdb.record.query.plan.cascades.PredicateMultiMap.PredicateMapping;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Quantifiers;
import com.apple.foundationdb.record.query.plan.cascades.ValueEquivalence;
import com.apple.foundationdb.record.query.plan.cascades.explain.InternalPlannerGraphRewritable;
import com.apple.foundationdb.record.query.plan.cascades.explain.PlannerGraph;
import com.apple.foundationdb.record.query.plan.cascades.predicates.AndOrPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.AndPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.OrPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.Placeholder;
import com.apple.foundationdb.record.query.plan.cascades.predicates.PredicateWithValue;
import com.apple.foundationdb.record.query.plan.cascades.predicates.PredicateWithValueAndRanges;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ExistentialValuePredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.RangeConstraints;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ValuePredicate;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.cascades.values.Values;
import com.apple.foundationdb.record.query.plan.cascades.values.translation.MaxMatchMap;
import com.apple.foundationdb.record.query.plan.cascades.values.translation.PullUp;
import com.apple.foundationdb.record.query.plan.cascades.values.translation.TranslationMap;
import com.apple.foundationdb.record.query.plan.explain.WithIndentationsExplainFormatter;
import com.google.common.base.Suppliers;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimaps;
import com.google.common.collect.Sets;
import com.google.common.collect.Streams;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * A select expression.
 */
@API(API.Status.EXPERIMENTAL)
public class SelectExpression extends AbstractRelationalExpressionWithChildren implements RelationalExpressionWithChildren.ChildrenAsSet, RelationalExpressionWithPredicates, InternalPlannerGraphRewritable {
    @Nonnull
    private final Value resultValue;
    @Nonnull
    private final List<Quantifier> children;
    @Nonnull
    private final List<? extends QueryPredicate> predicates;
    @Nonnull
    private final Supplier<Map<CorrelationIdentifier, ? extends Quantifier>> aliasToQuantifierMapSupplier;
    @Nonnull
    @SuppressWarnings("this-escape")
    private final Supplier<PartiallyOrderedSet<CorrelationIdentifier>> correlationOrderSupplier = Suppliers.memoize(this::computeCorrelationOrder);
    @Nonnull
    @SuppressWarnings("this-escape")
    private final Supplier<Set<Set<CorrelationIdentifier>>> independentQuantifiersPartitioningSupplier = Suppliers.memoize(this::computeIndependentQuantifiersPartitioning);
    @Nonnull
    @SuppressWarnings("this-escape")
    private final Supplier<QueryPredicate> conjunctedPredicateSupplier = Suppliers.memoize(this::computeConjunctedPredicate);

    public SelectExpression(@Nonnull Value resultValue,
                            @Nonnull List<? extends Quantifier> children,
                            @Nonnull List<? extends QueryPredicate> predicates) {
        this.resultValue = resultValue;
        this.children = ImmutableList.copyOf(children);
        this.aliasToQuantifierMapSupplier = Suppliers.memoize(() -> Quantifiers.aliasToQuantifierMap(this.children));
        this.predicates = predicates.isEmpty()
                          ? ImmutableList.of()
                          : partitionPredicates(predicates);
    }

    @Nonnull
    @Override
    public Value getResultValue() {
        return resultValue;
    }

    @Nonnull
    public List<? extends Value> getResultValues() {
        final var resultValue = getResultValue();
        return resultValue.getResultType().isRecord() ? Values.deconstructRecord(getResultValue()) : ImmutableList.of(resultValue);
    }

    @Nonnull
    @Override
    public List<? extends QueryPredicate> getPredicates() {
        return predicates;
    }

    @Nonnull
    @Override
    protected Set<Type> computeDynamicTypes() {
        return ImmutableSet.<Type>builder()
                .addAll(super.computeDynamicTypes())
                .addAll(RelationalExpressionWithPredicates.super.dynamicTypesFromPredicates())
                .build();
    }

    public boolean hasPredicates() {
        return !predicates.isEmpty();
    }

    @Nonnull
    @Override
    public List<? extends Quantifier> getQuantifiers() {
        return children;
    }

    @Override
    public int getRelationalChildCount() {
        return children.size();
    }

    @Override
    public boolean canCorrelate() {
        return true;
    }

    @Nonnull
    @Override
    public Set<CorrelationIdentifier> computeCorrelatedToWithoutChildren() {
        return Streams.concat(predicates.stream().flatMap(queryPredicate -> queryPredicate.getCorrelatedTo().stream()),
                        resultValue.getCorrelatedTo().stream())
                .collect(ImmutableSet.toImmutableSet());
    }

    @Nonnull
    @Override
    public SelectExpression translateCorrelations(@Nonnull final TranslationMap translationMap,
                                                  final boolean shouldSimplifyValues,
                                                  @Nonnull final List<? extends Quantifier> translatedQuantifiers) {
        final var translatedPredicates =
                predicates.stream()
                        .map(p -> p.translateCorrelations(translationMap, shouldSimplifyValues))
                        .collect(Collectors.toList());
        final Value translatedResultValue =
                resultValue.translateCorrelations(translationMap, shouldSimplifyValues);
        return new SelectExpression(translatedResultValue, translatedQuantifiers, translatedPredicates);
    }

    @SuppressWarnings("EqualsWhichDoesntCheckParameterClass")
    @Override
    public boolean equals(final Object other) {
        return semanticEquals(other);
    }

    @Override
    public int hashCode() {
        return semanticHashCode();
    }

    @Override
    @SuppressWarnings({"UnstableApiUsage", "PMD.CompareObjectsWithEquals"})
    public boolean equalsWithoutChildren(@Nonnull RelationalExpression otherExpression,
                                         @Nonnull final AliasMap aliasMap) {
        if (this == otherExpression) {
            return true;
        }
        if (getClass() != otherExpression.getClass()) {
            return false;
        }

        final var otherPredicates = ((SelectExpression)otherExpression).getPredicates();
        return semanticEqualsForResults(otherExpression, aliasMap) &&
               predicates.size() == otherPredicates.size() &&
               Streams.zip(predicates.stream(),
                       otherPredicates.stream(),
                       (queryPredicate, otherQueryPredicate) -> queryPredicate.semanticEquals(otherQueryPredicate, aliasMap))
                .allMatch(isSame -> isSame);
    }

    @Override
    public int computeHashCodeWithoutChildren() {
        return Objects.hash(getPredicates(), getResultValue());
    }

    @Nonnull
    public Map<CorrelationIdentifier, ? extends Quantifier> getAliasToQuantifierMap() {
        return aliasToQuantifierMapSupplier.get();
    }

    @Nonnull
    @Override
    public PartiallyOrderedSet<CorrelationIdentifier> getCorrelationOrder() {
        return correlationOrderSupplier.get();
    }

    @Nonnull
    private PartiallyOrderedSet<CorrelationIdentifier> computeCorrelationOrder() {
        return RelationalExpressionWithChildren.ChildrenAsSet.super.getCorrelationOrder();
    }

    /**
     * Returns the partitioning of independent {@link Quantifier}s (via their aliases). A set of quantifiers is
     * independent of another set of {@link Quantifier}s if no elements in these two sets are correlated to one another
     * or are connected by join predicates.
     *
     * @return a set of sets of aliases where each element is a set of aliases that is only correlated or connected to
     *         other elements of the same set. Any element (alias) from two different partitions are independent.
     */
    @Nonnull
    public Set<Set<CorrelationIdentifier>> getIndependentQuantifiersPartitioning() {
        return independentQuantifiersPartitioningSupplier.get();
    }

    @Nonnull
    private Set<Set<CorrelationIdentifier>> computeIndependentQuantifiersPartitioning() {
        final var fullCorrelationOrder = getCorrelationOrder().getTransitiveClosure();

        final var partitioning = Sets.<Set<CorrelationIdentifier>>newHashSet();

        // initially create one-partitions
        final var quantifiers = getQuantifiers();
        quantifiers.forEach(quantifier -> partitioning.add(Sets.newHashSet(quantifier.getAlias())));

        // compute a map from each predicate to all local aliases this predicate is transitively correlated to
        final var predicateTransitivelyCorrelatedToMap = new IdentityHashMap<QueryPredicate, Set<CorrelationIdentifier>>();
        for (final var predicate : getPredicates()) {
            final var transitivelyCorrelatedTo = predicate.getCorrelatedTo()
                    .stream()
                    .flatMap(alias -> fullCorrelationOrder.get(alias).stream())
                    .collect(ImmutableSet.toImmutableSet());
            predicateTransitivelyCorrelatedToMap.put(predicate, transitivelyCorrelatedTo);
        }

        // got through all quantifiers and use both correlation order among them and connecting predicates
        // to establish the partitioning
        for (final var quantifier : getQuantifiers()) {
            final var alias = quantifier.getAlias();

            final var connectedAliasesBuilder = ImmutableSet.<CorrelationIdentifier>builder();
            connectedAliasesBuilder.add(alias);
            connectedAliasesBuilder.addAll(fullCorrelationOrder.get(alias));

            predicateTransitivelyCorrelatedToMap.forEach((predicate, transitivelyCorrelatedTo) -> {
                if (transitivelyCorrelatedTo.contains(alias)) {
                    connectedAliasesBuilder.addAll(transitivelyCorrelatedTo);
                }
            });
            final var connectedAliases = connectedAliasesBuilder.build();

            final var newPartition = Sets.<CorrelationIdentifier>newHashSet();
            final var partitioningIterator = partitioning.iterator();
            while (partitioningIterator.hasNext()) {
                final var partition = partitioningIterator.next();
                if (connectedAliases.stream().anyMatch(partition::contains)) {
                    newPartition.addAll(partition);
                    partitioningIterator.remove();
                }
            }

            partitioning.add(newPartition);

            // everything is connected -- we can early out
            if (partitioning.size() == 1) {
                return partitioning;
            }
        }
        return partitioning;
    }

    @Nonnull
    public QueryPredicate getConjunctedPredicate() {
        return conjunctedPredicateSupplier.get();
    }

    @Nonnull
    private QueryPredicate computeConjunctedPredicate() {
        return AndPredicate.and(getPredicates());
    }

    @Nonnull
    @Override
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public Iterable<MatchInfo> subsumedBy(@Nonnull final RelationalExpression candidateExpression,
                                          @Nonnull final AliasMap bindingAliasMap,
                                          @Nonnull final IdentityBiMap<Quantifier, PartialMatch> partialMatchMap,
                                          @Nonnull final EvaluationContext evaluationContext) {
        Verify.verify(this != candidateExpression);

        if (getClass() != candidateExpression.getClass()) {
            return ImmutableList.of();
        }
        final var candidateSelectExpression = (SelectExpression)candidateExpression;
        final var matchInfos = PartialMatch.matchInfosFromMap(partialMatchMap);

        // merge parameter maps -- early out if a binding clashes
        final var parameterBindingMaps =
                matchInfos
                        .stream()
                        .map(MatchInfo::getRegularMatchInfo)
                        .map(RegularMatchInfo::getParameterBindingMap)
                        .collect(ImmutableList.toImmutableList());
        final var mergedParameterBindingMapOptional =
                RegularMatchInfo.tryMergeParameterBindings(parameterBindingMaps);
        if (mergedParameterBindingMapOptional.isEmpty()) {
            return ImmutableList.of();
        }
        final var mergedParameterBindingMap = mergedParameterBindingMapOptional.get();

        // A child match that requires an existential is correct under an existential quantifier. Under a for-each
        // quantifier, it is not correct yet, so this match also requires an existential. See
        // MatchInfo#requiresExistential().
        final boolean requiresExistential =
                partialMatchMap.entrySet()
                        .stream()
                        .anyMatch(entry -> !(entry.getKey().get() instanceof Quantifier.Existential) &&
                                Objects.requireNonNull(entry.getValue().get()).getMatchInfo().requiresExistential());

        final var matchedCorrelatedToBuilder = ImmutableSet.<CorrelationIdentifier>builder();
        // Loop through all child matches and reject a match if the children matches were unable to match all
        // for-each quantifiers. Also keep track of all aliases the matched quantifiers are correlated to.
        for (final var quantifier : getQuantifiers()) {
            if (partialMatchMap.containsKeyUnwrapped(quantifier)) {
                if (quantifier instanceof Quantifier.ForEach) {
                    // current quantifier is matched
                    final var childPartialMatch = Objects.requireNonNull(partialMatchMap.getUnwrapped(quantifier));
                    if (!childPartialMatch.compensationCanBeDeferred()) {
                        return ImmutableList.of();
                    }
                }

                matchedCorrelatedToBuilder.addAll(quantifier.getCorrelatedTo());
            }
        }

        //
        // Loop through all for-each quantifiers on the query side to ensure that they are all matched.
        // If any are not matched we cannot establish a match at all.
        //
        final var candidateQuantifierMap =
                Quantifiers.aliasToQuantifierMap(candidateExpression.getQuantifiers());
        for (final var quantifier : getQuantifiers()) {
            if (quantifier instanceof Quantifier.ForEach) {
                final var candidateAlias = bindingAliasMap.getTarget(quantifier.getAlias());
                if (candidateAlias == null) {
                    return ImmutableList.of();
                }
                final var candidateQuantifier =
                        Objects.requireNonNull(candidateQuantifierMap.get(candidateAlias));
                if (!(candidateQuantifier instanceof Quantifier.ForEach)) {
                    return ImmutableList.of();
                }
                if (((Quantifier.ForEach)quantifier).isNullOnEmpty() !=
                        ((Quantifier.ForEach)candidateQuantifier).isNullOnEmpty()) {
                    return ImmutableList.of();
                }
            }
        }

        //
        // Loop through all for-each quantifiers on the other side to ensure that they are all matched.
        // If any are not matched we cannot establish a match at all.
        //
        final var allOtherForEachQuantifiersMatched =
                candidateSelectExpression.getQuantifiers()
                        .stream()
                        .filter(quantifier -> quantifier instanceof Quantifier.ForEach)
                        .allMatch(quantifier -> bindingAliasMap.containsTarget(quantifier.getAlias()));

        // TODO this is not really needed if we assign a property to the quantifier that allows us to reason about the
        //      the "default on empty" property as in does this quantifier flow a scalar result such as an "empty" value,
        //      a real value, or even null if the underlying graph evaluates to empty. The presence of such a property
        //      would help us here to make sure the additional non-matched quantifier is not eliminating records.
        if (!allOtherForEachQuantifiersMatched) {
            return ImmutableList.of();
        }

        // Existential of a query only observes if the result is produced. Matching it to for-each is only sound if the
        // candidate's subgraph does not observe how many times an element occurs either, which is what a child match
        // that requires an existential (over a distinct explode) records. A non-distinct explode, such as the one of
        // an unnesting of a synthetic record type, would return the query's row once per element.
        for (final var quantifier : getQuantifiers()) {
            if (!(quantifier instanceof Quantifier.Existential)) {
                continue;
            }
            final var candidateAlias = bindingAliasMap.getTarget(quantifier.getAlias());
            if (candidateAlias == null ||
                    !(candidateQuantifierMap.get(candidateAlias) instanceof Quantifier.ForEach)) {
                continue;
            }
            final var childPartialMatch = partialMatchMap.getUnwrapped(quantifier);
            if (childPartialMatch == null || !childPartialMatch.getMatchInfo().requiresExistential()) {
                return ImmutableList.of();
            }
        }

        // TODO this should be inverted, i.e. go through the predicates and make sure the referred alias is among the
        //      quantifiers owned by this expression
        //
        // Go through all matched existential quantifiers. Make sure that there is a predicate, for sure, that owns
        // the quantifier. This is a bit vague, bit still does ensure that we do not have unmatched existential
        // quantifier. We probably need a more expressive way of suggesting that a predicate "owns" a quantifier.
        //
        if (getQuantifiers()
                .stream()
                .filter(quantifier -> quantifier instanceof Quantifier.Existential &&
                        bindingAliasMap.containsSource(quantifier.getAlias()))
                .anyMatch(quantifier -> getPredicates()
                        .stream()
                        .noneMatch(predicate -> {
                            if (!(predicate instanceof ExistentialValuePredicate)) {
                                return false;
                            }
                            final var correlatedTo = predicate.getCorrelatedTo();
                            return correlatedTo.size() == 1 && correlatedTo.contains(quantifier.getAlias());
                        }))) {
            return ImmutableList.of();
        }

        final var translationMapOptional =
                RelationalExpression.pullUpAndComposeTranslationMapsMaybe(candidateExpression, bindingAliasMap, partialMatchMap);
        if (translationMapOptional.isEmpty()) {
            return ImmutableList.of();
        }
        final var translationMap = translationMapOptional.get();

        //
        // Check the result values of both expressions to see if we can match and if we can, whether we need a
        // compensating computation.
        //
        final var translatedResultValue =
                getResultValue().translateCorrelations(translationMap, true);

        //
        // Construct a value equivalence that contains the information of the bindingAliasMap and all the equalities
        // derived from the given evaluation context. Note that even though we translate Value trees to the candidate
        // side, we also have to define deeply-correlated references as equivalent (as indicated only by the binding
        // alias maps) which is not contained in the translationMap.
        //
        final var bindingValueEquivalence =
                ValueEquivalence.fromAliasMap(bindingAliasMap)
                        .then(ValueEquivalence.constantEquivalenceWithEvaluationContext(evaluationContext));

        //
        // Map predicates on the query side to predicates on the candidate side. Record parameter bindings and/or
        // compensations for each mapped predicate.
        // A predicate on this side (the query side) can cause us to filter out rows, a mapped predicate (for that
        // predicate) can only filter out fewer rows which is correct and can be compensated for. The important part
        // is that we must not have predicates on the other (candidate) side at the end of this mapping process which
        // would mean that the candidate eliminates records that the query side may not eliminate. If we detect that
        // case we MUST not create a match.
        //
        final var predicateMappingsMap =
                new LinkedIdentityMap<QueryPredicate/* candidate predicate */,
                        List<PredicateMapping>/* all mappings mapping to the candidate predicate */>();

        //
        // Handle the "on empty" case, i.e., the case where there are no predicates on the query side that can
        // map to anything on the candidate side. Conceptually that could be handled with a fake tautology predicate
        // but this seems to be simpler albeit a little more verbose here. The important restriction in order to
        // produce a match is that the candidate side MUST NOT be filtering at all, as the query side is not either.
        //
        if (getPredicates().isEmpty()) {
            final var allNonFiltering = candidateSelectExpression.getPredicates()
                    .stream()
                    .allMatch(QueryPredicate::isTautology);
            if (allNonFiltering) {
                final var maxMatchMap =
                        MaxMatchMap.compute(translatedResultValue, candidateExpression.getResultValue(),
                                Quantifiers.aliases(candidateExpression.getQuantifiers()), bindingValueEquivalence);
                return RegularMatchInfo.tryMerge(bindingAliasMap, partialMatchMap, mergedParameterBindingMap,
                                PredicateMap.empty(), maxMatchMap, GroupByMappings.empty(), null,
                                maxMatchMap.getQueryPlanConstraint(), requiresExistential)
                        .map(ImmutableList::of)
                                .orElse(ImmutableList.of());
            } else {
                return ImmutableList.of();
            }
        }

        final var correlationOrder = getCorrelationOrder();
        final var localAliases = correlationOrder.getSet();
        final var dependsOnMap = correlationOrder.getTransitiveClosure();
        final var quantifierMap = Quantifiers.aliasToQuantifierMap(getQuantifiers());

        for (final QueryPredicate predicate : getPredicates()) {
            // find all local correlations
            final var predicateCorrelatedTo =
                    predicate.getCorrelatedTo()
                            .stream()
                            .filter(localAliases::contains)
                            .collect(ImmutableSet.toImmutableSet());

            for (final var correlatedAlias : predicateCorrelatedTo) {
                if (!bindingAliasMap.containsSource(correlatedAlias)) {
                    //
                    // The reason for the following if is tricky. An EXISTS() over an existential can be matched
                    // even though the existential quantifier itself is not matched. This can happen even if the candidate
                    // does not have a quantifier counterpart for the existential quantifier.
                    // This means that is impossible for the match to apply the existential as part of the sargables
                    // itself. It is, however, possible that another match (presumably using a different candidate) is
                    // created independently of this one that can actually use the existential in its own match. Then,
                    // the data access rule may intersect the two matches (and their intersections) and get rid of the
                    // need of compensating for this existential altogether.
                    // TODO Figure out if we can go ahead with a match that creates an impossible compensation. In that
                    //      way the match cannot be used by itself but can participate in an intersection that may
                    //      eliminate that impossible compensation
                    //
                    if (quantifierMap.get(correlatedAlias) instanceof Quantifier.Existential) {
                        final var correlatedDependsOn = dependsOnMap.get(correlatedAlias);
                        for (final var dependsOnAlias : correlatedDependsOn) {
                            if (!bindingAliasMap.containsSource(dependsOnAlias)) {
                                return ImmutableList.of();
                            }
                        }
                    } else {
                        return ImmutableList.of();
                    }
                }
            }

            final var translatedPredicate =
                    predicate.translateCorrelations(translationMap, true);
            final Iterable<PredicateMapping> impliedMappingsForPredicate =
                    translatedPredicate.findImpliedMappings(bindingValueEquivalence, predicate,
                            candidateSelectExpression.getPredicates(), evaluationContext);

            for (final PredicateMapping predicateMapping : impliedMappingsForPredicate) {
                var currentPredicateMappings =
                        predicateMappingsMap.computeIfAbsent(predicateMapping.getCandidatePredicate(),
                                k -> Lists.newArrayList());
                currentPredicateMappings.add(predicateMapping);
            }
        }

        //
        // We now have a multimap from predicates on the query side to predicates on the candidate side. In the trivial
        // case, this multimap only contains singular mappings for a query predicate. If it doesn't, we need to enumerate
        // through their cross product exhaustively. Each complete and non-contradictory element of that cross product
        // can lead to a match.
        //
        final var crossedMappings =
                CrossProduct.crossProduct(predicateMappingsMap.values());

        return IterableHelpers.flatMap(crossedMappings,
                predicateMappings -> {
                    final var remainingUnmappedCandidatePredicates = Sets.<QueryPredicate>newIdentityHashSet();
                    remainingUnmappedCandidatePredicates.addAll(candidateSelectExpression.getPredicates());

                    final var parameterBindingMap = Maps.<CorrelationIdentifier, ComparisonRange>newHashMap();
                    final var predicateMapBuilder = PredicateMultiMap.builder();

                    for (final var predicateMapping : predicateMappings) {
                        final var originalQueryPredicate = predicateMapping.getOriginalQueryPredicate();
                        final var candidatePredicate = predicateMapping.getCandidatePredicate();
                        predicateMapBuilder.put(originalQueryPredicate, predicateMapping);
                        remainingUnmappedCandidatePredicates.remove(candidatePredicate);

                        final var parameterAliasOptional = predicateMapping.getParameterAliasOptional();
                        final var comparisonRangeOptional = predicateMapping.getComparisonRangeOptional();
                        if (parameterAliasOptional.isPresent() &&
                                comparisonRangeOptional.isPresent()) {
                            parameterBindingMap.put(parameterAliasOptional.get(), comparisonRangeOptional.get());
                        }
                    }

                    //
                    // Last chance for unmapped predicates - if there is a placeholder or a tautology on the other side that is still
                    // unmapped, we can (and should) remove it from the unmapped other set now. The reasoning is that this predicate is
                    // not filtering, so it does not cause records to be filtered that are not filtered on the query side.
                    //
                    remainingUnmappedCandidatePredicates.removeIf(QueryPredicate::isTautology);

                    if (!remainingUnmappedCandidatePredicates.isEmpty()) {
                        return ImmutableList.of();
                    }

                    final var predicateMapOptional = predicateMapBuilder.buildMaybe();
                    return predicateMapOptional
                            .map(predicateMap -> {
                                final Optional<Map<CorrelationIdentifier, ComparisonRange>> allParameterBindingMapOptional =
                                        RegularMatchInfo.tryMergeParameterBindings(ImmutableList.of(mergedParameterBindingMap, parameterBindingMap));
                                return allParameterBindingMapOptional
                                        .flatMap(allParameterBindingMap -> {
                                            final var maxMatchMap =
                                                    MaxMatchMap.compute(translatedResultValue,
                                                            candidateExpression.getResultValue(),
                                                            Quantifiers.aliases(candidateExpression.getQuantifiers()),
                                                            bindingValueEquivalence);
                                            return RegularMatchInfo.tryMerge(bindingAliasMap, partialMatchMap,
                                                    allParameterBindingMap, predicateMap,
                                                    maxMatchMap, GroupByMappings.empty(), null,
                                                    maxMatchMap.getQueryPlanConstraint(), requiresExistential);
                                        })
                                        .map(ImmutableList::of)
                                        .orElse(ImmutableList.of());
                            })
                            .orElse(ImmutableList.of());
                });
    }

    @Nonnull
    @Override
    public Optional<MatchInfo> adjustMatch(@Nonnull final PartialMatch partialMatch) {
        final var childMatchInfo = partialMatch.getMatchInfo();

        for (final var predicate : getPredicates()) {
            if (predicate instanceof Placeholder) {
                if (!((Placeholder)predicate).getRanges().isEmpty()) {
                    // placeholder with a constraint, we need to bail
                    return Optional.empty();
                }
            } else if (!predicate.isTautology()) {
                // predicate that is not a tautology
                return Optional.empty();
            }
        }

        final var maxMatchMap = childMatchInfo.getMaxMatchMap();
        final var innerQuantifier = Iterables.getOnlyElement(getQuantifiers());

        final var adjustedMaxMatchMapOptional =
                maxMatchMap.adjustMaybe(innerQuantifier.getAlias(), getResultValue(), Quantifiers.aliases(getQuantifiers()));
        return adjustedMaxMatchMapOptional
                .map(adjustedMaxMatchMap ->
                        childMatchInfo.adjustedBuilder()
                                .setMaxMatchMap(adjustedMaxMatchMap)
                                .setGroupByMappings(childMatchInfo.adjustGroupByMappings(Iterables.getOnlyElement(getQuantifiers())))
                                .build());
    }

    @Nonnull
    @Override
    public PlannerGraph rewriteInternalPlannerGraph(@Nonnull final List<? extends PlannerGraph> childGraphs) {
        final var whereFormatter =
                WithIndentationsExplainFormatter.forDot(7);

        final var predicateString =
                "WHERE " + getConjunctedPredicate().explain()
                        .getExplainTokens()
                        .render(whereFormatter);

        final var selectFormatter =
                WithIndentationsExplainFormatter.forDot(5);

        final var resultString =
                "SELECT " + resultValue.explain()
                        .getExplainTokens()
                        .render(selectFormatter);

        return PlannerGraph.fromNodeAndChildGraphs(
                new PlannerGraph.LogicalOperatorNode(this,
                        resultString,
                        getPredicates().isEmpty()
                        ? ImmutableList.of()
                        : ImmutableList.of(predicateString),
                        ImmutableMap.of()),
                childGraphs);
    }

    @Override
    public String toString() {
        final var selectFrom =
                "SELECT " + resultValue + " FROM " + Quantifiers.aliases(getQuantifiers())
                        .stream()
                        .map(CorrelationIdentifier::toString).collect(Collectors.joining(", "));
        if (!getPredicates().isEmpty()) {
            return selectFrom + " WHERE " + AndPredicate.and(getPredicates());
        }
        return selectFrom;
    }

    /**
     * Breaks a list of predicates into a number of sargables and value predicates.
     *
     * @param predicates The predicates to partition.
     * @return a list of sargables and value predicates.
     */
    private static List<? extends QueryPredicate> partitionPredicates(@Nonnull final List<? extends QueryPredicate> predicates) {
        final var flattenedAndPredicates =
                predicates.stream()
                        .flatMap(predicate -> flattenPredicate(AndPredicate.class, predicate).stream())
                        .collect(ImmutableList.toImmutableList());

        final var predicateWithValuesBuilder = ImmutableList.<PredicateWithValue>builder();
        final var resultPredicatesBuilder = ImmutableList.<QueryPredicate>builder();

        for (final var flattenedAndPredicate : flattenedAndPredicates) {
            if (flattenedAndPredicate instanceof PredicateWithValue) {
                predicateWithValuesBuilder.add((PredicateWithValue)flattenedAndPredicate);
            } else {
                resultPredicatesBuilder.add(flattenedAndPredicate);
            }
        }

        final var predicateWithValues = predicateWithValuesBuilder.build();

        final var boundIdentitiesMap = AliasMap.identitiesFor(
                flattenedAndPredicates.stream()
                        .flatMap(predicate -> predicate.getCorrelatedTo().stream())
                        .collect(ImmutableSet.toImmutableSet()));

        final var boundEquivalence = new BoundEquivalence<Value>(boundIdentitiesMap);

        final var partitionedPredicatesWithValues =
                predicateWithValues
                        .stream()
                        .collect(Multimaps.toMultimap(
                                predicate -> boundEquivalence.wrap(predicate.getValue()), Function.identity(), LinkedHashMultimap::create));

        partitionedPredicatesWithValues
                .asMap()
                .forEach((valueWrapper, predicatesOnValue) -> {
                    final var value = Objects.requireNonNull(valueWrapper.get());
                    final var simplifiedConjunction = simplifyConjunction(value, predicatesOnValue);
                    resultPredicatesBuilder.addAll(simplifiedConjunction);
                });

        return resultPredicatesBuilder.build();
    }

    /**
     * Simplifies the conjunction of predicates defined on a value into a sargable with coalesced compile-time range (and
     * other predicates which are not compile-time evaluable but can be used as scan prefix) and a set of residual predicates
     * comprising those which are not compile-time and can not be used as a scan prefix.
     *
     * @param value The value on which the predicates are defined.
     * @param predicates a conjunction of predicates defined on the value.
     * @return a simplified list of predicates.
     */
    @Nonnull
    private static List<QueryPredicate> simplifyConjunction(@Nonnull final Value value,
                                                            @Nonnull final Collection<PredicateWithValue> predicates) {
        final ImmutableList.Builder<QueryPredicate> result = ImmutableList.builder();
        final var rangeBuilder = RangeConstraints.newBuilder();

        for (final var predicate : predicates) {
            if (predicate instanceof ExistentialValuePredicate) {
                result.add(predicate);
            } else if (predicate instanceof ValuePredicate valuePredicate) {
                if (!rangeBuilder.addComparisonMaybe(valuePredicate.getComparison())) {
                    result.add(value.withComparison(valuePredicate.getComparison()));  // give up.
                }
            } else if (predicate instanceof PredicateWithValueAndRanges && ((PredicateWithValueAndRanges)predicate).isSargable()) {
                final var predicateRange = Iterables.getOnlyElement(((PredicateWithValueAndRanges)predicate).getRanges());
                rangeBuilder.add(predicateRange);
            } else {
                result.add(predicate);
            }
        }

        // If the compile-time range is defined, create a sargable from it.
        final var rangeMaybe = rangeBuilder.build();
        rangeMaybe.ifPresent(range -> result.add(PredicateWithValueAndRanges.sargable(value, range)));

        return result.build();
    }

    /**
     * Flattens a {@link QueryPredicate} (potentially a tree) of predicates into an equivalent linear
     * structure of predicates.
     *
     * @param classToLift a class of at least type {@link AndOrPredicate}.
     * @param predicate The {@link QueryPredicate}.
     * @return an equivalent, linear, {@link QueryPredicate}.
     */
    @Nonnull
    private static List<QueryPredicate> flattenPredicate(@Nonnull final Class<? extends AndOrPredicate> classToLift,
                                                         @Nonnull final QueryPredicate predicate) {
        final var result = ImmutableList.<QueryPredicate>builder();

        if (predicate.isAtomic()) {
            result.add(predicate);
        } else {
            if (classToLift.isInstance(predicate)) {
                for (final var child : ((AndOrPredicate)predicate).getChildren()) {
                    result.addAll(flattenPredicate(classToLift, child));
                }
            } else {
                final QueryPredicate flattenedChildPredicate;
                if (predicate instanceof AndPredicate) {
                    flattenedChildPredicate = AndPredicate.and(flattenPredicate(AndPredicate.class, predicate));
                } else if (predicate instanceof OrPredicate) {
                    flattenedChildPredicate = OrPredicate.or(flattenPredicate(OrPredicate.class, predicate));
                } else {
                    flattenedChildPredicate = predicate;
                }
                result.add(flattenedChildPredicate);
            }
        }
        return result.build();
    }

    @Nonnull
    @Override
    @SuppressWarnings({"java:S135", "java:S1066"})
    public Compensation compensate(@Nonnull final PartialMatch partialMatch,
                                   @Nonnull final Map<CorrelationIdentifier, ComparisonRange> boundParameterPrefixMap,
                                   @Nullable final PullUp pullUp,
                                   @Nonnull final CorrelationIdentifier candidateAlias) {
        final var predicateCompensationMap = new LinkedIdentityMap<QueryPredicate, PredicateCompensationFunction>();
        final var regularMatchInfo = partialMatch.getRegularMatchInfo();
        final var quantifiers = getQuantifiers();

        final var nestedPullUpPair =
                partialMatch.nestPullUp(pullUp, candidateAlias);
        final var rootOfMatchPullUp = nestedPullUpPair.getKey();
        final var adjustedPullUp = Objects.requireNonNull(nestedPullUpPair.getRight());

        //
        // The partial match we are called with here has child matches that have compensations on their own.
        // Given a pair of these matches that we reach along two for-each quantifiers (forming a join) we have to
        // apply both compensations. The compensation class has a union method to combine two compensations in an
        // optimal way. We need to fold over all those compensations to form one child compensation. The tree that
        // is formed by partial matches therefore collapses into a chain of compensations.
        //
        // We also remember which of the matched for-each quantifiers have a child match that needs compensation of its
        // own, as a match over several of them is compensated over only one of them.
        //
        Compensation childCompensation = Compensation.noCompensation();
        final var childCompensatedAliasesBuilder = ImmutableList.<CorrelationIdentifier>builder();
        for (final var quantifier : quantifiers) {
            if (!(quantifier instanceof Quantifier.ForEach)) {
                continue;
            }
            final var childPartialMatchOptional = regularMatchInfo.getChildPartialMatchMaybe(quantifier);
            if (childPartialMatchOptional.isEmpty()) {
                continue;
            }
            final var bindingAliasMap = regularMatchInfo.getBindingAliasMap();
            final var compensation =
                    childPartialMatchOptional.get().compensate(boundParameterPrefixMap, adjustedPullUp,
                            Objects.requireNonNull(bindingAliasMap.getTarget(quantifier.getAlias())));
            if (compensation.isNeeded()) {
                childCompensatedAliasesBuilder.add(quantifier.getAlias());
            }
            childCompensation = childCompensation.union(compensation);
        }
        final var childCompensatedAliases = childCompensatedAliasesBuilder.build();

        if (childCompensation.isImpossible() ||
                !childCompensation.canBeDeferred()) {
            return Compensation.impossibleCompensation();
        }

        final var predicateMap = regularMatchInfo.getPredicateMap();
        final var unmatchedQuantifiers = partialMatch.getUnmatchedQuantifiers();
        final var unmatchedQuantifierAliases =
                unmatchedQuantifiers.stream().map(Quantifier::getAlias).collect(ImmutableList.toImmutableList());
        boolean isAnyCompensationFunctionImpossible = false;
        boolean isAnyCompensationFunctionNeeded = false;

        //
        // Go through all predicates and invoke the reapplication logic for each associated mapping. Remember, each
        // predicate MUST have a mapping to the other side (which may just be a tautology). If something needs to be
        // reapplied that logic creates the correct predicates. The reapplication logic is also passed enough context
        // to skip reapplication in which case we won't do anything when compensation needs to be applied.
        //
        for (final var predicate : getPredicates()) {
            final var predicateMappings = predicateMap.get(predicate);
            if (!predicateMappings.isEmpty()) {
                if (predicate.getCorrelatedTo().stream().anyMatch(unmatchedQuantifierAliases::contains)) {
                    isAnyCompensationFunctionImpossible = true;
                }

                //
                // This logic follows the same approach used in Compensation::intersect where duplicate mappings can
                // arise from different partial matches when their compensations are intersected.
                // We use the first compensation we encounter (with the same reasoning as given in
                // Compensation::intersect). If we find a mapping that does not need a compensation to be applied
                // (in all reality those mappings are mappings to tautological placeholders), we do not need
                // compensation for this query predicate at all.
                //
                PredicateCompensationFunction compensationFunction = null;
                boolean isCompensationFunctionNeeded = true;
                boolean isCompensationFunctionImpossible = true;
                for (final var predicateMapping : predicateMappings) {
                    final var compensationFunctionForCandidatePredicate =
                            predicateMapping.getPredicateCompensation()
                                    .computeCompensationFunction(partialMatch, boundParameterPrefixMap, adjustedPullUp);
                    if (!compensationFunctionForCandidatePredicate.isNeeded()) {
                        isCompensationFunctionNeeded = false;
                        break;
                    }

                    if (compensationFunction == null) {
                        compensationFunction = compensationFunctionForCandidatePredicate;
                    }

                    if (!compensationFunctionForCandidatePredicate.isImpossible()) {
                        isCompensationFunctionImpossible = false;
                    }
                }

                if (isCompensationFunctionNeeded) {
                    isAnyCompensationFunctionNeeded = true;
                    if (isCompensationFunctionImpossible) {
                        isAnyCompensationFunctionImpossible = true;
                    }
                    predicateCompensationMap.put(predicate, Objects.requireNonNull(compensationFunction));
                }
            }
        }

        final var compensatedResultOptional =
                Compensation.computeResultCompensation(partialMatch, rootOfMatchPullUp);
        if (compensatedResultOptional.isEmpty()) {
            return Compensation.impossibleCompensation();
        }
        final var compensatedResult = compensatedResultOptional.get();
        isAnyCompensationFunctionImpossible |= compensatedResult.isCompensationImpossible();

        final var isCompensationNeeded =
                childCompensation.isNeeded() ||
                        !unmatchedQuantifiers.isEmpty() ||
                        isAnyCompensationFunctionNeeded ||
                        compensatedResult.getResultCompensationFunction().isNeeded();

        if (!isCompensationNeeded) {
            return Compensation.noCompensation();
        }

        //
        // We now know we need compensation. If more than one for-each quantifier was matched, reapplying that
        // compensation means translating references from the query graph onto values over the MQT.
        //
        // For the result value and for predicates over the matched quantifiers we can: `computeResultCompensation` and
        // `computeCompensationFunction` above already expressed them over the root of the match, so the compensation
        // is re-targeted onto just one of the matched quantifiers.
        //
        // We cannot do (yet) for unmatched quantifiers and for a predicate over an existential quantifier:
        // reapplying them pulls a quantifier into the compensation, but for that the subgraph needs to be rebased.
        // We also still require that no child match needs compensation for filtering.
        //
        final var partialMatchMap = regularMatchInfo.getPartialMatchMap();
        final var existentialAliases =
                quantifiers.stream()
                        .filter(quantifier -> quantifier instanceof Quantifier.Existential)
                        .map(Quantifier::getAlias)
                        .collect(ImmutableSet.toImmutableSet());
        final var isAnyCompensatedPredicateOverExistential =
                predicateCompensationMap.keySet()
                        .stream()
                        .anyMatch(predicate -> predicate.getCorrelatedTo().stream()
                                .anyMatch(existentialAliases::contains));
        final var isCompensationOverRootOfMatch =
                !childCompensation.isNeededForFiltering() &&
                        unmatchedQuantifiers.isEmpty() &&
                        !isAnyCompensatedPredicateOverExistential &&
                        childCompensatedAliases.size() <= 1;
        if (!isCompensationOverRootOfMatch &&
                quantifiers.stream()
                        .filter(quantifier -> quantifier instanceof Quantifier.ForEach &&
                                partialMatchMap.containsKeyUnwrapped(quantifier))
                        .count() > 1) {
            return Compensation.impossibleCompensation();
        }

        return childCompensation.derived(isAnyCompensationFunctionImpossible,
                predicateCompensationMap,
                getMatchedQuantifiers(partialMatch),
                partialMatch.getUnmatchedQuantifiers(),
                partialMatch.getCompensatedAliases(),
                Iterables.getFirst(childCompensatedAliases, null),
                compensatedResult.getResultCompensationFunction(),
                compensatedResult.getGroupByMappings());
    }
}
