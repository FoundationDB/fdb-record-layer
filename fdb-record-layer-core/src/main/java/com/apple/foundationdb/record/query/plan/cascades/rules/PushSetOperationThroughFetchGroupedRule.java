/*
 * PushSetOperationThroughFetchGroupedRule.java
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

package com.apple.foundationdb.record.query.plan.cascades.rules;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.query.combinatorics.CrossProduct;
import com.apple.foundationdb.record.query.plan.RecordQueryPlanComplexityException;
import com.apple.foundationdb.record.query.plan.cascades.AbstractCascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.ImplementationCascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.ImplementationCascadesRuleCall;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Quantifiers;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.BindingMatcher;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.PlannerBindings;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryCoveringIndexPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryFetchFromPartialRecordPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPredicatesFilterPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQuerySetPlan;
import com.apple.foundationdb.record.query.plan.plans.TranslateValueFunction;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Streams;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.MultiMatcher.all;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.QuantifierMatchers.physicalQuantifier;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RelationalExpressionMatchers.ofTypeOwning;

/**
 * A variant of {@link PushSetOperationThroughFetchRule} that is bound once per set operation instead of once per
 * combination of fetch members across its legs.
 *
 * <p>The original matcher {@code some(physicalQuantifier(fetchFromPartialRecordPlan(anyPlan())))} descends into each
 * leg's reference and produces one binding (one {@code onMatch}) per combination of fetch members, i.e.
 * {@code ∏ |fetches(leg)|}, each yielding its own pushed plan. This rule's matcher does not descend. {@code onMatch}
 * groups each leg's fetch members into sets of <em>interchangeable</em> fetches and then runs the original rule's
 * logic ({@link #pushThroughFetch}) once per combination of groups. A group's inner plans all go into one new
 * reference, where the original memoizes the single inner plan of the bound fetch.
 *
 * <p>Two fetches of the same leg are interchangeable if they fetch the same way ({@code FetchIndexRecords}) and their
 * inner plans are (possibly predicate-filtered) scans of the same covering index with the same {@code toRecord}
 * mapping, so their partial records populate the same fields and their push functions translate values the same way.
 * Any other fetch forms a group of its own, which is exactly the original rule's behavior for it.
 *
 * <p>The rule is opt-in ({@link #isEnabledByDefault()} returns {@code false}): enable it, and disable
 * {@link PushSetOperationThroughFetchRule}, through the planner configuration. Differences from
 * {@link PushSetOperationThroughFetchRule} are marked {@code // DIFF} below so the two can be compared side by side.
 *
 * @param <P> type parameter for the particular kind of set operation to match
 */
@API(API.Status.EXPERIMENTAL)
@SuppressWarnings("PMD.TooManyStaticImports")
public class PushSetOperationThroughFetchGroupedRule<P extends RecordQuerySetPlan> extends AbstractCascadesRule<P> implements ImplementationCascadesRule<P> {

    // DIFF: bind the set operation and its quantifiers only; do not descend into the legs' members
    @Nonnull
    private static <P extends RecordQuerySetPlan> BindingMatcher<P> root(@Nonnull final Class<P> planClass) {
        return ofTypeOwning(planClass, all(physicalQuantifier()));
    }

    public PushSetOperationThroughFetchGroupedRule(@Nonnull final Class<P> planClass) {
        super(root(planClass));
    }

    // DIFF: opt-in; enable it (and disable PushSetOperationThroughFetchRule) through the planner configuration
    @Override
    public boolean isEnabledByDefault() {
        return false;
    }

    @Override
    public void onMatch(@Nonnull final ImplementationCascadesRuleCall call) {
        final PlannerBindings bindings = call.getBindings();

        final RecordQuerySetPlan setOperationPlan = bindings.get(getMatcher());

        // DIFF: the original's matcher collects the quantifiers over fetches; here we look at the legs ourselves and
        //       group each leg's fetch members
        final ImmutableList.Builder<Quantifier.Physical> quantifiersOverFetchesBuilder = ImmutableList.builder();
        final ImmutableList.Builder<List<List<RecordQueryFetchFromPartialRecordPlan>>> fetchGroupsByQuantifierBuilder = ImmutableList.builder();
        for (final Quantifier quantifier : setOperationPlan.getQuantifiers()) {
            final List<List<RecordQueryFetchFromPartialRecordPlan>> fetchGroups = groupFetches(quantifier.getRangesOver());
            if (!fetchGroups.isEmpty()) {
                quantifiersOverFetchesBuilder.add((Quantifier.Physical)quantifier);
                fetchGroupsByQuantifierBuilder.add(fetchGroups);
            }
        }
        final List<? extends Quantifier.Physical> quantifiersOverFetches = quantifiersOverFetchesBuilder.build();
        final List<List<List<RecordQueryFetchFromPartialRecordPlan>>> fetchGroupsByQuantifier = fetchGroupsByQuantifierBuilder.build();

        // if set operation is dynamic all quantifiers must have fetches
        if (setOperationPlan.isDynamic()) {
            if (quantifiersOverFetches.size() < setOperationPlan.getQuantifiers().size()) {
                return;
            }
        } else {
            if (quantifiersOverFetches.size() <= 1) {
                // pulling up the fetch is meaningless in this case
                return;
            }
        }

        // DIFF: each combination of fetch groups stands in for (at least) one of the original rule's bindings, which the
        //       planner counts against maxNumMatchesPerRuleCall. This rule has a single binding, so count the
        //       combinations against the same budget here, before yielding anything.
        final int maxNumMatchesPerRuleCall = call.getContext().getPlannerConfiguration().getMaxNumMatchesPerRuleCall();
        if (maxNumMatchesPerRuleCall > 0) {
            final long numCombinations = numCombinationsUpTo(fetchGroupsByQuantifier, maxNumMatchesPerRuleCall);
            if (numCombinations > maxNumMatchesPerRuleCall) {
                throw new RecordQueryPlanComplexityException("Maximum number of matches per rule call has been exceeded")
                        .addLogInfo(LogMessageKeys.RULE, getClass().getSimpleName())
                        .addLogInfo(LogMessageKeys.RULE_MATCHES_COUNT, numCombinations)
                        .addLogInfo(LogMessageKeys.MAX_RULE_MATCHES_COUNT, maxNumMatchesPerRuleCall);
            }
        }

        // DIFF: run the original's logic once per combination of fetch groups (the original runs it once per binding)
        for (final List<List<RecordQueryFetchFromPartialRecordPlan>> fetchGroups : CrossProduct.crossProduct(fetchGroupsByQuantifier)) {
            pushThroughFetch(call, setOperationPlan, quantifiersOverFetches, fetchGroups);
        }
    }

    /**
     * The original rule's {@code onMatch} after the early-out on {@code quantifiersOverFetches}, for one fetch group
     * per quantifier in {@code quantifiersOverFetches}.
     */
    @SuppressWarnings("java:S1905")
    private static void pushThroughFetch(@Nonnull final ImplementationCascadesRuleCall call,
                                         @Nonnull final RecordQuerySetPlan setOperationPlan,
                                         @Nonnull final List<? extends Quantifier.Physical> quantifiersOverFetches,
                                         @Nonnull final List<List<RecordQueryFetchFromPartialRecordPlan>> fetchGroups) {
        // DIFF: the members of a group are interchangeable, so the first one stands in for the bound fetch
        final List<? extends RecordQueryFetchFromPartialRecordPlan> fetchPlans =
                fetchGroups.stream()
                        .map(fetchGroup -> fetchGroup.get(0))
                        .collect(ImmutableList.toImmutableList());
        final ImmutableList<TranslateValueFunction> dependentFunctions =
                fetchPlans.stream()
                        .map(RecordQueryFetchFromPartialRecordPlan::getPushValueFunction)
                        .collect(ImmutableList.toImmutableList());

        Verify.verify(quantifiersOverFetches.size() == fetchPlans.size());
        Verify.verify(fetchPlans.size() == dependentFunctions.size());

        final CorrelationIdentifier sourceAlias = Quantifier.uniqueId();

        final List<? extends Value> requiredValues = setOperationPlan.getRequiredValues(sourceAlias, Quantifiers.getFlowedTypeForSetOperation(quantifiersOverFetches));
        final Set<CorrelationIdentifier> pushableAliases = setOperationPlan.tryPushValues(dependentFunctions, quantifiersOverFetches, requiredValues, sourceAlias);

        // if set operation is dynamic all aliases must be pushable
        if (setOperationPlan.isDynamic()) {
            if (pushableAliases.size() < setOperationPlan.getQuantifiers().size()) {
                return;
            }
        } else {
            if (pushableAliases.size() <= 1) {
                // pulling up the fetch is meaningless in this case
                return;
            }
        }

        final ImmutableList.Builder<Quantifier.Physical> pushableQuantifiersBuilder = ImmutableList.builder();
        final ImmutableList.Builder<RecordQueryFetchFromPartialRecordPlan> pushableFetchPlansBuilder = ImmutableList.builder();
        final ImmutableList.Builder<List<RecordQueryFetchFromPartialRecordPlan>> pushableFetchGroupsBuilder = ImmutableList.builder(); // DIFF
        final ImmutableList.Builder<TranslateValueFunction> pushableDependentFunctionsBuilder = ImmutableList.builder();
        for (int i = 0; i < quantifiersOverFetches.size(); i++) {
            final Quantifier.Physical quantifier = quantifiersOverFetches.get(i);
            if (pushableAliases.contains(quantifier.getAlias())) {
                pushableQuantifiersBuilder.add(quantifier);
                pushableFetchPlansBuilder.add(fetchPlans.get(i));
                pushableFetchGroupsBuilder.add(fetchGroups.get(i)); // DIFF
                pushableDependentFunctionsBuilder.add(dependentFunctions.get(i));
            }
        }

        final ImmutableList<Quantifier.Physical> pushableQuantifiers = pushableQuantifiersBuilder.build();
        final ImmutableList<RecordQueryFetchFromPartialRecordPlan> pushableFetchPlans = pushableFetchPlansBuilder.build();
        final ImmutableList<List<RecordQueryFetchFromPartialRecordPlan>> pushableFetchGroups = pushableFetchGroupsBuilder.build(); // DIFF
        final ImmutableList<TranslateValueFunction> pushableDependentFunctions = pushableDependentFunctionsBuilder.build();

        final ImmutableList<Quantifier.Physical> nonPushableQuantifiers =
                setOperationPlan.getQuantifiers()
                        .stream()
                        .map(quantifier -> (Quantifier.Physical)quantifier)
                        .filter(quantifier -> !pushableAliases.contains(quantifier.getAlias()))
                        .collect(ImmutableList.toImmutableList());

        RecordQueryFetchFromPartialRecordPlan.FetchIndexRecords fetchIndexRecords = null;
        for (final var pushableFetchPlan : pushableFetchPlans) {
            if (fetchIndexRecords == null) {
                fetchIndexRecords = pushableFetchPlan.getFetchIndexRecords();
            } else {
                if (fetchIndexRecords != pushableFetchPlan.getFetchIndexRecords()) {
                    return;
                }
            }
        }

        // DIFF: one reference per pushed leg holding the inner plans of all fetches in the leg's group (the original
        //       memoizes the single inner plan of the bound fetch)
        final List<? extends Reference> newPushedInnerPlans =
                pushableFetchGroups
                        .stream()
                        .map(fetchGroup -> call.memoizeFinalExpressions(
                                fetchGroup.stream()
                                        .map(fetchPlan -> (RelationalExpression)fetchPlan.getChild())
                                        .collect(ImmutableList.toImmutableList())))
                        .collect(ImmutableList.toImmutableList());

        Verify.verify(pushableQuantifiers.size() + nonPushableQuantifiers.size() == setOperationPlan.getQuantifiers().size());

        final TranslateValueFunction combinedTranslateValueFunction = setOperationPlan.pushValueFunction(pushableDependentFunctions);

        final RecordQuerySetPlan newSetOperationPlan = setOperationPlan.withChildrenReferences(newPushedInnerPlans);
        final RecordQueryFetchFromPartialRecordPlan newFetchPlan =
                new RecordQueryFetchFromPartialRecordPlan(Quantifier.physical(call.memoizePlan(newSetOperationPlan)),
                        combinedTranslateValueFunction,
                        Type.Relation.scalarOf(setOperationPlan.getResultType()),
                        Verify.verifyNotNull(fetchIndexRecords));

        if (nonPushableQuantifiers.isEmpty()) {
            call.yieldPlan(newFetchPlan);
        } else {
            final List<Reference> newFetchPlanAndResidualInners =
                    Streams.concat(Stream.of(call.memoizePlan(newFetchPlan)),
                            nonPushableQuantifiers
                                    .stream()
                                    .map(Quantifier.Physical::getRangesOver))
                            .collect(ImmutableList.toImmutableList());
            call.yieldPlan(setOperationPlan.withChildrenReferences(newFetchPlanAndResidualInners));
        }
    }

    // DIFF: the methods below are new

    /**
     * The number of combinations of fetch groups across the legs, i.e. the product of the number of groups per leg.
     * Stops multiplying once the product exceeds {@code limit}, so the result is exact up to {@code limit} and some
     * value greater than {@code limit} otherwise.
     */
    private static long numCombinationsUpTo(@Nonnull final List<List<List<RecordQueryFetchFromPartialRecordPlan>>> fetchGroupsByQuantifier,
                                            final long limit) {
        long numCombinations = 1L;
        for (final List<List<RecordQueryFetchFromPartialRecordPlan>> fetchGroups : fetchGroupsByQuantifier) {
            numCombinations *= fetchGroups.size();
            if (numCombinations > limit) {
                return numCombinations;
            }
        }
        return numCombinations;
    }

    /**
     * Groups the fetch members of a leg's reference into lists of interchangeable fetches (see the class comment).
     * Returns an empty list if the reference has no fetch members.
     */
    @Nonnull
    @VisibleForTesting
    static List<List<RecordQueryFetchFromPartialRecordPlan>> groupFetches(@Nonnull final Reference reference) {
        // groups in the order their first member is encountered, which keeps the yields deterministic
        final List<List<RecordQueryFetchFromPartialRecordPlan>> groups = new ArrayList<>();
        // only recognized fetches are looked up, by a key that holds no plans: a plan's equals/hashCode is structural
        // and dereferences every reference below it, which throws for references with more than one member (such as
        // the ones this rule creates)
        final Map<List<Object>, List<RecordQueryFetchFromPartialRecordPlan>> recognizedGroups = new HashMap<>();
        for (final RelationalExpression member : reference.getFinalExpressions()) {
            if (!(member instanceof RecordQueryFetchFromPartialRecordPlan)) {
                continue;
            }
            final RecordQueryFetchFromPartialRecordPlan fetchPlan = (RecordQueryFetchFromPartialRecordPlan)member;
            final RecordQueryCoveringIndexPlan coveringIndexPlan = coveringIndexPlanBelow(fetchPlan.getChild());
            if (coveringIndexPlan == null) {
                // not recognized: a group of its own, as in the original rule
                groups.add(new ArrayList<>(List.of(fetchPlan)));
                continue;
            }
            final List<Object> groupKey =
                    List.of(fetchPlan.getFetchIndexRecords(), coveringIndexPlan.getIndexName(), coveringIndexPlan.getToRecord());
            recognizedGroups.computeIfAbsent(groupKey, k -> {
                final List<RecordQueryFetchFromPartialRecordPlan> group = new ArrayList<>();
                groups.add(group);
                return group;
            }).add(fetchPlan);
        }
        for (final List<RecordQueryFetchFromPartialRecordPlan> group : groups) {
            // the inner plans go into one reference, so they must agree on their type
            final Type innerType = group.get(0).getChild().getResultType();
            Verify.verify(group.stream().allMatch(fetchPlan -> fetchPlan.getChild().getResultType().equals(innerType)));
        }
        return ImmutableList.copyOf(groups);
    }

    /**
     * The covering index scan a fetch's inner plan reads, looking only through predicate filters, which keep the
     * shape of the partial record. {@code null} if the inner plan has any other shape.
     */
    private static RecordQueryCoveringIndexPlan coveringIndexPlanBelow(@Nonnull final RecordQueryPlan innerPlan) {
        RecordQueryPlan current = innerPlan;
        while (current instanceof RecordQueryPredicatesFilterPlan) {
            current = ((RecordQueryPredicatesFilterPlan)current).getChild();
        }
        return current instanceof RecordQueryCoveringIndexPlan ? (RecordQueryCoveringIndexPlan)current : null;
    }
}
