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
import com.apple.foundationdb.record.query.plan.cascades.ImplementationCascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.ImplementationCascadesRuleCall;
import com.apple.foundationdb.record.query.plan.cascades.MatchCandidate;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryCoveringIndexPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryFetchFromPartialRecordPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPredicatesFilterPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQuerySetPlan;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.MultiMatcher.all;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.QuantifierMatchers.physicalQuantifier;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RelationalExpressionMatchers.ofTypeOwning;

/**
 * A variant of {@link PushSetOperationThroughFetchRule} that binds a set operation once, instead of once per
 * combination of fetch members across its legs. It groups each leg's interchangeable fetches (see
 * {@link FetchGroupKey}) and pushes through the fetches once per combination of groups; each pushed leg becomes one
 * reference holding the inner plans of its whole group.
 *
 * <p>Opt-in: enable it, and disable {@link PushSetOperationThroughFetchRule}, through the planner configuration.
 *
 * @param <P> the kind of set operation to match
 */
@API(API.Status.EXPERIMENTAL)
@SuppressWarnings("PMD.TooManyStaticImports")
public class PushSetOperationThroughFetchGroupedRule<P extends RecordQuerySetPlan> extends AbstractCascadesRule<P> implements ImplementationCascadesRule<P> {

    public PushSetOperationThroughFetchGroupedRule(@Nonnull final Class<P> planClass) {
        super(ofTypeOwning(planClass, all(physicalQuantifier())));
    }

    @Override
    public boolean isEnabledByDefault() {
        return false;
    }

    @Override
    public void onMatch(@Nonnull final ImplementationCascadesRuleCall call) {
        final RecordQuerySetPlan setOperationPlan = call.getBindings().get(getMatcher());

        final ImmutableList.Builder<Quantifier.Physical> quantifiersOverFetchesBuilder = ImmutableList.builder();
        final ImmutableList.Builder<List<List<RecordQueryFetchFromPartialRecordPlan>>> fetchGroupsByQuantifierBuilder = ImmutableList.builder();
        for (final Quantifier quantifier : setOperationPlan.getQuantifiers()) {
            final List<List<RecordQueryFetchFromPartialRecordPlan>> fetchGroups = groupFetches(quantifier.getRangesOver());
            if (!fetchGroups.isEmpty()) {
                quantifiersOverFetchesBuilder.add((Quantifier.Physical)quantifier);
                fetchGroupsByQuantifierBuilder.add(fetchGroups);
            }
        }
        final List<Quantifier.Physical> quantifiersOverFetches = quantifiersOverFetchesBuilder.build();
        final List<List<List<RecordQueryFetchFromPartialRecordPlan>>> fetchGroupsByQuantifier = fetchGroupsByQuantifierBuilder.build();
        if (!PushSetOperationThroughFetchRule.isPushable(setOperationPlan, quantifiersOverFetches.size())) {
            return;
        }

        checkMatchBudget(call, fetchGroupsByQuantifier);
        for (final List<List<RecordQueryFetchFromPartialRecordPlan>> fetchGroups : CrossProduct.crossProduct(fetchGroupsByQuantifier)) {
            PushSetOperationThroughFetchRule.pushThroughFetch(call, setOperationPlan, quantifiersOverFetches, fetchGroups);
        }
    }

    /**
     * Each combination of groups stands in for (at least) one binding of {@link PushSetOperationThroughFetchRule},
     * which the planner would count against {@code maxNumMatchesPerRuleCall}; this rule has a single binding, so it
     * counts the combinations itself.
     */
    private void checkMatchBudget(@Nonnull final ImplementationCascadesRuleCall call,
                                  @Nonnull final List<List<List<RecordQueryFetchFromPartialRecordPlan>>> fetchGroupsByQuantifier) {
        final int maxNumMatches = call.getContext().getPlannerConfiguration().getMaxNumMatchesPerRuleCall();
        if (maxNumMatches <= 0) {
            return;
        }
        long numCombinations = 1L;
        for (final List<List<RecordQueryFetchFromPartialRecordPlan>> fetchGroups : fetchGroupsByQuantifier) {
            numCombinations *= fetchGroups.size();
            if (numCombinations > maxNumMatches) {
                throw new RecordQueryPlanComplexityException("Maximum number of matches per rule call has been exceeded")
                        .addLogInfo(LogMessageKeys.RULE, getClass().getSimpleName())
                        .addLogInfo(LogMessageKeys.RULE_MATCHES_COUNT, numCombinations)
                        .addLogInfo(LogMessageKeys.MAX_RULE_MATCHES_COUNT, maxNumMatches);
            }
        }
    }

    /**
     * Groups the fetch members of a leg's reference by {@link FetchGroupKey}, in order of first appearance. A fetch
     * without a key forms a group of its own. Returns an empty list if the reference has no fetch members.
     */
    @Nonnull
    @VisibleForTesting
    static List<List<RecordQueryFetchFromPartialRecordPlan>> groupFetches(@Nonnull final Reference reference) {
        final List<List<RecordQueryFetchFromPartialRecordPlan>> groups = new ArrayList<>();
        // never key by a plan: its hashCode is structural and fails on references with more than one member
        final Map<FetchGroupKey, List<RecordQueryFetchFromPartialRecordPlan>> groupsByKey = new HashMap<>();
        for (final RelationalExpression member : reference.getFinalExpressions()) {
            if (member instanceof RecordQueryFetchFromPartialRecordPlan) {
                final RecordQueryFetchFromPartialRecordPlan fetchPlan = (RecordQueryFetchFromPartialRecordPlan)member;
                FetchGroupKey.of(fetchPlan)
                        .map(key -> groupsByKey.computeIfAbsent(key, ignored -> newGroup(groups)))
                        .orElseGet(() -> newGroup(groups))
                        .add(fetchPlan);
            }
        }
        return groups;
    }

    @Nonnull
    private static List<RecordQueryFetchFromPartialRecordPlan> newGroup(@Nonnull final List<List<RecordQueryFetchFromPartialRecordPlan>> groups) {
        final List<RecordQueryFetchFromPartialRecordPlan> group = new ArrayList<>();
        groups.add(group);
        return group;
    }

    /**
     * Fetches whose inner plans are (possibly predicate-filtered) covering index scans built by the same match
     * candidate are interchangeable: the candidate fixes the partial record's fields and type, the push function,
     * and {@code FetchIndexRecords}. Scan comparisons, scan direction and filters may differ; that is what gets
     * merged. Candidates are compared by identity.
     *
     * @param matchCandidate the match candidate that built the covering index scan
     */
    @VisibleForTesting
    record FetchGroupKey(@Nonnull MatchCandidate matchCandidate) {
        @Nonnull
        static Optional<FetchGroupKey> of(@Nonnull final RecordQueryFetchFromPartialRecordPlan fetchPlan) {
            RecordQueryPlan innerPlan = fetchPlan.getChild();
            while (innerPlan instanceof RecordQueryPredicatesFilterPlan) {
                innerPlan = ((RecordQueryPredicatesFilterPlan)innerPlan).getChild();
            }
            if (!(innerPlan instanceof RecordQueryCoveringIndexPlan)) {
                return Optional.empty();
            }
            return ((RecordQueryCoveringIndexPlan)innerPlan).getIndexPlan().getMatchCandidateMaybe().map(FetchGroupKey::new);
        }

        @Override
        @SuppressWarnings("PMD.CompareObjectsWithEquals")
        public boolean equals(final Object other) {
            return other instanceof FetchGroupKey && ((FetchGroupKey)other).matchCandidate == matchCandidate;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(matchCandidate);
        }
    }
}
