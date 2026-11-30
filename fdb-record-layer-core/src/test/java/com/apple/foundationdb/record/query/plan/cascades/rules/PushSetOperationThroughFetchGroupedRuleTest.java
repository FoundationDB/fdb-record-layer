/*
 * PushSetOperationThroughFetchGroupedRuleTest.java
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

import com.apple.foundationdb.record.provider.foundationdb.query.FDBRecordStoreQueryTestBase;
import com.apple.foundationdb.record.query.ParameterRelationshipGraph;
import com.apple.foundationdb.record.query.RecordQuery;
import com.apple.foundationdb.record.query.expressions.Query;
import com.apple.foundationdb.record.query.plan.RecordQueryPlannerConfiguration;
import com.apple.foundationdb.record.query.plan.cascades.AbstractCascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.CascadesPlanner;
import com.apple.foundationdb.record.query.plan.cascades.PlanContext;
import com.apple.foundationdb.record.query.plan.cascades.PlannerStage;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.events.PlannerEvent;
import com.apple.foundationdb.record.query.plan.cascades.events.PlannerEventListeners;
import com.apple.foundationdb.record.query.plan.cascades.events.TransformRuleCallPlannerEvent;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryFetchFromPartialRecordPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryUnorderedUnionPlan;
import com.apple.test.Tags;
import com.google.common.collect.Iterables;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link PushSetOperationThroughFetchGroupedRule}, checked while planning
 * {@code num_value_unique = 0 OR num_value_3_indexed = 1} (references are pruned to one member once planning is done).
 */
@Tag(Tags.RequiresFDB)
class PushSetOperationThroughFetchGroupedRuleTest extends FDBRecordStoreQueryTestBase {

    /**
     * The rule's yields have multi-member references below them, which a plan's structural {@code hashCode} cannot
     * handle. Grouping such a yield (as a leg member of an outer set operation) must not hash it.
     */
    @Test
    void groupingDoesNotHashUnrecognizedFetches() throws Exception {
        final List<RecordQueryFetchFromPartialRecordPlan> checked = new ArrayList<>();
        planTwoArmOr(event -> {
            if (event.getLocation() != PlannerEvent.Location.END) {
                return;
            }
            for (final RelationalExpression yield : event.getRuleCall().getNewFinalExpressions()) {
                if (yield instanceof RecordQueryFetchFromPartialRecordPlan && hasMultiMemberReferenceBelow(yield)) {
                    assertThrows(Reference.UngettableReferenceException.class, yield::hashCode);
                    final var groups = PushSetOperationThroughFetchGroupedRule.groupFetches(
                            Reference.ofFinalExpressions(PlannerStage.PLANNED, List.of(yield)));
                    assertSame(yield, Iterables.getOnlyElement(Iterables.getOnlyElement(groups)));
                    checked.add((RecordQueryFetchFromPartialRecordPlan)yield);
                }
            }
        });
        assertFalse(checked.isEmpty());
    }

    /**
     * Fetches are grouped by match candidate: the {@code num_value_unique} leg has one group (its equality-bound and
     * full scans), the {@code num_value_3_indexed} leg two (its own index's candidate, and {@code multi_index}'s).
     */
    @Test
    void fetchesAreGroupedByMatchCandidate() throws Exception {
        final List<List<List<Integer>>> groupSizesPerCall = new ArrayList<>();
        planTwoArmOr(event -> {
            if (event.getLocation() != PlannerEvent.Location.BEGIN || !(event.getBindable() instanceof RecordQueryUnorderedUnionPlan)) {
                return;
            }
            final List<List<Integer>> groupSizes = new ArrayList<>();
            for (final Quantifier quantifier : ((RecordQueryUnorderedUnionPlan)event.getBindable()).getQuantifiers()) {
                final var groups = PushSetOperationThroughFetchGroupedRule.groupFetches(quantifier.getRangesOver());
                final List<Optional<PushSetOperationThroughFetchGroupedRule.FetchGroupKey>> keys = new ArrayList<>();
                final List<Integer> sizes = new ArrayList<>();
                for (final var group : groups) {
                    final var key = PushSetOperationThroughFetchGroupedRule.FetchGroupKey.of(group.get(0));
                    group.forEach(fetchPlan -> assertEquals(key, PushSetOperationThroughFetchGroupedRule.FetchGroupKey.of(fetchPlan)));
                    keys.add(key);
                    sizes.add(group.size());
                }
                assertEquals(keys.size(), Set.copyOf(keys).size(), "groups of a leg must have different keys");
                groupSizes.add(sizes);
            }
            groupSizesPerCall.add(groupSizes);
        });
        assertTrue(groupSizesPerCall.contains(List.of(List.of(2), List.of(2, 1))), () -> "groupings: " + groupSizesPerCall);
    }

    /** Plans the two-arm OR with the grouped rule, passing each of its rule call events to {@code onRuleCall}. */
    @SuppressWarnings("unchecked")
    private void planTwoArmOr(@Nonnull final Consumer<TransformRuleCallPlannerEvent> onRuleCall) throws Exception {
        setUseCascadesPlanner(true);
        complexQuerySetup(complexQuerySetupHook());
        final CascadesPlanner cascadesPlanner = (CascadesPlanner)planner;
        cascadesPlanner.setConfiguration(RecordQueryPlannerConfiguration.builder()
                .enableTransformationRule((Class<? extends AbstractCascadesRule<?>>)(Class<?>)PushSetOperationThroughFetchGroupedRule.class)
                .disableTransformationRule((Class<? extends AbstractCascadesRule<?>>)(Class<?>)PushSetOperationThroughFetchRule.class)
                .build());
        PlannerEventListeners.addListener(RuleCallListener.class, new RuleCallListener(onRuleCall));
        try {
            cascadesPlanner.planQuery(RecordQuery.newBuilder()
                            .setRecordType("MySimpleRecord")
                            .setFilter(Query.or(Query.field("num_value_unique").equalsValue(0),
                                    Query.field("num_value_3_indexed").equalsValue(1)))
                            .build(),
                    ParameterRelationshipGraph.empty());
        } finally {
            PlannerEventListeners.removeListener(RuleCallListener.class);
        }
    }

    private static boolean hasMultiMemberReferenceBelow(@Nonnull final RelationalExpression expression) {
        return expression.getQuantifiers().stream()
                .map(Quantifier::getRangesOver)
                .anyMatch(reference -> reference.getAllMemberExpressions().size() != 1 ||
                        reference.getAllMemberExpressions().stream()
                                .anyMatch(PushSetOperationThroughFetchGroupedRuleTest::hasMultiMemberReferenceBelow));
    }

    /** Passes the grouped rule's rule call events on. */
    private static final class RuleCallListener implements PlannerEventListeners.EventListener {
        @Nonnull
        private final Consumer<TransformRuleCallPlannerEvent> onRuleCall;

        private RuleCallListener(@Nonnull final Consumer<TransformRuleCallPlannerEvent> onRuleCall) {
            this.onRuleCall = onRuleCall;
        }

        @Override
        public void onQuery(final String queryAsString, final PlanContext planContext) {
            // nothing to do
        }

        @Override
        public void onEvent(final PlannerEvent event) {
            if (event instanceof TransformRuleCallPlannerEvent &&
                    ((TransformRuleCallPlannerEvent)event).getRule() instanceof PushSetOperationThroughFetchGroupedRule) {
                onRuleCall.accept((TransformRuleCallPlannerEvent)event);
            }
        }

        @Override
        public void onDone() {
            // nothing to do
        }
    }
}
