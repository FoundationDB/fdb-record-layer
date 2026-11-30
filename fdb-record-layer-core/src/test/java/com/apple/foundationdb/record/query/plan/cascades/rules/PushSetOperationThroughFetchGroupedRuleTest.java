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
import com.apple.test.Tags;
import com.google.common.collect.Iterables;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link PushSetOperationThroughFetchGroupedRule}.
 */
@Tag(Tags.RequiresFDB)
class PushSetOperationThroughFetchGroupedRuleTest extends FDBRecordStoreQueryTestBase {

    /**
     * The rule's own yields are fetches over set operations whose legs are references with several members. Such a
     * fetch can show up as a leg member of an outer set operation. Grouping it must not hash it: a plan's hash code is
     * structural and dereferences every reference below it, which throws for references with more than one member.
     * The references are only pruned to a single member once planning is done, so the checks run while planning, right
     * after the rule yields.
     */
    @Test
    void groupingDoesNotHashUnrecognizedFetches() throws Exception {
        setUseCascadesPlanner(true);
        complexQuerySetup(complexQuerySetupHook());
        final CascadesPlanner cascadesPlanner = (CascadesPlanner)planner;
        cascadesPlanner.setConfiguration(groupedPushRuleConfiguration().build());

        final YieldCollector collector = new YieldCollector();
        PlannerEventListeners.addListener(YieldCollector.class, collector);
        try {
            cascadesPlanner.planQuery(RecordQuery.newBuilder()
                            .setRecordType("MySimpleRecord")
                            .setFilter(Query.or(Query.field("num_value_unique").equalsValue(0),
                                    Query.field("num_value_3_indexed").equalsValue(1)))
                            .build(),
                    ParameterRelationshipGraph.empty());
        } finally {
            PlannerEventListeners.removeListener(YieldCollector.class);
        }

        assertFalse(collector.checks.isEmpty());
        for (final Check check : collector.checks) {
            // the hazard this test guards against
            assertTrue(check.hashCodeThrew);
            assertNull(check.groupingFailure);
            assertEquals(1, check.groups.size());
            assertSame(check.yield, Iterables.getOnlyElement(Iterables.getOnlyElement(check.groups)));
        }
    }

    /**
     * What was observed for one of the rule's yields, while planning.
     */
    private static final class Check {
        @Nonnull
        private final RecordQueryFetchFromPartialRecordPlan yield;
        private final boolean hashCodeThrew;
        @Nonnull
        private final List<List<RecordQueryFetchFromPartialRecordPlan>> groups;
        @Nullable
        private final RuntimeException groupingFailure;

        private Check(@Nonnull final RecordQueryFetchFromPartialRecordPlan yield) {
            this.yield = yield;
            boolean threw = false;
            try {
                yield.hashCode();
            } catch (Reference.UngettableReferenceException e) {
                threw = true;
            }
            this.hashCodeThrew = threw;
            List<List<RecordQueryFetchFromPartialRecordPlan>> grouped = List.of();
            RuntimeException failure = null;
            try {
                grouped = PushSetOperationThroughFetchGroupedRule.groupFetches(Reference.ofFinalExpressions(PlannerStage.PLANNED, List.of(yield)));
            } catch (RuntimeException e) {
                failure = e;
            }
            this.groups = grouped;
            this.groupingFailure = failure;
        }
    }

    @Nonnull
    @SuppressWarnings("unchecked")
    private static RecordQueryPlannerConfiguration.Builder groupedPushRuleConfiguration() {
        return RecordQueryPlannerConfiguration.builder()
                .enableTransformationRule((Class<? extends AbstractCascadesRule<?>>)(Class<?>)PushSetOperationThroughFetchGroupedRule.class)
                .disableTransformationRule((Class<? extends AbstractCascadesRule<?>>)(Class<?>)PushSetOperationThroughFetchRule.class);
    }

    private static boolean hasMultiMemberReferenceBelow(@Nonnull final RelationalExpression expression) {
        for (final Quantifier quantifier : expression.getQuantifiers()) {
            final Reference reference = quantifier.getRangesOver();
            if (reference.getAllMemberExpressions().size() != 1) {
                return true;
            }
            for (final RelationalExpression member : reference.getAllMemberExpressions()) {
                if (hasMultiMemberReferenceBelow(member)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Checks each of the rule's yields that is a fetch with a multi-member reference somewhere below it.
     */
    private static final class YieldCollector implements PlannerEventListeners.EventListener {
        private final List<Check> checks = new ArrayList<>();

        @Override
        public void onQuery(final String queryAsString, final PlanContext planContext) {
            // nothing to do
        }

        @Override
        public void onEvent(final PlannerEvent event) {
            if (!(event instanceof TransformRuleCallPlannerEvent) || event.getLocation() != PlannerEvent.Location.END) {
                return;
            }
            final TransformRuleCallPlannerEvent ruleCallEvent = (TransformRuleCallPlannerEvent)event;
            if (!(ruleCallEvent.getRule() instanceof PushSetOperationThroughFetchGroupedRule)) {
                return;
            }
            for (final RelationalExpression yield : ruleCallEvent.getRuleCall().getNewFinalExpressions()) {
                if (yield instanceof RecordQueryFetchFromPartialRecordPlan && hasMultiMemberReferenceBelow(yield)) {
                    checks.add(new Check((RecordQueryFetchFromPartialRecordPlan)yield));
                }
            }
        }

        @Override
        public void onDone() {
            // nothing to do
        }
    }
}
