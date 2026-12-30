/*
 * RewritingCostModelAutoQATest.java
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

package com.apple.foundationdb.record.query.plan.cascades.costing;

import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.RecordQueryPlannerConfiguration;
import com.apple.foundationdb.record.query.plan.cascades.LinkedIdentitySet;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.expressions.LogicalUnionExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.SelectExpression;
import com.apple.foundationdb.record.query.plan.cascades.predicates.OrPredicate;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Optional;

import static com.apple.foundationdb.record.provider.foundationdb.query.FDBQueryGraphTestHelpers.fieldPredicate;
import static com.apple.foundationdb.record.provider.foundationdb.query.FDBQueryGraphTestHelpers.forEach;
import static com.apple.foundationdb.record.provider.foundationdb.query.FDBQueryGraphTestHelpers.selectWithPredicates;
import static com.apple.foundationdb.record.query.plan.cascades.RuleTestHelper.EQUALS_42;
import static com.apple.foundationdb.record.query.plan.cascades.RuleTestHelper.baseT;
import static org.assertj.core.api.Assertions.assertThat;

@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class RewritingCostModelAutoQATest {
    private static final Comparisons.Comparison EQUALS_43 = new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, 43L);

    private static int compareConjuncts(@Nonnull RelationalExpression a, @Nonnull RelationalExpression b) {
        return RewritingCostModel.fewestNormalizedConjunctsTiebreaker().compare(
                RecordQueryPlannerConfiguration.defaultPlannerConfiguration(),
                new PlanOpsMap(a), new PlanOpsMap(b), a, b);
    }

    @Nonnull
    private static LogicalUnionExpression union(@Nonnull SelectExpression... branches) {
        return new LogicalUnionExpression(List.of(branches).stream().map(branch -> forEach(branch)).toList());
    }

    @Test
    void normalizedConjunctsUnionOfFiltersCountsLikeDisjunction() {
        // BUG AQA-84: NormalizedResidualPredicateProperty has no override for LogicalUnionExpression, so the fallback
        // ANDs the branch residuals and UNION ALL(a=42, a=43) counts as 2 conjuncts. Spec:
        // NormalizedResidualPredicateProperty javadoc ("unify set operations such a UNION and INTERSECTION with their
        // boolean counterparts OR and AND").
        // UNION ALL of (a = 42) and (a = 43) is one CNF conjunct (a = 42 OR a = 43), like the equivalent single filter
        final Quantifier q1 = baseT();
        final Quantifier q2 = baseT();
        final LogicalUnionExpression unionExpression = union(
                selectWithPredicates(q1, List.of("a", "b"), fieldPredicate(q1, "a", EQUALS_42)),
                selectWithPredicates(q2, List.of("a", "b"), fieldPredicate(q2, "a", EQUALS_43)));

        final Quantifier q3 = baseT();
        final SelectExpression orExpression = selectWithPredicates(q3, List.of("a", "b"),
                OrPredicate.or(fieldPredicate(q3, "a", EQUALS_42), fieldPredicate(q3, "a", EQUALS_43)));

        assertThat(compareConjuncts(unionExpression, orExpression))
                .as("union residual should be counted as OR of branch predicates")
                .isZero();
    }

    @Test
    void getBestExpressionEmptyAndSingletonSets() {
        // an empty set yields no best expression and a singleton yields its only member
        final RewritingCostModel costModel = new RewritingCostModel(RecordQueryPlannerConfiguration.defaultPlannerConfiguration());
        assertThat(costModel.getBestExpression(new LinkedIdentitySet<>())).isEmpty();

        final Quantifier q = baseT();
        final SelectExpression select = selectWithPredicates(q, List.of("a"), fieldPredicate(q, "a", EQUALS_42));
        final LinkedIdentitySet<RelationalExpression> single = new LinkedIdentitySet<>();
        single.add(select);
        final Optional<RelationalExpression> best = costModel.getBestExpression(single);
        assertThat(best).containsSame(select);
    }
}
