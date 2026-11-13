/*
 * RewritingCostModel.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2025 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.query.plan.RecordQueryPlannerConfiguration;
import com.apple.foundationdb.record.query.plan.cascades.CascadesPlanner;
import com.apple.foundationdb.record.query.plan.cascades.PlannerPhase;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.properties.PredicateCountByLevelProperty;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.Optional;
import java.util.Set;

import static com.apple.foundationdb.record.query.plan.cascades.properties.ExpressionCountProperty.selectCount;
import static com.apple.foundationdb.record.query.plan.cascades.properties.ExpressionCountProperty.tableFunctionCount;
import static com.apple.foundationdb.record.query.plan.cascades.properties.NormalizedResidualPredicateProperty.countNormalizedConjuncts;
import static com.apple.foundationdb.record.query.plan.cascades.properties.PredicateComplexityProperty.predicateComplexity;
import static com.apple.foundationdb.record.query.plan.cascades.properties.PredicateCountByLevelProperty.predicateCountByLevel;

/**
 * A comparator implementing the current heuristic cost model for the {@link CascadesPlanner} during the
 * {@link PlannerPhase#REWRITING} phase. It contains rules that are designed to favor plans that have
 * been rewritten into a canonicalized form (e.g., merged select boxes, pushed predicates down, etc.).
 */
@API(API.Status.EXPERIMENTAL)
@SuppressWarnings("PMD.TooManyStaticImports")
public class RewritingCostModel implements CascadesCostModel<RelationalExpression> {
    @Nonnull
    private static final Tiebreaker<RelationalExpression> tiebreaker =
            Tiebreaker.combineTiebreakers(ImmutableList.of(
                    lowestNumSelectExpressionsTiebreaker(),
                    lowestNumTableFunctionsTiebreaker(),
                    fewestNormalizedConjunctsTiebreaker(),
                    deepestPredicatesTiebreaker(),
                    lowestPredicateComplexityTiebreaker(),
                    semanticHashTiebreaker(),
                    PickRightTiebreaker.pickRightTiebreaker()));

    @Nonnull
    private final RecordQueryPlannerConfiguration configuration;

    public RewritingCostModel(@Nonnull final RecordQueryPlannerConfiguration configuration) {
        this.configuration = configuration;
    }

    @Nonnull
    @Override
    public RecordQueryPlannerConfiguration getConfiguration() {
        return configuration;
    }

    @Nonnull
    @Override
    public Optional<RelationalExpression> getBestExpression(@Nonnull final Set<? extends RelationalExpression> expressions) {
        return costExpressions(expressions).getOnlyExpressionMaybe();
    }

    @Nonnull
    private TiebreakerResult<RelationalExpression> costExpressions(@Nonnull final Set<? extends RelationalExpression> expressions) {
        return Tiebreaker.ofContext(getConfiguration(), expressions, RelationalExpression.class)
                .thenApply(tiebreaker);
    }

    @Nonnull
    static LowestNumSelectExpressionsTiebreaker lowestNumSelectExpressionsTiebreaker() {
        return LowestNumSelectExpressionsTiebreaker.INSTANCE;
    }

    @Nonnull
    static LowestNumTableFunctionsTiebreaker lowestNumTableFunctionsTiebreaker() {
        return LowestNumTableFunctionsTiebreaker.INSTANCE;
    }

    @Nonnull
    static NormalizedConjuctsTiebreaker fewestNormalizedConjunctsTiebreaker() {
        return NormalizedConjuctsTiebreaker.INSTANCE;
    }

    @Nonnull
    static PredicateCountByLevelTiebreaker deepestPredicatesTiebreaker() {
        return PredicateCountByLevelTiebreaker.INSTANCE;
    }

    @Nonnull
    static LowestPredicateComplexityTiebreaker lowestPredicateComplexityTiebreaker() {
        return LowestPredicateComplexityTiebreaker.INSTANCE;
    }

    @Nonnull
    static SemanticHashTiebreaker semanticHashTiebreaker() {
        return SemanticHashTiebreaker.INSTANCE;
    }

    static class LowestNumSelectExpressionsTiebreaker implements Tiebreaker<RelationalExpression> {
        private static final LowestNumSelectExpressionsTiebreaker INSTANCE = new LowestNumSelectExpressionsTiebreaker();

        @Override
        public int compare(@Nonnull final RecordQueryPlannerConfiguration configuration,
                           @Nonnull final PlanOpsMap opsMapA,
                           @Nonnull final PlanOpsMap opsMapB,
                           @Nonnull final RelationalExpression a, @Nonnull final RelationalExpression b) {
            //
            // Choose the expression with the fewest select boxes
            //
            final int aSelects = selectCount().evaluate(a);
            final int bSelects = selectCount().evaluate(b);
            return Integer.compare(aSelects, bSelects);
        }
    }

    static class LowestNumTableFunctionsTiebreaker implements Tiebreaker<RelationalExpression> {
        private static final LowestNumTableFunctionsTiebreaker INSTANCE = new LowestNumTableFunctionsTiebreaker();

        @Override
        public int compare(@Nonnull final RecordQueryPlannerConfiguration configuration,
                           @Nonnull final PlanOpsMap opsMapA,
                           @Nonnull final PlanOpsMap opsMapB,
                           @Nonnull final RelationalExpression a, @Nonnull final RelationalExpression b) {
            //
            // Choose the expression with the fewest TableFunction expressions
            //
            final int aTableFunctions = tableFunctionCount().evaluate(a);
            final int bTableFunctions = tableFunctionCount().evaluate(b);
            return Integer.compare(aTableFunctions, bTableFunctions);
        }
    }

    static class NormalizedConjuctsTiebreaker implements Tiebreaker<RelationalExpression> {
        private static final NormalizedConjuctsTiebreaker INSTANCE = new NormalizedConjuctsTiebreaker();

        @Override
        public int compare(@Nonnull final RecordQueryPlannerConfiguration configuration,
                           @Nonnull final PlanOpsMap opsMapA,
                           @Nonnull final PlanOpsMap opsMapB,
                           @Nonnull final RelationalExpression a,
                           @Nonnull final RelationalExpression b) {
            //
            // Pick the expression which has the least number of conjuncts in the normalized form of
            // its combined query predicates.
            //
            final long aNormalizedConjuncts = countNormalizedConjuncts(a);
            final long bNormalizedConjuncts = countNormalizedConjuncts(b);
            return Long.compare(aNormalizedConjuncts, bNormalizedConjuncts);
        }
    }

    static class PredicateCountByLevelTiebreaker implements Tiebreaker<RelationalExpression> {
        private static final PredicateCountByLevelTiebreaker INSTANCE = new PredicateCountByLevelTiebreaker();

        @Override
        public int compare(@Nonnull final RecordQueryPlannerConfiguration configuration,
                           @Nonnull final PlanOpsMap opsMapA,
                           @Nonnull final PlanOpsMap opsMapB,
                           @Nonnull final RelationalExpression a,
                           @Nonnull final RelationalExpression b) {
            //
            // Pick the expression which has a higher number of query predicates at a deeper level of
            // the expression tree.
            //
            final PredicateCountByLevelProperty.PredicateCountByLevelInfo aPredicateCountByLevel = predicateCountByLevel().evaluate(a);
            final PredicateCountByLevelProperty.PredicateCountByLevelInfo bPredicateCountByLevel = predicateCountByLevel().evaluate(b);
            return PredicateCountByLevelProperty.PredicateCountByLevelInfo.compare(bPredicateCountByLevel, aPredicateCountByLevel);
        }
    }

    static class LowestPredicateComplexityTiebreaker implements Tiebreaker<RelationalExpression> {
        private static final LowestPredicateComplexityTiebreaker INSTANCE = new LowestPredicateComplexityTiebreaker();

        @Override
        public int compare(@Nonnull final RecordQueryPlannerConfiguration configuration,
                           @Nonnull final PlanOpsMap opsMapA,
                           @Nonnull final PlanOpsMap opsMapB,
                           @Nonnull final RelationalExpression a,
                           @Nonnull final RelationalExpression b) {
            //
            // Pick the expression whose most complex query predicate has the smallest diameter. The number of
            // normalized conjuncts does not capture this: a predicate and a simplified form of it can have the same
            // number of conjuncts but a different depth.
            //
            final int aPredicateComplexity = predicateComplexity().evaluate(a);
            final int bPredicateComplexity = predicateComplexity().evaluate(b);
            return Integer.compare(aPredicateComplexity, bPredicateComplexity);
        }
    }

    static class SemanticHashTiebreaker implements Tiebreaker<RelationalExpression> {
        private static final SemanticHashTiebreaker INSTANCE = new SemanticHashTiebreaker();

        @Override
        public int compare(@Nonnull final RecordQueryPlannerConfiguration configuration,
                           @Nonnull final PlanOpsMap opsMapA,
                           @Nonnull final PlanOpsMap opsMapB,
                           @Nonnull final RelationalExpression a, @Nonnull final RelationalExpression b) {
            final int aSemanticHash = a.semanticHashCode();
            final int bSemanticHash = b.semanticHashCode();
            return Integer.compare(aSemanticHash, bSemanticHash);
        }
    }
}
