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
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpressionWithPredicates;
import com.apple.foundationdb.record.query.plan.cascades.predicates.AndPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ConstantPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.PredicateWithComparisons;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.RangeConstraints;
import com.apple.foundationdb.record.query.plan.cascades.properties.PredicateCountByLevelProperty;
import com.apple.foundationdb.record.query.plan.planning.BooleanPredicateNormalizer;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.Optional;
import java.util.Set;

import static com.apple.foundationdb.record.query.plan.cascades.properties.ExpressionCountProperty.selectCount;
import static com.apple.foundationdb.record.query.plan.cascades.properties.ExpressionCountProperty.tableFunctionCount;
import static com.apple.foundationdb.record.query.plan.cascades.properties.NormalizedResidualPredicateProperty.normalizedPredicateMetrics;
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
                    mostScannablePredicatesTiebreaker(),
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
    static ScannablePredicatesTiebreaker mostScannablePredicatesTiebreaker() {
        return ScannablePredicatesTiebreaker.INSTANCE;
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
            // its combined query predicates. If these are equal, pick the expression whose conjuncts have the
            // smallest maximum number of disjuncts.
            //
            final BooleanPredicateNormalizer.PredicateMetrics aMetrics = normalizedPredicateMetrics(a);
            final BooleanPredicateNormalizer.PredicateMetrics bMetrics = normalizedPredicateMetrics(b);
            final int conjunctsCompare = Long.compare(aMetrics.getNormalFormFullSize(), bMetrics.getNormalFormFullSize());
            if (conjunctsCompare != 0) {
                return conjunctsCompare;
            }
            return Integer.compare(aMetrics.getNormalFormMaximumNumMinors(), bMetrics.getNormalFormMaximumNumMinors());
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

    static class ScannablePredicatesTiebreaker implements Tiebreaker<RelationalExpression> {
        private static final ScannablePredicatesTiebreaker INSTANCE = new ScannablePredicatesTiebreaker();

        @Override
        public int compare(@Nonnull final RecordQueryPlannerConfiguration configuration,
                           @Nonnull final PlanOpsMap opsMapA,
                           @Nonnull final PlanOpsMap opsMapB,
                           @Nonnull final RelationalExpression a,
                           @Nonnull final RelationalExpression b) {
            // Pick the expression with more predicates that can become a scan range. For example, an expression
            // that has something like `NOT(«expr» IS NOT NULL)` will lose against the simplified version with
            // `«expr» IS NULL`, since the latter is sargable.
            return Integer.compare(scannablePredicateCount(b), scannablePredicateCount(a));
        }

        /**
         * Counts the predicates of the given expression that can become a scan range rather than having to be
         * evaluated as a residual filter. Only the predicates that are owned by the expression directly are
         * considered, and tautologies are skipped, since they contribute neither a range nor a filter. An underlying
         * assumption is that the two expressions being compared here range over the same children, so that their
         * difference is in their own predicates. In practice, this holds well enough: the tiebreakers ranked ahead of
         * this one already require both expressions to agree on the number of select boxes, on the number of normalized
         * conjuncts, and on the number of predicates at each level of the expression tree. What is left to differ is
         * mainly the kind of the predicates, not where they sit.
         *
         * <p>The traversal descends into conjunctions, since each conjunct can be matched on its own, but no further,
         * since a comparison underneath a {@code NOT} or an {@code OR} cannot become a scan range no matter the shape.
         *
         * @param expression the expression to inspect
         * @return the number of predicates that can become a scan range
         */
        private static int scannablePredicateCount(@Nonnull final RelationalExpression expression) {
            if (!(expression instanceof RelationalExpressionWithPredicates withPredicates)) {
                return 0;
            }
            return (int)withPredicates.getPredicates()
                    .stream()
                    .flatMap(AndPredicate::allConjuncts)
                    .filter(predicate -> !predicate.isTautology())
                    .filter(ScannablePredicatesTiebreaker::canBecomeScanRange)
                    .count();
        }

        /**
         * Returns whether the given predicate could become a scan range. A {@link ConstantPredicate} can, since it
         * does not depend on the record: it either holds for every record or for none, regardless of how the records
         * are scanned. A predicate carrying comparisons can if all of them are usable in a scan prefix. Anything else
         * cannot be matched against an index.
         *
         * <p>This is a syntactic classification that only looks at the kind of the comparisons. It does not check
         * whether the compared value can be matched against an actual index, so a comparison such as {@code f(x) = 1}
         * counts as well. Conversely, a kind of comparison that cannot take part in a scan prefix does not count, even
         * if it can drive another plan shape, such as {@code IN} with an in-join or in-union plan.
         *
         * @param predicate the predicate to classify
         * @return {@code true} if the predicate could become a scan range
         */
        private static boolean canBecomeScanRange(@Nonnull final QueryPredicate predicate) {
            if (predicate instanceof ConstantPredicate) {
                return true;
            }
            if (predicate instanceof PredicateWithComparisons withComparisons) {
                return withComparisons.getComparisons().stream().allMatch(RangeConstraints::canBeUsedInScanPrefix);
            }
            return false;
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
