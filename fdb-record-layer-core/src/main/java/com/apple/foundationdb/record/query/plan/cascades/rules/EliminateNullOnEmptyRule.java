/*
 * EliminateNullOnEmptyRule.java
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

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.query.plan.cascades.AbstractCascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.ExplorationCascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.ExplorationCascadesRuleCall;
import com.apple.foundationdb.record.query.plan.cascades.GraphExpansion;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.expressions.SelectExpression;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.BindingMatcher;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.CollectionMatcher;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.PlannerBindings;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.simplification.ConstantPredicateFoldingUtil;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.MultiMatcher.atLeastOne;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.QuantifierMatchers.forEachQuantifier;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.QuantifierMatchers.withNullOnEmpty;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RelationalExpressionMatchers.selectExpression;

/**
 * Eliminates every null-on-empty quantifier underneath a {@link SelectExpression} whose predicates reject the null
 * tuple at that quantifier's alias. The rule fires once per matching {@code SelectExpression} and rewrites all
 * eligible null-on-empty quantifiers in a single yielded expression.
 */
public class EliminateNullOnEmptyRule extends AbstractCascadesRule<SelectExpression> implements ExplorationCascadesRule<SelectExpression> {

    @Nonnull
    private static final CollectionMatcher<Quantifier.ForEach> nullOnEmptyQuantifiers =
            atLeastOne(withNullOnEmpty(true, forEachQuantifier()));

    @Nonnull
    private static final BindingMatcher<SelectExpression> root = selectExpression(nullOnEmptyQuantifiers);

    public EliminateNullOnEmptyRule() {
        super(root);
    }

    @Override
    public void onMatch(@Nonnull final ExplorationCascadesRuleCall call) {
        final PlannerBindings bindings = call.getBindings();
        final SelectExpression select = bindings.get(root);
        final Set<CorrelationIdentifier> aliases = computeNullOnEmptyQuantifiersToEliminate(select,
                bindings.get(nullOnEmptyQuantifiers), call.getEvaluationContext());
        if (aliases.isEmpty()) {
            return;
        }
        final SelectExpression rewrittenSelect = rebuildSelectWithPlainForEachQuantifiers(select, aliases,
                Quantifier::getRangesOver);
        call.yieldExploratoryExpression(rewrittenSelect);
    }

    /**
     * Determines which of the given null-on-empty quantifiers of {@code select} can be eliminated. A quantifier
     * qualifies if some predicate of the select provably rejects null at its alias.
     *
     * <p>The result collects aliases rather than quantifiers because two null-on-empty for-each quantifiers ranging
     * over structurally identical references compare equal under {@code ForEach#equals}, and thus would get conflated.
     *
     * <p>If the select has no predicates to begin with, no quantifier qualifies. This is fine, as “no predicate”
     * effectively means the {@code TRUE} predicate, which is null-accepting.
     *
     * @param select the select expression owning the quantifiers
     * @param nullOnEmptyQuantifiers the null-on-empty quantifiers of {@code select} to consider
     * @param evaluationContext the context in which to evaluate constants in the predicates
     * @return the aliases of the quantifiers whose null-on-empty flag can be dropped
     */
    @Nonnull
    static Set<CorrelationIdentifier> computeNullOnEmptyQuantifiersToEliminate(
            @Nonnull final SelectExpression select,
            @Nonnull final Collection<Quantifier.ForEach> nullOnEmptyQuantifiers,
            @Nonnull final EvaluationContext evaluationContext) {
        final List<? extends QueryPredicate> predicates = select.getPredicates();
        return nullOnEmptyQuantifiers.stream()
                .map(Quantifier::getAlias)
                .filter(alias -> predicates.stream().anyMatch(
                        predicate -> ConstantPredicateFoldingUtil.rejectsNull(predicate, alias, evaluationContext)))
                .collect(ImmutableSet.toImmutableSet());
    }

    /**
     * Rebuilds {@code select} with the quantifiers of the given aliases replaced by normal for-each quantifiers,
     * preserving their aliases.
     *
     * @param select the select expression to rebuild
     * @param aliases the aliases of the null-on-empty quantifiers to replace
     * @param referenceOf the reference that each quantifier of {@code select} should range over in the result. Passing
     *        {@code Quantifier::getRangesOver} leaves the sibling quantifiers, and the reference of each rewritten one,
     *        untouched.
     * @return the rebuilt select expression
     */
    @Nonnull
    static SelectExpression rebuildSelectWithPlainForEachQuantifiers(
            @Nonnull final SelectExpression select,
            @Nonnull final Set<CorrelationIdentifier> aliases,
            @Nonnull final Function<Quantifier, Reference> referenceOf) {
        final List<Quantifier> newQuantifiers = select.getQuantifiers().stream()
                .map(q -> {
                    final Reference reference = referenceOf.apply(q);
                    if (!(q instanceof Quantifier.ForEach f) || !aliases.contains(f.getAlias())) {
                        return reference == q.getRangesOver() ? q : q.overNewReference(reference);
                    }
                    Verify.verify(f.getFlowedObjectType().isNullable());
                    return Quantifier.forEachBuilder().withAlias(f.getAlias()).build(reference);
                })
                .collect(ImmutableList.toImmutableList());

        return GraphExpansion.builder()
                .addAllQuantifiers(newQuantifiers)
                .addAllPredicates(select.getPredicates())
                .build()
                .buildSelectWithResultValue(select.getResultValue());
    }
}
