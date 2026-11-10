/*
 * EliminateNullOnEmptyFinalRule.java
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

import com.apple.foundationdb.record.query.plan.cascades.AbstractCascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.CascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.ImplementationCascadesRule;
import com.apple.foundationdb.record.query.plan.cascades.ImplementationCascadesRuleCall;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.expressions.SelectExpression;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.BindingMatcher;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.CollectionMatcher;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.PlannerBindings;

import javax.annotation.Nonnull;
import java.util.Set;

import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.MultiMatcher.atLeastOne;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.QuantifierMatchers.forEachQuantifier;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.QuantifierMatchers.withNullOnEmpty;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RelationalExpressionMatchers.isFinalExpression;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RelationalExpressionMatchers.selectExpression;

/**
 * Eliminates every null-on-empty quantifier underneath a final {@link SelectExpression} whose predicates reject the
 * null tuple at that quantifier’s alias. This is the counterpart of {@link EliminateNullOnEmptyRule} for final
 * expressions.
 */
@SuppressWarnings("PMD.TooManyStaticImports")
public class EliminateNullOnEmptyFinalRule extends AbstractCascadesRule<SelectExpression>
        implements ImplementationCascadesRule<SelectExpression>, CascadesRule.OnPrunedInputsRule<SelectExpression> {

    @Nonnull
    private static final CollectionMatcher<Quantifier.ForEach> nullOnEmptyQuantifiers =
            atLeastOne(withNullOnEmpty(true, forEachQuantifier()));

    @Nonnull
    private static final BindingMatcher<SelectExpression> root =
            selectExpression(nullOnEmptyQuantifiers).where(isFinalExpression());

    public EliminateNullOnEmptyFinalRule() {
        super(root);
    }

    @Override
    public void onMatch(@Nonnull final ImplementationCascadesRuleCall call) {
        final PlannerBindings bindings = call.getBindings();
        final SelectExpression select = bindings.get(root);
        final Set<CorrelationIdentifier> aliases = EliminateNullOnEmptyRule.computeNullOnEmptyQuantifiersToEliminate(
                select, bindings.get(nullOnEmptyQuantifiers), call.getEvaluationContext());
        if (aliases.isEmpty()) {
            return;
        }

        // Rewrite `select`. Every quantifier, rewritten or not, ranges over a fresh reference that holds only the
        // final expressions of the original reference, as is required for a final expression.
        final SelectExpression rewrittenSelect = EliminateNullOnEmptyRule.rebuildSelectWithPlainForEachQuantifiers(
                select, aliases,
                q -> {
                    final Reference reference = q.getRangesOver();
                    return call.memoizeFinalExpressionsFromOther(reference, reference.getFinalExpressions());
                });
        call.yieldFinalExpression(rewrittenSelect);
    }
}
