/*
 * ExpressionCountProperty.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2019 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.query.plan.cascades.properties;

import com.apple.foundationdb.record.query.plan.cascades.ExpressionProperty;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.expressions.LogicalFilterExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpressionVisitorWithDefaults;
import com.apple.foundationdb.record.query.plan.cascades.expressions.SelectExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.TableFunctionExpression;
import com.apple.foundationdb.record.query.plan.cascades.rules.SelectMergeRule;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;

import javax.annotation.Nonnull;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.ToIntFunction;

/**
 * A property representing a count over a relational planner expression; that is, the sum of a per-expression count
 * over all expressions in the DAG of the root expression. Most instances count the expressions of any of a set of
 * relational planner expression types. Others, such as {@link #nullOnEmptyCount()}, count a feature of each expression,
 * in which case an expression can contribute more than once.
 */
public final class ExpressionCountProperty implements ExpressionProperty<Integer> {
    /**
     * Counts "select-like" relational expressions in a subtree. This is used by {@link SelectMergeRule} to estimate
     * the complexity of a child branch when choosing merge candidates.
     */
    @Nonnull
    private static final ExpressionCountProperty SELECT_COUNT = ofTrackedTypes(SelectExpression.class, LogicalFilterExpression.class);
    @Nonnull
    private static final ExpressionCountProperty TABLE_FUNCTION_COUNT = ofTrackedTypes(TableFunctionExpression.class);
    @Nonnull
    private static final ExpressionCountProperty NULL_ON_EMPTY_COUNT =
            new ExpressionCountProperty(expr -> expr.getQuantifiers().stream()
                    .mapToInt(q -> q instanceof Quantifier.ForEach forEach && forEach.isNullOnEmpty() ? 1 : 0)
                    .sum(), true);

    private final boolean isTracked;
    private final ToIntFunction<? super RelationalExpression> counter;

    private ExpressionCountProperty(@Nonnull final ToIntFunction<? super RelationalExpression> counter,
                                    final boolean isTracked) {
        this.counter = counter;
        this.isTracked = isTracked;
    }

    @Nonnull
    @Override
    public ExpressionCountVisitor createVisitor() {
        return new ExpressionCountVisitor();
    }

    public int evaluate(@Nonnull final Reference reference) {
        return evaluate(reference.get());
    }

    public int evaluate(@Nonnull final RelationalExpression expression) {
        return Objects.requireNonNull(createVisitor().visit(expression));
    }

    @Nonnull
    public static ExpressionCountProperty selectCount() {
        return SELECT_COUNT;
    }

    @Nonnull
    public static ExpressionCountProperty tableFunctionCount() {
        return TABLE_FUNCTION_COUNT;
    }

    /**
     * {@return a property that counts the null-on-empty quantifiers in a subtree}
     */
    @Nonnull
    public static ExpressionCountProperty nullOnEmptyCount() {
        return NULL_ON_EMPTY_COUNT;
    }

    public class ExpressionCountVisitor implements RelationalExpressionVisitorWithDefaults<Integer> {
        // Note: This inner class is not static. It relies on state that is contained within the parent class

        @Nonnull
        @Override
        public Integer visitDefault(@Nonnull final RelationalExpression expression) {
            return fromChildren(expression).stream().mapToInt(Integer::intValue).sum() +
                    counter.applyAsInt(expression);
        }

        @Nonnull
        private List<Integer> fromChildren(@Nonnull final RelationalExpression expression) {
            return expression.getQuantifiers()
                    .stream()
                    .map(quantifier -> forReference(quantifier.getRangesOver()))
                    .collect(ImmutableList.toImmutableList());
        }

        private int forReference(@Nonnull final Reference reference) {
            final var finalExpressions = reference.getFinalExpressions();
            Verify.verify(finalExpressions.size() == 1);
            if (isTracked) {
                final var memberResults =
                        reference.getPropertyForExpressions(ExpressionCountProperty.this).values();
                return Iterables.getOnlyElement(memberResults);
            }
            return visit(Iterables.getOnlyElement(finalExpressions));
        }
    }

    @Nonnull
    @SafeVarargs
    private static ExpressionCountProperty ofTrackedTypes(Class<? extends RelationalExpression>... expressionTypes) {
        return ofTypes(true, expressionTypes);
    }

    @Nonnull
    @SafeVarargs
    @SuppressWarnings("varargs")
    private static ExpressionCountProperty ofTypes(final boolean isTracked,
                                                   Class<? extends RelationalExpression>... expressionTypes) {
        return new ExpressionCountProperty(expr -> Arrays.stream(expressionTypes)
                .anyMatch(type -> type.isInstance(expr)) ? 1 : 0, isTracked);
    }
}
