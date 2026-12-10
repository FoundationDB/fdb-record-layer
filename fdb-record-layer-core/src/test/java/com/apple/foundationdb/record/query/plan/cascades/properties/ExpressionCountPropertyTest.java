/*
 * ExpressionCountPropertyTest.java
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

package com.apple.foundationdb.record.query.plan.cascades.properties;

import com.apple.foundationdb.record.query.plan.cascades.GraphExpansion;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.expressions.SelectExpression;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import static com.apple.foundationdb.record.provider.foundationdb.query.FDBQueryGraphTestHelpers.column;
import static com.apple.foundationdb.record.provider.foundationdb.query.FDBQueryGraphTestHelpers.forEach;
import static com.apple.foundationdb.record.provider.foundationdb.query.FDBQueryGraphTestHelpers.forEachWithNullOnEmpty;
import static com.apple.foundationdb.record.provider.foundationdb.query.FDBQueryGraphTestHelpers.selectWithPredicates;
import static com.apple.foundationdb.record.query.plan.cascades.RuleTestHelper.baseT;
import static com.apple.foundationdb.record.query.plan.cascades.RuleTestHelper.baseTau;
import static com.apple.foundationdb.record.query.plan.cascades.properties.ExpressionCountProperty.nullOnEmptyCount;
import static com.apple.foundationdb.record.query.plan.cascades.properties.ExpressionCountProperty.selectCount;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the {@link ExpressionCountProperty}.
 */
class ExpressionCountPropertyTest {
    /**
     * Tests that an expression without any null-on-empty quantifier has a null-on-empty count of zero.
     * Query:
     * <pre>{@code
     * SELECT a FROM (SELECT a, b FROM T) sq
     * }</pre>
     */
    @Test
    void nullOnEmptyCount1() {
        final Quantifier sqQuantifier = forEach(selectWithPredicates(baseT(), ImmutableList.of("a", "b")));
        final SelectExpression expression = selectWithPredicates(sqQuantifier, ImmutableList.of("a"));

        assertThat(nullOnEmptyCount().evaluate(expression)).isZero();
    }

    /**
     * Tests that null-on-empty quantifiers at different levels of the expression are summed up.
     * Query:
     * <pre>{@code
     * SELECT a FROM (SELECT a, b FROM (SELECT a, b FROM T) OR ELSE NULL) OR ELSE NULL
     * }</pre>
     */
    @Test
    void nullOnEmptyCount2() {
        final Quantifier innerQuantifier =
                forEachWithNullOnEmpty(selectWithPredicates(baseT(), ImmutableList.of("a", "b")));
        final Quantifier outerQuantifier =
                forEachWithNullOnEmpty(selectWithPredicates(innerQuantifier, ImmutableList.of("a", "b")));
        final SelectExpression expression = selectWithPredicates(outerQuantifier, ImmutableList.of("a"));

        assertThat(nullOnEmptyCount().evaluate(expression)).isEqualTo(2);
    }

    /**
     * Tests that the count is over quantifiers rather than expressions, so that a single select expression with several
     * null-on-empty quantifiers contributes once per quantifier.
     * Query:
     * <pre>{@code
     * SELECT t.a, tau.alpha FROM (SELECT a FROM T) OR ELSE NULL t, (SELECT alpha FROM TAU) OR ELSE NULL tau
     * }</pre>
     */
    @Test
    void nullOnEmptyCount3() {
        final Quantifier tQuantifier = forEachWithNullOnEmpty(selectWithPredicates(baseT(), ImmutableList.of("a")));
        final Quantifier tauQuantifier =
                forEachWithNullOnEmpty(selectWithPredicates(baseTau(), ImmutableList.of("alpha")));
        final GraphExpansion.Builder graphBuilder =
                GraphExpansion.builder().addQuantifier(tQuantifier).addQuantifier(tauQuantifier);
        graphBuilder.addResultColumn(column(tQuantifier, "a", "a"));
        graphBuilder.addResultColumn(column(tauQuantifier, "alpha", "alpha"));
        final SelectExpression expression = graphBuilder.build().buildSelect();

        assertThat(nullOnEmptyCount().evaluate(expression)).isEqualTo(2);
    }

    /**
     * Tests that the select count is unaffected by the null-on-empty count, and counts each select expression once.
     * Query:
     * <pre>{@code
     * SELECT a FROM (SELECT a, b FROM (SELECT a, b FROM T) OR ELSE NULL) OR ELSE NULL
     * }</pre>
     */
    @Test
    void selectCount1() {
        final Quantifier innerQuantifier =
                forEachWithNullOnEmpty(selectWithPredicates(baseT(), ImmutableList.of("a", "b")));
        final Quantifier outerQuantifier =
                forEachWithNullOnEmpty(selectWithPredicates(innerQuantifier, ImmutableList.of("a", "b")));
        final SelectExpression expression = selectWithPredicates(outerQuantifier, ImmutableList.of("a"));

        assertThat(selectCount().evaluate(expression)).isEqualTo(3);
    }
}
