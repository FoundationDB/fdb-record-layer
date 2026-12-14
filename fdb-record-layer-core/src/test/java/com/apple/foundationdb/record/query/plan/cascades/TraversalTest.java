/*
 * TraversalTest.java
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

package com.apple.foundationdb.record.query.plan.cascades;

import com.apple.foundationdb.record.query.plan.cascades.expressions.FullUnorderedScanExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.SelectExpression;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.RecordConstructorValue;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link Traversal}.
 */
class TraversalTest {
    /**
     * Builds a select that has a quantifier over a reference {@code b}, and another quantifier over a reference
     * {@code a}, which in turn ranges over {@code b} as well. Removes the select from the traversal, and checks that
     * nothing but the reference of the select is left.
     *
     * @param sharedFirst whether the quantifier over {@code b} precedes the one over {@code a} in the select
     */
    private static void removeSelectOverSharedReference(final boolean sharedFirst) {
        final FullUnorderedScanExpression scan = new FullUnorderedScanExpression(
                ImmutableSet.of("T"), Type.Record.fromFields(ImmutableList.of()), new AccessHints());
        final Quantifier.ForEach overScan = Quantifier.forEach(Reference.initialOf(scan));
        final Reference b = overScan.getRangesOver();

        final SelectExpression innerSelect = new SelectExpression(overScan.getFlowedObjectValue(),
                ImmutableList.of(overScan), ImmutableList.of());
        final Quantifier.ForEach overInnerSelect = Quantifier.forEach(Reference.initialOf(innerSelect));
        final Quantifier.ForEach overB = Quantifier.forEach(b);

        final ImmutableList<Quantifier> quantifiers = sharedFirst
                                                      ? ImmutableList.of(overB, overInnerSelect)
                                                      : ImmutableList.of(overInnerSelect, overB);
        final SelectExpression top = new SelectExpression(
                RecordConstructorValue.ofUnnamed(ImmutableList.of(overInnerSelect.getFlowedObjectValue(),
                        overB.getFlowedObjectValue())),
                quantifiers, ImmutableList.of());
        final Reference root = Reference.initialOf(top);
        final Traversal traversal = Traversal.withRoot(root);

        traversal.removeExpression(root, top);

        assertThat(traversal.getRefs()).containsExactly(root);
        assertThat(traversal.getLeafReferences()).isEmpty();
        assertThat(traversal.getRefsContaining(scan)).isEmpty();
        assertThat(traversal.getRefsContaining(innerSelect)).isEmpty();

        // The planner removes an expression from its reference as well, after it has removed it from the traversal.
        root.clearFinalExpressions();
        traversal.verifyIntegrity();
    }

    /**
     * Tests that removing an expression prunes a shared reference that is ranged over by a quantifier of the
     * expression, and also by a descendant of another quantifier of the expression, if the shared reference comes
     * first.
     */
    @Test
    void testRemoveExpressionOverSharedReference1() {
        removeSelectOverSharedReference(true);
    }

    /**
     * Tests that removing an expression prunes a shared reference that is ranged over by a quantifier of the
     * expression, and also by a descendant of another quantifier of the expression, if the shared reference comes
     * last.
     */
    @Test
    void testRemoveExpressionOverSharedReference2() {
        removeSelectOverSharedReference(false);
    }
}
