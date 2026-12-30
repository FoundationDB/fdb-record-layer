/*
 * TraversalAutoQATest.java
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
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.SelectExpression;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.RecordConstructorValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for {@link Traversal}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class TraversalAutoQATest {
    @Nonnull
    private static FullUnorderedScanExpression newScan() {
        return new FullUnorderedScanExpression(ImmutableSet.of("T"), Type.Record.fromFields(ImmutableList.of()),
                new AccessHints());
    }

    @Nonnull
    private static SelectExpression selectOver(@Nonnull final Reference... children) {
        final ImmutableList.Builder<Quantifier> quantifiers = ImmutableList.builder();
        final ImmutableList.Builder<Value> values =
                ImmutableList.builder();
        for (final Reference child : children) {
            final Quantifier.ForEach quantifier = Quantifier.forEach(child);
            quantifiers.add(quantifier);
            values.add(quantifier.getFlowedObjectValue());
        }
        return new SelectExpression(RecordConstructorValue.ofUnnamed(values.build()), quantifiers.build(),
                ImmutableList.of());
    }

    @Test
    void removeTopOfDiamondPrunesEverything() {
        // root -> top over (A, B); A over C; B over C; C over a leaf scan. Removing top prunes all but root.
        final FullUnorderedScanExpression scan = newScan();
        final Reference s = Reference.initialOf(scan);
        final Reference c = Reference.initialOf(selectOver(s));
        final Reference a = Reference.initialOf(selectOver(c));
        final Reference b = Reference.initialOf(selectOver(c));
        final SelectExpression top = selectOver(a, b);
        final Reference root = Reference.initialOf(top);
        final Traversal traversal = Traversal.withRoot(root);
        assertThat(traversal.getRefs()).containsExactlyInAnyOrder(root, a, b, c, s);
        assertThat(traversal.getParentRefs(c)).containsExactlyInAnyOrder(a, b);

        traversal.removeExpression(root, top);

        assertThat(traversal.getRefs()).containsExactly(root);
        assertThat(traversal.getLeafReferences()).isEmpty();
        assertThat(traversal.getRefsContaining(scan)).isEmpty();
        root.clearFinalExpressions();
        traversal.verifyIntegrity();
    }

    @Test
    void removeOneOfTwoMembersOverSharedChildKeepsChild() {
        // root has exploratory e1 and final e2, both ranging over X. Removing e1 keeps X with e2 as its only parent.
        final Reference x = Reference.initialOf(newScan());
        final SelectExpression e1 = selectOver(x);
        final SelectExpression e2 = selectOver(x, x);
        final Reference root = Reference.of(PlannerStage.INITIAL, ImmutableList.of(e1), ImmutableList.of(e2));
        final Traversal traversal = Traversal.withRoot(root);

        traversal.removeExpression(root, e1);

        assertThat(traversal.getRefs()).containsExactlyInAnyOrder(root, x);
        assertThat(traversal.getLeafReferences()).containsExactly(x);
        assertThat(traversal.getParentExpressions(x)).containsExactly(e2);
        assertThat(traversal.getParentRefPaths(x)).hasSize(2);
        assertThat(traversal.getRefsContaining(e1)).isEmpty();
        assertThat(traversal.getRefsContaining(e2)).containsExactly(root);
        root.clearExploratoryExpressions();
        traversal.verifyIntegrity();
    }

    @Test
    void pruneUnusedChainOfNewReferences() {
        // Mimics CascadesRuleCall.pruneUnusedNewReferences: a chain of new refs nothing yields is pruned, in any order.
        for (final boolean parentFirst : List.of(false, true)) {
            final Reference x = Reference.initialOf(newScan());
            final Reference root = Reference.initialOf(selectOver(x));
            final Traversal traversal = Traversal.withRoot(root);

            final Reference newRef1 = Reference.initialOf(selectOver(x));
            final Reference newLeaf = Reference.initialOf(newScan());
            final Reference newRef2 = Reference.initialOf(selectOver(newRef1, newLeaf));
            for (final Reference newRef : List.of(newRef1, newLeaf, newRef2)) {
                for (final RelationalExpression expression : newRef.getAllMemberExpressions()) {
                    traversal.addExpression(newRef, expression);
                }
            }
            assertThat(traversal.getRefs()).hasSize(5);
            assertThat(traversal.getLeafReferences()).containsExactlyInAnyOrder(x, newLeaf);

            traversal.pruneUnreferencedRefs(parentFirst
                                            ? ImmutableList.of(newRef2, newLeaf, newRef1)
                                            : ImmutableList.of(newRef1, newLeaf, newRef2));

            assertThat(traversal.getRefs()).containsExactlyInAnyOrder(root, x);
            assertThat(traversal.getLeafReferences()).containsExactly(x);
            assertThat(traversal.getParentRefs(x)).containsExactly(root);
            traversal.verifyIntegrity();
        }
    }

    @Test
    void removeThenReAddExpressionRestoresTraversal() {
        // Removing an expression (pruning its subtree) and adding it back yields a traversal equal to a fresh one.
        final Reference s = Reference.initialOf(newScan());
        final Reference c = Reference.initialOf(selectOver(s));
        final SelectExpression top = selectOver(c, s);
        final Reference root = Reference.initialOf(top);
        final Traversal traversal = Traversal.withRoot(root);

        traversal.removeExpression(root, top);
        assertThat(traversal.getRefs()).containsExactly(root);
        traversal.addExpression(root, top);

        assertThat(traversal.getRefs()).containsExactlyInAnyOrder(root, c, s);
        assertThat(traversal.getLeafReferences()).containsExactly(s);
        assertThat(traversal.getParentRefs(s)).containsExactlyInAnyOrder(root, c);
        traversal.verifyIntegrity();
    }

    @Test
    void removeLeafMemberOfMixedReference() {
        // A reference with a leaf and a non-leaf member stops being a leaf once the leaf member is removed.
        final Reference x = Reference.initialOf(newScan());
        final FullUnorderedScanExpression leaf = newScan();
        final Quantifier.ForEach overX = Quantifier.forEach(x);
        final SelectExpression nonLeaf = new SelectExpression(overX.getFlowedObjectValue(), ImmutableList.of(overX),
                ImmutableList.of());
        final Reference mixed = Reference.of(PlannerStage.INITIAL, ImmutableList.of(leaf), ImmutableList.of(nonLeaf));
        final Reference root = Reference.initialOf(selectOver(mixed));
        final Traversal traversal = Traversal.withRoot(root);
        assertThat(traversal.getLeafReferences()).containsExactlyInAnyOrder(x, mixed);

        traversal.removeExpression(mixed, leaf);

        assertThat(traversal.getLeafReferences()).containsExactly(x);
        assertThat(traversal.getRefs()).containsExactlyInAnyOrder(root, mixed, x);
        mixed.clearExploratoryExpressions();
        traversal.verifyIntegrity();
    }
}
