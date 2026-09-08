/*
 * QueryPredicateTest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2022 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.query.plan.cascades.predicates;

import com.apple.foundationdb.record.Bindings;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.planprotos.PQueryPredicate;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.predicates.simplification.DefaultQueryPredicateRuleSet;
import com.apple.foundationdb.record.query.plan.cascades.predicates.simplification.QueryPredicateWithCnfRuleSet;
import com.apple.foundationdb.record.query.plan.cascades.predicates.simplification.QueryPredicateWithDnfRuleSet;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.ArithmeticValue;
import com.apple.foundationdb.record.query.plan.cascades.values.ConstantObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.cascades.values.simplification.Simplification;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokens;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokensWithPrecedence;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.query.plan.cascades.predicates.NotPredicate.not;
import static com.apple.foundationdb.record.query.plan.cascades.values.ValueTestHelpers.field;
import static com.apple.foundationdb.record.query.plan.cascades.values.ValueTestHelpers.rcv;
import static com.apple.foundationdb.record.query.plan.cascades.values.ValueTestHelpers.rcv2;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the {@link QueryPredicate} implementations.
 */
@SuppressWarnings("SimplifiableAssertion")
public class QueryPredicateTest {
    private Boolean evaluate(@Nonnull QueryPredicate predicate) {
        return evaluate(predicate, Bindings.EMPTY_BINDINGS);
    }

    private Boolean evaluate(@Nonnull QueryPredicate predicate, @Nonnull Bindings bindings) {
        return predicate.eval(null, EvaluationContext.forBindings(bindings));
    }

    private QueryPredicate and(@Nonnull QueryPredicate... predicates) {
        return AndPredicate.and(ImmutableList.copyOf(predicates));
    }

    private QueryPredicate or(@Nonnull QueryPredicate... predicates) {
        return OrPredicate.or(ImmutableList.copyOf(predicates));
    }

    private abstract static class TestPredicate extends AbstractQueryPredicate implements LeafQueryPredicate {
        public TestPredicate() {
            super(false);
        }

        @Override
        public int planHash(@Nonnull final PlanHashMode mode) {
            return 0;
        }

        @Override
        public boolean equals(final Object other) {
            return semanticEquals(other, AliasMap.emptyMap());
        }

        @Override
        public boolean semanticEquals(@Nullable final Object other, @Nonnull final AliasMap aliasMap) {
            return this == other;
        }

        @Override
        public int hashCode() {
            return semanticHashCode();
        }

        @Override
        public int computeSemanticHashCode() {
            return LeafQueryPredicate.super.computeSemanticHashCode();
        }

        @Override
        public int hashCodeWithoutChildren() {
            return 31;
        }
    }

    private static final QueryPredicate TRUE = new TestPredicate() {
        @Override
        public <M extends Message> Boolean eval(@Nullable FDBRecordStoreBase<M> store, @Nonnull EvaluationContext context) {
            return Boolean.TRUE;
        }

        @Nonnull
        @Override
        public Message toProto(@Nonnull final PlanSerializationContext serializationContext) {
            throw new RecordCoreException("unsupported");
        }

        @Nonnull
        @Override
        public PQueryPredicate toQueryPredicateProto(@Nonnull final PlanSerializationContext serializationContext) {
            throw new RecordCoreException("unsupported");
        }

        @Nonnull
        @Override
        public ExplainTokensWithPrecedence explain(@Nonnull final Iterable<Supplier<ExplainTokensWithPrecedence>> explainSuppliers) {
            return ExplainTokensWithPrecedence.of(new ExplainTokens());
        }
    };

    private static final QueryPredicate FALSE = new TestPredicate() {
        @Override
        public <M extends Message> Boolean eval(@Nullable FDBRecordStoreBase<M> store, @Nonnull EvaluationContext context) {
            return Boolean.FALSE;
        }

        @Nonnull
        @Override
        public Message toProto(@Nonnull final PlanSerializationContext serializationContext) {
            throw new RecordCoreException("unsupported");
        }

        @Nonnull
        @Override
        public PQueryPredicate toQueryPredicateProto(@Nonnull final PlanSerializationContext serializationContext) {
            throw new RecordCoreException("unsupported");
        }

        @Nonnull
        @Override
        public ExplainTokensWithPrecedence explain(@Nonnull final Iterable<Supplier<ExplainTokensWithPrecedence>> explainSuppliers) {
            return ExplainTokensWithPrecedence.of(new ExplainTokens());
        }
    };

    private static final QueryPredicate NULL = new TestPredicate() {
        @Nullable
        @Override
        public <M extends Message> Boolean eval(@Nullable FDBRecordStoreBase<M> store, @Nonnull EvaluationContext context) {
            return null;
        }

        @Nonnull
        @Override
        public Message toProto(@Nonnull final PlanSerializationContext serializationContext) {
            throw new RecordCoreException("unsupported");
        }

        @Nonnull
        @Override
        public PQueryPredicate toQueryPredicateProto(@Nonnull final PlanSerializationContext serializationContext) {
            throw new RecordCoreException("unsupported");
        }

        @Nonnull
        @Override
        public ExplainTokensWithPrecedence explain(@Nonnull final Iterable<Supplier<ExplainTokensWithPrecedence>> explainSuppliers) {
            return ExplainTokensWithPrecedence.of(new ExplainTokens());
        }
    };

    @Test
    public void testAnd() {
        assertNull(evaluate(and(TRUE, NULL)));
        // Use equals here, because assertTrue/False would throw nullPointerException if and() returns null
        assertEquals(true, evaluate(and(TRUE, TRUE)));
        assertEquals(false, evaluate(and(TRUE, FALSE)));
        assertEquals(false, evaluate(and(NULL, FALSE)));
        assertNull(evaluate(and(NULL, TRUE)));
    }

    @Test
    public void testOr() {
        assertNull(evaluate(or(FALSE, NULL)));
        // Use equals here, because assertTrue/False would throw nullPointerException if or() returns null
        assertEquals(true, evaluate(or(FALSE, TRUE)));
        assertEquals(true, evaluate(or(TRUE, FALSE)));
        assertEquals(false, evaluate(or(FALSE, FALSE)));
        assertEquals(true, evaluate(or(NULL, TRUE)));
    }

    @Test
    public void testOrEquivalence() {
        final var rcv = rcv();

        final var a = field(rcv, "a");
        final var b = field(rcv, "b");
        final var c = field(rcv, "c");

        final var p1 = new ValuePredicate(a, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Hello"));
        final var p2 = new ValuePredicate(b, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "World"));
        final var p3 = new ValuePredicate(c, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Castro"));

        assertTrue(OrPredicate.or(p1, p2, p3).hashCode() == OrPredicate.or(p3, p2, p1).hashCode());
        assertTrue(OrPredicate.or(p1, p2, p3).equals(OrPredicate.or(p3, p2, p1)));

        assertTrue(OrPredicate.or(p1, p1, p2, p3).hashCode() == OrPredicate.or(p3, p3, p3, p2, p1).hashCode());
        assertTrue(OrPredicate.or(p1, p1, p2, p3).equals(OrPredicate.or(p3, p3, p3, p2, p1)));
        assertTrue(OrPredicate.or(p1, p3, p2).hashCode() == OrPredicate.or(p1, p2, p3).hashCode());
        assertTrue(OrPredicate.or(p1, p3, p2).equals(OrPredicate.or(p1, p2, p3)));
        assertTrue(OrPredicate.or(p3, p1, p2).hashCode() == OrPredicate.or(p2, p3, p1).hashCode());
        assertTrue(OrPredicate.or(p3, p1, p2).equals(OrPredicate.or(p2, p3, p1)));

        assertFalse(OrPredicate.or(p1, p2).equals(OrPredicate.or(p2, p3, p1)));
        assertFalse(OrPredicate.or(p1, p2, p3).equals(OrPredicate.or(p2, p2)));
    }

    @Test
    public void testAndEquivalence() {
        final var rcv = rcv();

        final var a = field(rcv, "a");
        final var b = field(rcv, "b");
        final var c = field(rcv, "c");

        final var p1 = new ValuePredicate(a, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Hello"));
        final var p2 = new ValuePredicate(b, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "World"));
        final var p3 = new ValuePredicate(c, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Castro"));

        assertTrue(AndPredicate.and(p1, p2, p3).hashCode() == AndPredicate.and(p3, p2, p1).hashCode());
        assertTrue(AndPredicate.and(p1, p2, p3).equals(AndPredicate.and(p3, p2, p1)));
        assertTrue(AndPredicate.and(p1, p1, p2, p3).hashCode() == AndPredicate.and(p3, p3, p3, p2, p1).hashCode());
        assertTrue(AndPredicate.and(p1, p1, p2, p3).equals(AndPredicate.and(p3, p3, p3, p2, p1)));
        assertTrue(AndPredicate.and(p1, p3, p2).hashCode() == AndPredicate.and(p1, p2, p3).hashCode());
        assertTrue(AndPredicate.and(p1, p3, p2).equals(AndPredicate.and(p1, p2, p3)));
        assertTrue(AndPredicate.and(p3, p1, p2).hashCode() == AndPredicate.and(p2, p3, p1).hashCode());
        assertTrue(AndPredicate.and(p3, p1, p2).equals(AndPredicate.and(p2, p3, p1)));

        assertFalse(AndPredicate.and(p1, p2).equals(AndPredicate.and(p2, p3, p1)));
        assertFalse(AndPredicate.and(p1, p2, p3).equals(AndPredicate.and(p2, p2)));
    }

    @Test
    public void testAndOrEquivalence() {
        final var rcv = rcv();

        final var a = field(rcv, "a");
        final var b = field(rcv, "b");
        final var c = field(rcv, "c");

        final var p1 = new ValuePredicate(a, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Hello"));
        final var p2 = new ValuePredicate(b, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "World"));
        final var p3 = new ValuePredicate(c, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Castro"));

        assertTrue(AndPredicate.and(p1, OrPredicate.or(p2, p3)).equals(AndPredicate.and(OrPredicate.or(p3, p2), p1)));
        assertTrue(AndPredicate.and(p1, OrPredicate.or(p2, p3, p3), p1).equals(AndPredicate.and(OrPredicate.or(p3, p2), p1)));

        assertFalse(AndPredicate.and(p1, OrPredicate.or(p2, p3)).equals(AndPredicate.and(OrPredicate.or(p3, p2, p1), p1)));
    }

    @Test
    public void testQueryPredicateIdentityLawOptimization() {
        final var rcv = rcv();
        final var a = field(rcv, "a");
        final var p1 = new ValuePredicate(a, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Hello"));
        final var p2 = new ConstantPredicate(false);

        final var predicate = OrPredicate.or(p1, p2);

        final var result = Simplification.optimize(predicate,
                EvaluationContext.empty(),
                AliasMap.emptyMap(),
                ImmutableSet.of(),
                DefaultQueryPredicateRuleSet.ofSimplificationRules());

        assertTrue(result.get().equals(p1));
    }

    @Test
    public void testQueryPredicateNotPushDownOptimization() {
        final var rcv = rcv();
        final var a = field(rcv, "a");
        final var b = field(rcv, "b");
        final var p1 = new ValuePredicate(a, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Hello"));
        final var p2 = new ValuePredicate(b, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "World"));

        final var predicate = not(OrPredicate.or(p1, p2));

        final var result = Simplification.optimize(predicate,
                EvaluationContext.empty(),
                AliasMap.emptyMap(),
                ImmutableSet.of(),
                DefaultQueryPredicateRuleSet.ofSimplificationRules());

        final var notP1 = new ValuePredicate(a, new Comparisons.SimpleComparison(Comparisons.Type.NOT_EQUALS, "Hello"));
        final var notP2 = new ValuePredicate(b, new Comparisons.SimpleComparison(Comparisons.Type.NOT_EQUALS, "World"));
        assertTrue(result.get().equals(AndPredicate.and(notP1, notP2)));
    }

    @Test
    void cnfDnfRoundTrip() {
        final var rcv = rcv();
        final var qov = QuantifiedObjectValue.of(Quantifier.current(), rcv.getResultType());
        final var a = field(qov, "a");
        final var b = field(qov, "b");
        final var c = field(qov, "c");

        final var p1 = new ValuePredicate(a, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Hello"));
        final var p2 = new ValuePredicate(b, new Comparisons.SimpleComparison(Comparisons.Type.LESS_THAN_OR_EQUALS, "World"));
        final var p22 = new ValuePredicate(b, new Comparisons.SimpleComparison(Comparisons.Type.GREATER_THAN_OR_EQUALS, "World2"));
        final var p3 = new ValuePredicate(c, new Comparisons.SimpleComparison(Comparisons.Type.LESS_THAN_OR_EQUALS, "Something"));
        final var p32 = new ValuePredicate(b, new Comparisons.SimpleComparison(Comparisons.Type.GREATER_THAN_OR_EQUALS, "Something2"));

        final var predicate = OrPredicate.or(p1, AndPredicate.and(p2, p22), AndPredicate.and(p3, p32));

        final var constrainedCnfPredicate =
                Simplification.optimize(predicate, EvaluationContext.empty(), AliasMap.emptyMap(), ImmutableSet.of(),
                        QueryPredicateWithCnfRuleSet.ofSimplificationRules());
        final var constrainedDnfPredicate =
                Simplification.optimize(constrainedCnfPredicate.get(), EvaluationContext.empty(), AliasMap.emptyMap(),
                        ImmutableSet.of(),
                        QueryPredicateWithDnfRuleSet.ofSimplificationRules());
        assertTrue(constrainedDnfPredicate.get().equals(predicate));
    }

    @Test
    void simplifyPredicateTestRemovalRedundantSubPredicates() {
        final var rcv = rcv2();
        final var qov = QuantifiedObjectValue.of(Quantifier.current(), rcv.getResultType());
        final var name = field(qov, "name");
        final var rest_no = field(qov, "rest_no");
        // (c1 + c2 > rest_no AND c1 + c2 > rest_no) OR name = 'foo'
        final var c1 = ConstantObjectValue.of( Quantifier.constant(), "1", Type.primitiveType(Type.TypeCode.INT));
        final var c2 = ConstantObjectValue.of( Quantifier.constant(), "2", Type.primitiveType(Type.TypeCode.INT));
        final var restnoGtC1PlusC2 = new ValuePredicate(rest_no, new Comparisons.ValueComparison(Comparisons.Type.GREATER_THAN,
                (Value)new ArithmeticValue.AddFn().encapsulate(CallSiteArguments.ofPositional(c1, c2))));
        final var nameEqFoo = new ValuePredicate(name, new Comparisons.ValueComparison(Comparisons.Type.EQUALS, LiteralValue.ofScalar("foo")));
        final var predicate = or(and(restnoGtC1PlusC2, restnoGtC1PlusC2), nameEqFoo);
        final var expectedSimplifiedPredicate = or(restnoGtC1PlusC2, nameEqFoo);
        final var simplifiedPredicate =
                Simplification.optimize(predicate, EvaluationContext.empty(), AliasMap.emptyMap(), ImmutableSet.of(),
                        QueryPredicateWithDnfRuleSet.ofSimplificationRules()).get();
        assertEquals(expectedSimplifiedPredicate, simplifiedPredicate);
    }

    @Test
    void simplifyPredicateTestRemovalRedundantDeepSubPredicates() {
        final var rcv = rcv2();
        final var qov = QuantifiedObjectValue.of(Quantifier.current(), rcv.getResultType());
        final var name = field(qov, "name");
        final var rest_no = field(qov, "rest_no");

        // c1 < rest_no AND ((c1 + c2 < rest_no AND c1 + c2 < rest_no) OR name = 'foo') AND c2 < rest_no
        final var c1 = ConstantObjectValue.of(Quantifier.constant(), "1", Type.primitiveType(Type.TypeCode.INT));
        final var c2 = ConstantObjectValue.of(Quantifier.constant(), "2", Type.primitiveType(Type.TypeCode.INT));
        final var restnoGtC1PlusC2 = new ValuePredicate(rest_no, new Comparisons.ValueComparison(Comparisons.Type.GREATER_THAN,
                (Value)new ArithmeticValue.AddFn().encapsulate(CallSiteArguments.ofPositional(c1, c2))));
        final var nameEqFoo = new ValuePredicate(name, new Comparisons.ValueComparison(Comparisons.Type.EQUALS, LiteralValue.ofScalar("foo")));
        final var restnoGtC1 = new ValuePredicate(rest_no, new Comparisons.ValueComparison(Comparisons.Type.GREATER_THAN, c1));
        final var restnoGtC2 = new ValuePredicate(rest_no, new Comparisons.ValueComparison(Comparisons.Type.GREATER_THAN, c2));

        final var predicate = and(restnoGtC1, or(and(restnoGtC1PlusC2, restnoGtC1PlusC2), nameEqFoo), restnoGtC2);
        final var expectedSimplifiedPredicate = or(and(restnoGtC1, restnoGtC1PlusC2, restnoGtC2), and(restnoGtC1, nameEqFoo, restnoGtC2));

        final var simplifiedPredicate =
                Simplification.optimize(predicate, EvaluationContext.empty(), AliasMap.emptyMap(), ImmutableSet.of(),
                        QueryPredicateWithDnfRuleSet.ofSimplificationRules()).get();
        assertEquals(expectedSimplifiedPredicate, simplifiedPredicate);
    }

    /**
     * Tests that {@link AndPredicate#and} retains placeholders.
     *
     * <p>A {@link Placeholder} with no range constraints reports {@code isTautology() == true} because it accepts every
     * value. The tautology filter in {@code and()} must not drop such placeholders, as they are necessary for correct
     * index matching.
     */
    @Test
    void andRetainsPlaceholders() {
        final var alias = CorrelationIdentifier.of("p0");
        final var value = LiteralValue.ofScalar(42);
        final Placeholder placeholder = Placeholder.newInstanceWithoutRanges(value, alias);

        // Sanity-check that the placeholder indeed claims to be a tautology.
        assertTrue(placeholder.isTautology());

        // A conjunction of only an unconstrained placeholder is simplified to just that (not collapsed to TRUE).
        final QueryPredicate pred1 = AndPredicate.and(List.of(placeholder));
        assertSame(placeholder, pred1);

        // Mixing a placeholder with a real predicate. The resulting `AndPredicate` must contain the placeholder.
        final var pred2 = new ValuePredicate(value, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, 42));
        final QueryPredicate pred3 = AndPredicate.and(List.of(placeholder, pred2));
        assertTrue(pred3 instanceof AndPredicate);
        assertTrue(((AndPredicate)pred3).getChildren().contains(placeholder));
    }

    /**
     * Tests that {@code NotOverComparisonRule} pushes a {@code NOT} into an {@code EQUALS} or {@code NOT_EQUALS}
     * comparison.
     */
    @Test
    void simplifyPredicateTestNotOverEqualityComparison() {
        final var rcv = rcv2();
        final var qov = QuantifiedObjectValue.of(Quantifier.current(), rcv.getResultType());
        final var name = field(qov, "name");
        final var nameEquals = new ValuePredicate(name, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "Hello"));
        final var nameNotEquals = new ValuePredicate(name, new Comparisons.SimpleComparison(Comparisons.Type.NOT_EQUALS, "Hello"));

        assertEquals(nameEquals,
                Simplification.optimize(not(nameNotEquals), EvaluationContext.empty(), AliasMap.emptyMap(),
                        ImmutableSet.of(), DefaultQueryPredicateRuleSet.ofSimplificationRules()).get());
        assertEquals(nameNotEquals,
                Simplification.optimize(not(nameEquals), EvaluationContext.empty(), AliasMap.emptyMap(),
                        ImmutableSet.of(), DefaultQueryPredicateRuleSet.ofSimplificationRules()).get());
    }

    /**
     * Tests that {@code NotOverComparisonRule} pushes a {@code NOT} into an {@code IS DISTINCT FROM} or
     * {@code IS NOT DISTINCT FROM} comparison.
     */
    @Test
    void simplifyPredicateTestNotOverDistinctnessComparison() {
        final var rcv = rcv2();
        final var qov = QuantifiedObjectValue.of(Quantifier.current(), rcv.getResultType());
        final var name = field(qov, "name");
        final var nameDistinct = new ValuePredicate(name, new Comparisons.SimpleComparison(Comparisons.Type.IS_DISTINCT_FROM, "Hello"));
        final var nameNotDistinct = new ValuePredicate(name, new Comparisons.SimpleComparison(Comparisons.Type.NOT_DISTINCT_FROM, "Hello"));

        assertEquals(nameNotDistinct,
                Simplification.optimize(not(nameDistinct), EvaluationContext.empty(), AliasMap.emptyMap(),
                        ImmutableSet.of(), DefaultQueryPredicateRuleSet.ofSimplificationRules()).get());
        assertEquals(nameDistinct,
                Simplification.optimize(not(nameNotDistinct), EvaluationContext.empty(), AliasMap.emptyMap(),
                        ImmutableSet.of(), DefaultQueryPredicateRuleSet.ofSimplificationRules()).get());
    }

    /**
     * Tests that {@code NotOverComparisonRule} pushes a {@code NOT} into a unary null comparison.
     */
    @Test
    void simplifyPredicateTestNotOverNullComparison() {
        final var rcv = rcv2();
        final var qov = QuantifiedObjectValue.of(Quantifier.current(), rcv.getResultType());
        final var name = field(qov, "name");
        final var nameIsNull = new ValuePredicate(name, new Comparisons.NullComparison(Comparisons.Type.IS_NULL));
        final var nameIsNotNull = new ValuePredicate(name, new Comparisons.NullComparison(Comparisons.Type.NOT_NULL));

        assertEquals(nameIsNull,
                Simplification.optimize(not(nameIsNotNull), EvaluationContext.empty(), AliasMap.emptyMap(),
                        ImmutableSet.of(), DefaultQueryPredicateRuleSet.ofSimplificationRules()).get());
        assertEquals(nameIsNotNull,
                Simplification.optimize(not(nameIsNull), EvaluationContext.empty(), AliasMap.emptyMap(),
                        ImmutableSet.of(), DefaultQueryPredicateRuleSet.ofSimplificationRules()).get());
    }

    /**
     * Tests that {@link AndPredicate#allConjuncts} flattens nested conjunctions, in contrast to
     * {@link AndPredicate#conjuncts}, which only splits the top level.
     */
    @Test
    void allConjunctsFlattensNestedConjunctions() {
        final var rcv = rcv2();
        final var qov = QuantifiedObjectValue.of(Quantifier.current(), rcv.getResultType());
        final var name = field(qov, "name");
        final var restNo = field(qov, "rest_no");
        final var p1 = new ValuePredicate(name, new Comparisons.NullComparison(Comparisons.Type.NOT_NULL));
        final var p2 = new ValuePredicate(restNo, new Comparisons.NullComparison(Comparisons.Type.NOT_NULL));
        final var p3 = new ValuePredicate(name, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "foo"));

        // A predicate that is not a conjunction is its own only conjunct.
        assertEquals(List.of(p1), AndPredicate.allConjuncts(p1).collect(Collectors.toList()));

        // A nested conjunction is flattened, and no `AndPredicate` is returned.
        final QueryPredicate nested = and(p1, and(p2, p3));
        assertTrue(nested instanceof AndPredicate);
        assertTrue(((AndPredicate)nested).getChildren().stream().anyMatch(AndPredicate.class::isInstance));
        assertEquals(List.of(p1, p2, p3), AndPredicate.allConjuncts(nested).collect(Collectors.toList()));

        // `conjuncts()` in contrast only splits the top level.
        assertEquals(2, AndPredicate.conjuncts(nested).size());
    }
}
