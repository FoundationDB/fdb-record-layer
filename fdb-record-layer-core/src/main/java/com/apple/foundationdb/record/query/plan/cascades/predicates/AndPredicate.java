/*
 * AndPredicate.java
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

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ObjectPlanHash;
import com.apple.foundationdb.record.PlanDeserializer;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.planprotos.PAndPredicate;
import com.apple.foundationdb.record.planprotos.PQueryPredicate;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.cascades.ComparisonRange;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokens;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokensWithPrecedence;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokensWithPrecedence.Precedence;
import com.apple.foundationdb.record.query.plan.cascades.LinkedIdentitySet;
import com.apple.foundationdb.record.query.plan.cascades.PartialMatch;
import com.apple.foundationdb.record.query.plan.cascades.PredicateMultiMap.PredicateCompensationFunction;
import com.apple.foundationdb.record.query.plan.cascades.values.translation.PullUp;
import com.google.auto.service.AutoService;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Streams;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * A {@link QueryPredicate} that is satisfied when all of its child components are.
 *
 * <p>For tri-valued logic:
 * <ul>
 * <li>If all children are {@code true}, then {@code true}.</li>
 * <li>If any child is {@code false}, then {@code false}.</li>
 * <li>Else {@code null}.</li>
 * </ul>
 */
public final class AndPredicate extends AndOrPredicate {
    private static final ObjectPlanHash BASE_HASH = new ObjectPlanHash("And-Predicate");

    private AndPredicate(@Nonnull final PlanSerializationContext serializationContext,
                         @Nonnull final PAndPredicate andPredicateProto) {
        super(serializationContext, Objects.requireNonNull(andPredicateProto.getSuper()));
    }

    private AndPredicate(@Nonnull final List<? extends QueryPredicate> children, final boolean isAtomic) {
        super(children, isAtomic);
    }

    @Nullable
    @Override
    public <M extends Message> Boolean eval(@Nullable FDBRecordStoreBase<M> store, @Nonnull EvaluationContext context) {
        Boolean defaultValue = Boolean.TRUE;
        for (QueryPredicate child : getChildren()) {
            final Boolean val = child.eval(store, context);
            if (val == null) {
                defaultValue = null;
            } else if (!val) {
                return false;
            }
        }
        return defaultValue;
    }

    @Nonnull
    @Override
    public ExplainTokensWithPrecedence explain(@Nonnull final Iterable<Supplier<ExplainTokensWithPrecedence>> explainSuppliers) {
        return ExplainTokensWithPrecedence.of(Precedence.AND,
                new ExplainTokens().addSequence(() -> new ExplainTokens().addWhitespace().addKeyword("AND").addLinebreakOrWhitespace(),
                        () -> Streams.stream(explainSuppliers).map(Supplier::get)
                                .map(Precedence.AND::parenthesizeChild).iterator()));
    }

    @Override
    public int hashCodeWithoutChildren() {
        return Objects.hash(BASE_HASH.planHash(PlanHashable.CURRENT_FOR_CONTINUATION), super.hashCodeWithoutChildren());
    }

    @Override
    public int planHash(@Nonnull final PlanHashMode mode) {
        switch (mode.getKind()) {
            case LEGACY:
            case FOR_CONTINUATION:
                List<PlanHashable> hashables = new ArrayList<>(getChildren().size() + 1);
                hashables.add(BASE_HASH);
                hashables.addAll(getChildren());
                return PlanHashable.planHashUnordered(mode, hashables);
            default:
                throw new UnsupportedOperationException("Hash kind " + mode.getKind() + " is not supported");
        }
    }

    @Nonnull
    @Override
    public AndPredicate withChildren(final Iterable<? extends QueryPredicate> newChildren) {
        return new AndPredicate(ImmutableList.copyOf(newChildren), isAtomic());
    }

    @Nonnull
    @Override
    public PredicateCompensationFunction computeCompensationFunction(@Nonnull final PartialMatch partialMatch,
                                                                     @Nonnull final QueryPredicate originalQueryPredicate,
                                                                     @Nonnull final Map<CorrelationIdentifier, ComparisonRange> boundParameterPrefixMap,
                                                                     @Nonnull final List<PredicateCompensationFunction> childrenCompensationFunctions,
                                                                     @Nonnull final PullUp pullUp) {
        boolean isNeeded = false;
        for (final var childPredicateCompensationFunction : childrenCompensationFunctions) {
            isNeeded |= childPredicateCompensationFunction.isNeeded();
            if (childPredicateCompensationFunction.isImpossible()) {
                return PredicateCompensationFunction.impossibleCompensation();
            }
        }

        if (!isNeeded) {
            return PredicateCompensationFunction.noCompensationNeeded();
        }

        return PredicateCompensationFunction.ofChildrenCompensationFunctions(childrenCompensationFunctions,
                (functions, baseAlias) ->
                        functions.stream()
                                .filter(PredicateCompensationFunction::isNeeded)
                                .flatMap(predicateCompensationFunction ->
                                        predicateCompensationFunction.applyCompensationForPredicate(baseAlias).stream())
                                .collect(LinkedIdentitySet.toLinkedIdentitySet()));
    }

    @Nonnull
    @Override
    public AndPredicate withAtomicity(final boolean isAtomic) {
        return new AndPredicate(ImmutableList.copyOf(getChildren()), isAtomic);
    }

    @Nonnull
    @Override
    public PAndPredicate toProto(@Nonnull final PlanSerializationContext serializationContext) {
        return PAndPredicate.newBuilder().setSuper(toAndOrPredicateProto(serializationContext)).build();
    }

    @Nonnull
    @Override
    public PQueryPredicate toQueryPredicateProto(@Nonnull final PlanSerializationContext serializationContext) {
        return PQueryPredicate.newBuilder().setAndPredicate(toProto(serializationContext)).build();
    }

    @Nonnull
    public static AndPredicate fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                         @Nonnull final PAndPredicate andPredicateProto) {
        return new AndPredicate(serializationContext, andPredicateProto);
    }

    public static QueryPredicate and(@Nonnull QueryPredicate first, @Nonnull QueryPredicate second,
                                     @Nonnull QueryPredicate... operands) {
        return and(toList(first, second, operands), false);
    }

    @Nonnull
    public static QueryPredicate and(@Nonnull final Collection<? extends QueryPredicate> conjuncts) {
        return and(conjuncts, false);
    }

    @Nonnull
    public static QueryPredicate and(@Nonnull final Collection<? extends QueryPredicate> conjuncts, final boolean isAtomic) {
        // Keep only conjuncts that aren’t tautologies; except for placeholders (where tautology means "no range
        // constraint"). All placeholders must be retained for the index-matching machinery to work correctly.
        final var filteredConjuncts =
                conjuncts.stream()
                        .filter(queryPredicate -> (queryPredicate instanceof Placeholder) || !queryPredicate.isTautology())
                        .collect(ImmutableList.toImmutableList());

        if (filteredConjuncts.isEmpty()) {
            return ConstantPredicate.TRUE;
        }

        if (filteredConjuncts.size() == 1) {
            return Iterables.getOnlyElement(filteredConjuncts);
        }

        return new AndPredicate(filteredConjuncts, isAtomic);
    }

    @Nonnull
    public static List<? extends QueryPredicate> conjuncts(@Nonnull final QueryPredicate queryPredicate) {
        if (queryPredicate.isTautology()) {
            return ImmutableList.of();
        }

        if (queryPredicate instanceof AndPredicate) {
            return ((AndPredicate)queryPredicate).getChildren();
        }

        return ImmutableList.of(queryPredicate);
    }

    /**
     * Returns all conjuncts of the given predicate, descending through nested conjunctions. A predicate that is not
     * a conjunction at all is returned as a single element.
     *
     * <p>In contrast to {@link #conjuncts}, which splits the top level only, this method flattens the entire
     * conjunction and therefore never returns an {@link AndPredicate}. It also does not treat a tautology specially;
     * the decomposition is purely structural.
     *
     * @param queryPredicate the predicate to decompose
     * @return the conjuncts of {@code queryPredicate}, none of which is an {@link AndPredicate}
     */
    @Nonnull
    public static Stream<? extends QueryPredicate> allConjuncts(@Nonnull final QueryPredicate queryPredicate) {
        return Streams.stream(queryPredicate.preOrderIterable(AndPredicate.class::isInstance))
                .filter(predicate -> !(predicate instanceof AndPredicate));
    }

    /**
     * Deserializer.
     */
    @AutoService(PlanDeserializer.class)
    public static class Deserializer implements PlanDeserializer<PAndPredicate, AndPredicate> {
        @Nonnull
        @Override
        public Class<PAndPredicate> getProtoMessageClass() {
            return PAndPredicate.class;
        }

        @Nonnull
        @Override
        public AndPredicate fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                      @Nonnull final PAndPredicate andPredicateProto) {
            return AndPredicate.fromProto(serializationContext, andPredicateProto);
        }
    }
}
