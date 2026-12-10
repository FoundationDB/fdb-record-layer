/*
 * JoinedRecordPlanner.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2018 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.query.plan.synthetic;

import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.metadata.JoinedRecordType;
import com.apple.foundationdb.record.metadata.expressions.FieldKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.InvertibleFunctionKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.metadata.expressions.NestingKeyExpression;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.expressions.FieldWithComparison;
import com.apple.foundationdb.record.query.expressions.NestedField;
import com.apple.foundationdb.record.query.expressions.OneOfThemWithComparison;
import com.apple.foundationdb.record.query.expressions.OneOfThemWithComponent;
import com.apple.foundationdb.record.query.expressions.Query;
import com.apple.foundationdb.record.query.expressions.QueryComponent;
import com.apple.foundationdb.record.query.plan.RecordQueryPlanner;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A planner for {@link JoinedRecordPlan}.
 *
 * <p>Anticipates, in a very rough way, some of the things that join plan generation will do in the regular {@link RecordQueryPlanner}.
 *
 * <p>Since joined record types are synthesized from both sides of the join, depending on what record has been modified,
 * there really need to be indexes in both directions, which means that join ordering isn't as much of an issue.
 *
 */
class JoinedRecordPlanner {
    @Nonnull
    private final JoinedRecordType joinedRecordType;
    @Nonnull
    private final RecordQueryPlanner queryPlanner;
    @Nonnull
    private final List<PendingType> pendingTypes;
    @Nonnull
    private final Set<PendingJoin> pendingJoins;
    @Nonnull
    private final List<JoinedRecordPlan.JoinedType> joinedTypes;
    @Nonnull
    private final List<ConstituentLookupPlan> lookups;

    private int bindingCounter;

    record BoundConditions(@Nonnull KeyExpression expression, @Nonnull Comparisons.Comparison comparison) {
        @Nonnull
        QueryComponent toQueryComponent() {
            return buildCondition(expression, comparison);
        }
    }

    static class PendingType {
        protected final JoinedRecordType.JoinConstituent joinConstituent;
        protected final List<PendingJoin> pendingJoins;

        PendingType(JoinedRecordType.JoinConstituent joinConstituent) {
            this.joinConstituent = joinConstituent;

            pendingJoins = new ArrayList<>();
        }

        public boolean allJoinsBound() {
            return pendingJoins.stream().allMatch(this::isJoinBound);
        }

        public long countJoinsBound() {
            return pendingJoins.stream().filter(this::isJoinBound).count();
        }

        @SuppressWarnings("PMD.CompareObjectsWithEquals")
        public boolean isJoinBound(@Nonnull PendingJoin pendingJoin) {
            if (pendingJoin.pendingLeft == this) {
                return pendingJoin.rightBound;
            } else if (pendingJoin.pendingRight == this) {
                return pendingJoin.leftBound;
            } else {
                throw notFoundEitherSide();
            }
        }
    }

    static RecordCoreException notFoundEitherSide() {
        return new RecordCoreException("did not find pending join on either side");
    }

    static class PendingJoin {
        protected final JoinedRecordType.Join join;
        protected final PendingType pendingLeft;
        protected final PendingType pendingRight;
        protected final String bindingName;
        protected boolean singleton;
        protected boolean leftBound;
        protected boolean rightBound;

        PendingJoin(JoinedRecordType.Join join, PendingType pendingLeft, PendingType pendingRight, String bindingName) {
            this.join = join;
            this.pendingLeft = pendingLeft;
            this.pendingRight = pendingRight;
            this.bindingName = bindingName;
        }
    }

    JoinedRecordPlanner(@Nonnull JoinedRecordType joinedRecordType, @Nonnull RecordQueryPlanner queryPlanner) {
        this.joinedRecordType = joinedRecordType;
        this.queryPlanner = queryPlanner;

        this.pendingTypes = joinedRecordType.getConstituents().stream().map(this::createPendingType).collect(Collectors.toCollection(ArrayList::new));
        this.pendingJoins = joinedRecordType.getJoins().stream().map(this::createPendingJoin).collect(Collectors.toCollection(HashSet::new));

        joinedTypes = new ArrayList<>(pendingTypes.size());
        lookups = new ArrayList<>(pendingTypes.size() - 1);
    }

    @Nonnull
    private PendingType createPendingType(@Nonnull JoinedRecordType.JoinConstituent joinConstituent) {
        return new PendingType(joinConstituent);
    }

    @Nonnull
    private PendingJoin createPendingJoin(@Nonnull JoinedRecordType.Join join) {
        final PendingType pendingLeft = findPendingType(join.getLeft());
        final PendingType pendingRight = findPendingType(join.getRight());
        final PendingJoin pendingJoin = new PendingJoin(join, pendingLeft, pendingRight, "_j" + (++bindingCounter));
        pendingLeft.pendingJoins.add(pendingJoin);
        pendingRight.pendingJoins.add(pendingJoin);
        return pendingJoin;
    }

    @Nonnull
    private PendingType findPendingType(@Nonnull JoinedRecordType.JoinConstituent joinConstituent) {
        // Only works before removing from pending, so during construction and first thing in plan.
        return pendingTypes.get(joinedRecordType.getConstituents().indexOf(joinConstituent));
    }

    @Nonnull
    public JoinedRecordPlan plan(@Nonnull JoinedRecordType.JoinConstituent joinConstituent) {
        PendingType pendingType = findPendingType(joinConstituent);
        bindAndRemove(pendingType);
        while (!pendingTypes.isEmpty()) {
            if (pendingTypes.size() == 1) {
                pendingType = pendingTypes.get(0);
            } else {
                pendingType = pendingTypes.stream().filter(PendingType::allJoinsBound).findFirst()
                        .orElseGet(() -> pendingTypes.stream().max(Comparator.comparing(PendingType::countJoinsBound))
                                .orElseThrow(() -> new RecordCoreException("did not find any pending types")));
            }
            lookups.add(new SyntheticLookupPlanner(queryPlanner).plan(pendingType.joinConstituent.getRecordType(), boundConditions(pendingType)));
            bindAndRemove(pendingType);
        }
        if (!pendingJoins.isEmpty()) {
            // pendingJoins are removed by buildQuery as both sides become bound, so the plan must be incomplete.
            throw new RecordCoreException("did not perform all joins");
        }
        return new JoinedRecordPlan(joinedRecordType, joinedTypes, lookups);
    }

    /**
     * Given the {@link PendingType} to be bounded, update its associated {@link PendingJoin}s as bounded from the
     * relevant direction and prepare BindingPlan that based off each join. Finally, mark the type as not to be
     * pending anymore.
     */
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    private void bindAndRemove(@Nonnull PendingType pendingType) {
        final List<JoinedRecordPlan.BindingPlan> bindingPlans = new ArrayList<>();
        for (PendingJoin pendingJoin : pendingType.pendingJoins) {
            if (pendingJoins.contains(pendingJoin)) {
                final KeyExpression expression;
                if (pendingJoin.pendingLeft == pendingType) {
                    expression = pendingJoin.join.getLeftExpression();
                    pendingJoin.leftBound = true;
                } else if (pendingJoin.pendingRight == pendingType) {
                    expression = pendingJoin.join.getRightExpression();
                    pendingJoin.rightBound = true;
                } else {
                    throw notFoundEitherSide();
                }
                pendingJoin.singleton = !expression.createsDuplicates();
                bindingPlans.add(new JoinedRecordPlan.BindingPlan(pendingJoin.bindingName, expression, pendingJoin.singleton));
            }
        }
        // The list is not meaningfully ordered, so impose a canonical ordering so it's invariant.
        bindingPlans.sort(Comparator.comparing(JoinedRecordPlan.BindingPlan::getName));
        joinedTypes.add(new JoinedRecordPlan.JoinedType(pendingType.joinConstituent, bindingPlans));
        pendingTypes.remove(pendingType);
    }

    /**
     * Get the conditions on a pending constituent for each of its joins whose other side is bound, and mark those joins
     * as done.
     */
    @Nonnull
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    private List<BoundConditions> boundConditions(@Nonnull PendingType pendingType) {
        final List<BoundConditions> conditions = new ArrayList<>();
        for (PendingJoin pendingJoin : pendingType.pendingJoins) {
            final boolean bound;
            final KeyExpression expression;
            if (pendingJoin.pendingLeft == pendingType) {
                bound = pendingJoin.rightBound;
                expression = pendingJoin.join.getLeftExpression();
            } else if (pendingJoin.pendingRight == pendingType) {
                bound = pendingJoin.leftBound;
                expression = pendingJoin.join.getRightExpression();
            } else {
                throw notFoundEitherSide();
            }
            if (bound) {
                final Comparisons.Comparison comparison = new Comparisons.ParameterComparison(pendingJoin.singleton ? Comparisons.Type.EQUALS : Comparisons.Type.IN, pendingJoin.bindingName);
                conditions.add(new BoundConditions(expression, comparison));
                pendingJoins.remove(pendingJoin);
            }
        }
        return conditions;
    }

    /**
     * Build a filter that is satisfied by records that satisfy all the given join conditions.
     *
     * @param conditions the join conditions
     * @return the filter, or {@code null} if there are no conditions
     */
    @Nullable
    static QueryComponent buildFilter(@Nonnull List<BoundConditions> conditions) {
        if (conditions.isEmpty()) {
            return null;
        }
        final List<QueryComponent> components = conditions.stream().map(BoundConditions::toQueryComponent).collect(Collectors.toList());
        return components.size() > 1 ? Query.and(components) : components.get(0);
    }

    @Nonnull
    private static QueryComponent buildCondition(@Nonnull KeyExpression expression, @Nonnull Comparisons.Comparison comparison) {
        if (expression instanceof final FieldKeyExpression field) {
            return switch (field.getFanType()) {
                case None -> new FieldWithComparison(field.getFieldName(), comparison);
                case FanOut -> new OneOfThemWithComparison(field.getFieldName(), comparison);
                default -> throw new RecordCoreException("unsupported fan type in join key expression: " + expression);
            };
        } else if (expression instanceof final NestingKeyExpression nesting) {
            final QueryComponent condition = buildCondition(nesting.getChild(), comparison);
            final String fieldName = nesting.getParent().getFieldName();
            return switch (nesting.getParent().getFanType()) {
                case None -> new NestedField(fieldName, condition);
                case FanOut -> new OneOfThemWithComponent(fieldName, condition);
                default -> throw new RecordCoreException("unsupported fan type in join key expression: " + expression);
            };
        } else if (expression instanceof final InvertibleFunctionKeyExpression function) {
            final Comparisons.Comparison inverted = Comparisons.InvertedFunctionComparison.from(function, comparison);
            return buildCondition(function.getArguments(), inverted);
        } else {
            throw new RecordCoreException("unsupported join key expression: " + expression);
        }
    }
}
