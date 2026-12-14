/*
 * SyntheticLookupPlanner.java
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

package com.apple.foundationdb.record.query.plan.synthetic;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.JoinedRecordType;
import com.apple.foundationdb.record.metadata.RecordType;
import com.apple.foundationdb.record.metadata.UnnestedRecordType;
import com.apple.foundationdb.record.metadata.expressions.FieldKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.metadata.expressions.NestingKeyExpression;
import com.apple.foundationdb.record.query.RecordQuery;
import com.apple.foundationdb.record.query.expressions.QueryComponent;
import com.apple.foundationdb.record.query.plan.RecordQueryPlanner;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.apple.foundationdb.record.query.plan.synthetic.JoinedRecordPlanner.buildFilter;

/**
 * A planner for {@link ConstituentLookupPlan}s, which look up the records of a constituent of a joined record type that
 * satisfy its join conditions.
 *
 * <p>The records of a stored record type are queried. The records of a synthetic record type are generated from the
 * records of one of its own constituents, which are looked up in the same way, so the lookup always reaches down to
 * stored records and only uses indexes on stored record types. The join conditions are pushed down to that constituent
 * where they can be expressed on it:</p>
 * <ul>
 *     <li>For an {@link UnnestedRecordType}, the lookup starts from its parent constituent. A condition on a nested
 *     constituent is expressed on the parent through the nesting expressions that lead to it, so that, for example,
 *     {@code entry.int_value} on the unnested type becomes {@code map.entry[].int_value} on the parent.</li>
 *     <li>For a {@link JoinedRecordType}, the lookup starts from a constituent that has conditions, preferring one of a
 *     stored record type, and then joins to the other constituents.</li>
 * </ul>
 *
 * <p>Every condition is also checked on each generated record, so pushing a condition down only needs to keep all the
 * records that satisfy it.</p>
 */
@API(API.Status.INTERNAL)
class SyntheticLookupPlanner {
    @Nonnull
    private final RecordQueryPlanner queryPlanner;

    SyntheticLookupPlanner(@Nonnull RecordQueryPlanner queryPlanner) {
        this.queryPlanner = queryPlanner;
    }

    /**
     * Plan the lookup of the records of a record type that satisfy the given join conditions.
     *
     * @param recordType the record type of the constituent to look up
     * @param boundConditions the join conditions on records of the type
     * @return a plan that looks up the records of the type that satisfy the conditions
     */
    @Nonnull
    ConstituentLookupPlan plan(@Nonnull RecordType recordType, @Nonnull List<JoinedRecordPlanner.BoundCondition> boundConditions) {
        if (recordType instanceof JoinedRecordType joinedRecordType) {
            final Map<String, List<JoinedRecordPlanner.BoundCondition>> boundConditionsByConstituent = boundConditionsByConstituent(boundConditions);
            final JoinedRecordType.JoinConstituent seedConstituent = getSeedJoinConstituent(joinedRecordType, boundConditionsByConstituent);
            return new SyntheticLookupPlan(
                    plan(seedConstituent.getRecordType(), boundConditionsByConstituent.getOrDefault(seedConstituent.getName(), Collections.emptyList())),
                    new JoinedRecordPlanner(joinedRecordType, queryPlanner).plan(seedConstituent),
                    buildFilter(boundConditions));
        } else if (recordType instanceof UnnestedRecordType unnestedRecordType) {
            return planUnnested(unnestedRecordType, boundConditions);
        } else {
            RecordQuery.Builder builder = RecordQuery.newBuilder();
            builder.setRecordType(recordType.getName());
            final QueryComponent filter = buildFilter(boundConditions);
            if (filter != null) {
                builder.setFilter(filter);
            }
            // An alternative would be to add duplicate elimination on the result of the join before forming the synthetic records.
            // But until the planner is able to push that down / eliminate it when the scan does not produce duplicates, it's better to give it here,
            // since the planner at least understands the simple cases of the elimination.
            builder.setRemoveDuplicates(true);
            return new QueryLookupPlan(queryPlanner.plan(builder.build()));
        }
    }

    @Nonnull
    private ConstituentLookupPlan planUnnested(@Nonnull UnnestedRecordType unnestedRecordType,
                                               @Nonnull List<JoinedRecordPlanner.BoundCondition> conditions) {
        final UnnestedRecordType.NestedConstituent parent = unnestedRecordType.getParentConstituent();
        final List<JoinedRecordPlanner.BoundCondition> parentConditions = new ArrayList<>();
        for (JoinedRecordPlanner.BoundCondition condition : conditions) {
            final NestingKeyExpression constituentField = constituentField(condition.expression());
            if (constituentField == null) {
                continue;
            }
            final UnnestedRecordType.NestedConstituent constituent = findConstituent(unnestedRecordType, constituentField.getParent().getFieldName());
            if (constituent == null) {
                continue;
            }
            final KeyExpression onParent = onParent(constituent, constituentField.getChild());
            if (onParent != null) {
                parentConditions.add(new JoinedRecordPlanner.BoundCondition(onParent, condition.comparison()));
            }
        }
        return new SyntheticLookupPlan(plan(parent.getRecordType(), parentConditions),
                new UnnestStoredRecordPlan(unnestedRecordType),
                buildFilter(conditions));
    }

    @Nonnull
    private static Map<String, List<JoinedRecordPlanner.BoundCondition>> boundConditionsByConstituent(@Nonnull List<JoinedRecordPlanner.BoundCondition> boundConditions) {
        final Map<String, List<JoinedRecordPlanner.BoundCondition>> conditionsByConstituent = new LinkedHashMap<>();
        for (JoinedRecordPlanner.BoundCondition boundCondition : boundConditions) {
            final NestingKeyExpression constituentField = constituentField(boundCondition.expression());
            if (constituentField != null) {
                conditionsByConstituent.computeIfAbsent(constituentField.getParent().getFieldName(), name -> new ArrayList<>())
                        .add(new JoinedRecordPlanner.BoundCondition(constituentField.getChild(), boundCondition.comparison()));
            }
        }
        return conditionsByConstituent;
    }

    /**
     * Choose the constituent of a joined record type to start looking up its records from. Among the constituents with
     * conditions, one of a stored record type comes first, as its records are queried directly, and then one with
     * more conditions, as those usually make the lookup more selective; the first in declaration order breaks a tie.
     * Without any condition, it is the constituent that all records of the type are generated from, chosen as described
     * in {@link SyntheticRecordPlanner#preferredConstituent}. Starting from an outer-joined constituent with conditions
     * misses no record, because a record that lacks that constituent cannot satisfy its conditions.
     */
    @Nonnull
    private static JoinedRecordType.JoinConstituent getSeedJoinConstituent(@Nonnull JoinedRecordType joinedRecordType,
                                                                           @Nonnull Map<String, List<JoinedRecordPlanner.BoundCondition>> conditionsByConstituent) {
        Optional<JoinedRecordType.JoinConstituent> seedMaybe = joinedRecordType.getConstituents().stream()
                .filter(constituent -> conditionsByConstituent.containsKey(constituent.getName()))
                .max(Comparator.comparing((JoinedRecordType.JoinConstituent constituent) -> !constituent.getRecordType().isSynthetic())
                        .thenComparingInt(constituent -> conditionsByConstituent.get(constituent.getName()).size()));
        if (seedMaybe.isEmpty()) {
            seedMaybe = SyntheticRecordPlanner.preferredConstituent(joinedRecordType, constituent -> !constituent.isOuterJoined());
        }
        if (seedMaybe.isEmpty()) {
            throw new RecordCoreException("cannot plan lookup of synthetic record type without a join condition")
                    .addLogInfo(LogMessageKeys.RECORD_TYPE, joinedRecordType.getName());
        }
        return seedMaybe.get();
    }

    /**
     * Get the field of a constituent that a join expression on a synthetic record type starts with, if it starts with
     * one that does not fan out.
     */
    @Nullable
    private static NestingKeyExpression constituentField(@Nonnull KeyExpression expression) {
        if (expression instanceof final NestingKeyExpression nesting) {
            if (nesting.getParent().getFanType() == KeyExpression.FanType.None) {
                return nesting;
            }
        }
        return null;
    }

    @Nullable
    private static UnnestedRecordType.NestedConstituent findConstituent(@Nonnull UnnestedRecordType unnestedRecordType,
                                                                        @Nonnull String name) {
        for (UnnestedRecordType.NestedConstituent constituent : unnestedRecordType.getConstituents()) {
            if (constituent.getName().equals(name)) {
                return constituent;
            }
        }
        return null;
    }

    /**
     * Express an expression on the records of a constituent of an unnested record type on the records of its parent
     * constituent, by nesting it under the nesting expressions that lead from the parent to the constituent.
     *
     * @return the expression on the parent, or {@code null} if a nesting expression cannot be nested under
     */
    @Nullable
    private static KeyExpression onParent(@Nonnull UnnestedRecordType.NestedConstituent constituent, @Nonnull KeyExpression expression) {
        if (constituent.isParent()) {
            return expression;
        }
        final KeyExpression onParentOfConstituent = nestUnder(constituent.getNestingExpression(), expression);
        return onParentOfConstituent == null ? null : onParent(constituent.getParent(), onParentOfConstituent);
    }

    /**
     * Put an expression under the leaf field of a path of fields.
     *
     * @return the nested expression, or {@code null} if the path is not a chain of fields that do not concatenate
     */
    @Nullable
    private static KeyExpression nestUnder(@Nonnull KeyExpression path, @Nonnull KeyExpression child) {
        if (path instanceof final FieldKeyExpression field) {
            return field.getFanType() == KeyExpression.FanType.Concatenate ? null : new NestingKeyExpression(field, child);
        }
        if (path instanceof final NestingKeyExpression nesting) {
            if (nesting.getParent().getFanType() == KeyExpression.FanType.Concatenate) {
                return null;
            }
            final KeyExpression nestedChild = nestUnder(nesting.getChild(), child);
            return nestedChild == null ? null : new NestingKeyExpression(nesting.getParent(), nestedChild);
        }
        return null;
    }
}
