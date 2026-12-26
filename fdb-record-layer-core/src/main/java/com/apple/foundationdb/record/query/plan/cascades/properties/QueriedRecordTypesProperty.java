/*
 * QueriedRecordTypesProperty.java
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.query.plan.cascades.ExpressionProperty;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.SimpleExpressionVisitor;
import com.apple.foundationdb.record.query.plan.cascades.expressions.FullUnorderedScanExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.TypeFilterExpression;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * A property that determines the names of the record types an expression reads from the record store: the record
 * types of every {@link FullUnorderedScanExpression} in the graph, narrowed by the {@link TypeFilterExpression}s above
 * them, and united across all branches (joins, unions, sub-queries, and so on).
 *
 * <p>Unlike {@link RecordTypesProperty}, which determines the record types an expression can <em>produce</em>, this
 * property answers which record types a query <em>reads</em>, wherever they occur in the graph. It is meant to be
 * evaluated on the logical graph before planning, where every access to the store is still a scan over a set of
 * record types. The result over-approximates rather than under-approximates: a scan that no type filter narrows
 * contributes all of its record types.
 */
@API(API.Status.EXPERIMENTAL)
public final class QueriedRecordTypesProperty implements ExpressionProperty<Set<String>> {
    @Nonnull
    private static final QueriedRecordTypesProperty QUERIED_RECORD_TYPES = new QueriedRecordTypesProperty();

    private QueriedRecordTypesProperty() {
        // prevent outside instantiation
    }

    @Nonnull
    @Override
    public QueriedRecordTypesVisitor createVisitor() {
        return new QueriedRecordTypesVisitor();
    }

    @Nonnull
    public Set<String> evaluate(@Nonnull final Reference reference) {
        return Objects.requireNonNull(reference.acceptVisitor(createVisitor()));
    }

    @Nonnull
    public Set<String> evaluate(@Nonnull final RelationalExpression expression) {
        return Objects.requireNonNull(expression.acceptVisitor(createVisitor()));
    }

    @Override
    public String toString() {
        return getClass().getSimpleName();
    }

    @Nonnull
    public static QueriedRecordTypesProperty queriedRecordTypes() {
        return QUERIED_RECORD_TYPES;
    }

    /**
     * Visitor computing {@link QueriedRecordTypesProperty}.
     */
    public static class QueriedRecordTypesVisitor implements SimpleExpressionVisitor<Set<String>> {
        @Nonnull
        @Override
        public Set<String> evaluateAtExpression(@Nonnull final RelationalExpression expression,
                                                @Nonnull final List<Set<String>> childResults) {
            if (expression instanceof FullUnorderedScanExpression) {
                return ImmutableSet.copyOf(((FullUnorderedScanExpression)expression).getRecordTypes());
            }
            final Set<String> union = union(childResults);
            if (expression instanceof TypeFilterExpression) {
                final var filteredRecordTypes = ((TypeFilterExpression)expression).getRecordTypes();
                return union.stream().filter(filteredRecordTypes::contains).collect(ImmutableSet.toImmutableSet());
            }
            return union;
        }

        @Nonnull
        @Override
        public Set<String> evaluateAtRef(@Nonnull final Reference reference,
                                         @Nonnull final List<Set<String>> memberResults) {
            return union(memberResults);
        }

        @Nonnull
        private static Set<String> union(@Nonnull final List<Set<String>> results) {
            final ImmutableSet.Builder<String> union = ImmutableSet.builder();
            for (final Set<String> result : results) {
                if (result != null) {
                    union.addAll(result);
                }
            }
            return union.build();
        }
    }
}
