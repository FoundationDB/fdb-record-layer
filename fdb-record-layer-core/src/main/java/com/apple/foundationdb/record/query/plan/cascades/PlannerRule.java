/*
 * PlannerRule.java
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

package com.apple.foundationdb.record.query.plan.cascades;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.BindingMatcher;

import javax.annotation.Nonnull;
import java.util.Optional;

/**
 * Basic rule interface.
 *
 * @param <C> the kind of subclass of {@link PlannerRuleCall} that {@link #onMatch(PlannerRuleCall)} is called on
 * @param <T> a parent planner expression type of all possible root planner expressions that this rule could match
 * @see com.apple.foundationdb.record.query.plan.cascades
 * @see PlannerRuleCall
 */
@API(API.Status.EXPERIMENTAL)
public interface PlannerRule<C extends PlannerRuleCall, T> {
    /**
     * Returns the class of the operator at the root of the binding expression, if this rule uses a non-trivial binding.
     * Used primarily for indexing rules for more efficient rule search.
     *
     * @return the class of the root of this rule's binding, or <code>Optional.empty()</code> if the rule matches anything
     * @see PlanningRuleSet
     */
    @Nonnull
    Optional<Class<?>> getRootOperator();

    /**
     * Called by the planner when the matcher of this rule matches part of the expression being planned.
     *
     * @param call the rule call, providing access to the planner context and the matched bindings
     */
    void onMatch(@Nonnull C call);

    @Nonnull
    BindingMatcher<T> getMatcher();

    /**
     * Whether this rule runs unless it is explicitly disabled. A rule that returns {@code false} is opt-in: it only
     * runs if it is explicitly enabled through
     * {@link com.apple.foundationdb.record.query.plan.RecordQueryPlannerConfiguration.Builder#enableTransformationRule}.
     * Disabling a rule always wins over enabling it.
     *
     * @return {@code true} if this rule is enabled unless disabled, {@code false} if it has to be enabled explicitly
     */
    default boolean isEnabledByDefault() {
        return true;
    }

    /**
     * Marker interface for rules that run in pre-order.
     */
    interface PreOrderRule {
    }
}
