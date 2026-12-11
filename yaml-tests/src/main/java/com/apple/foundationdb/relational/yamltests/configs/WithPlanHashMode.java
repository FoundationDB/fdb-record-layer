/*
 * WithPlanHashMode.java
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

package com.apple.foundationdb.relational.yamltests.configs;

import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.recordlayer.query.OptionsUtils;
import com.apple.foundationdb.relational.yamltests.YamlConnectionFactory;
import com.apple.foundationdb.relational.yamltests.YamlConnectionFactoryWithOptions;
import com.apple.foundationdb.relational.yamltests.YamlExecutionContext;

import javax.annotation.Nonnull;
import java.sql.SQLException;
import java.util.Comparator;

/**
 * A config that makes every connection of the underlying config produce continuations in the given plan hash mode,
 * by setting {@link Options.Name#CURRENT_PLAN_HASH_MODE}. Use it with configs that only talk to the current version:
 * an older server would produce continuations in a mode that it may not accept.
 */
public class WithPlanHashMode extends ConfigWithOptions {
    /**
     * The value of the system property {@link #PLAN_HASH_MODE_PROPERTY} that selects the newest plan hash mode the
     * engine accepts in a continuation.
     */
    public static final String LATEST = "latest";
    /**
     * The system property that selects the plan hash mode, either {@link #LATEST} or the name of a
     * {@link PlanHashable.PlanHashMode}.
     */
    public static final String PLAN_HASH_MODE_PROPERTY = "tests.planHashMode";

    @Nonnull
    private final PlanHashable.PlanHashMode planHashMode;
    @Nonnull
    private final Options connectionOptions;

    public WithPlanHashMode(@Nonnull final YamlTestConfig underlying,
                            @Nonnull final PlanHashable.PlanHashMode planHashMode) throws SQLException {
        super(underlying, YamlExecutionContext.ContextOptions.EMPTY_OPTIONS);
        this.planHashMode = planHashMode;
        this.connectionOptions = Options.builder()
                .withOption(Options.Name.CURRENT_PLAN_HASH_MODE, planHashMode.name())
                .build();
    }

    @Override
    public YamlConnectionFactory createConnectionFactory() {
        return YamlConnectionFactoryWithOptions.newInstance(super.createConnectionFactory(), connectionOptions);
    }

    @Override
    public String toString() {
        return getUnderlying() + " WITH plan hash mode " + planHashMode;
    }

    /**
     * Resolves the value of {@link #PLAN_HASH_MODE_PROPERTY}.
     *
     * @param value {@link #LATEST}, or the name of a plan hash mode
     * @return the newest mode in {@link OptionsUtils#getValidPlanHashModes()} for {@link #LATEST}, otherwise the
     * named mode
     */
    @Nonnull
    public static PlanHashable.PlanHashMode resolve(@Nonnull final String value) {
        if (LATEST.equalsIgnoreCase(value)) {
            // Modes are declared oldest first.
            return OptionsUtils.getValidPlanHashModes().stream()
                    .max(Comparator.comparingInt(Enum::ordinal))
                    .orElseThrow();
        }
        return PlanHashable.PlanHashMode.valueOf(value);
    }
}
