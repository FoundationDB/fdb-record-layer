/*
 * OptionUtils.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2025 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.recordlayer.query;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.IndexFetchMethod;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.query.plan.VectorIndexEnginePreference;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.time.Instant;
import java.util.Set;

@API(API.Status.INTERNAL)
public final class OptionsUtils {

    @Nonnull
    private static final Set<PlanHashable.PlanHashMode> SUPPORTED_PLAN_HASH_MODES =
            ImmutableSet.of(PlanHashable.PlanHashMode.VC0, PlanHashable.PlanHashMode.VC1);

    /**
     * Returns the plan hash mode in which continuations are produced. This is
     * {@link PlanHashable#CURRENT_FOR_CONTINUATION} unless {@link Options.Name#CURRENT_PLAN_HASH_MODE} selects
     * another mode, which must be one of {@link #getValidPlanHashModes()}.
     *
     * @param options the options to read {@link Options.Name#CURRENT_PLAN_HASH_MODE} from
     * @return the plan hash mode to produce continuations in
     */
    @Nonnull
    public static PlanHashable.PlanHashMode getCurrentPlanHashMode(@Nonnull final Options options) {
        final String planHashModeAsString = options.getOption(Options.Name.CURRENT_PLAN_HASH_MODE);
        if (planHashModeAsString == null) {
            return PlanHashable.CURRENT_FOR_CONTINUATION;
        }
        final PlanHashable.PlanHashMode planHashMode = PlanHashable.PlanHashMode.valueOf(planHashModeAsString);
        // An engine that produced continuations in a mode it does not accept would reject its own continuations.
        if (!SUPPORTED_PLAN_HASH_MODES.contains(planHashMode)) {
            throw new RelationalException("Current plan hash mode is not a valid plan hash mode", ErrorCode.INVALID_PARAMETER)
                    .addContext("currentPlanHashMode", planHashMode)
                    .addContext("validPlanHashModes", SUPPORTED_PLAN_HASH_MODES)
                    .toUncheckedWrappedException();
        }
        return planHashMode;
    }

    /**
     * Returns the plan hash modes this engine accepts in a continuation. The set always contains
     * {@link PlanHashable#CURRENT_FOR_CONTINUATION}. It is fixed by the engine: the deprecated option
     * {@link Options.Name#VALID_PLAN_HASH_MODES} is ignored.
     *
     * @return the plan hash modes accepted in a continuation
     */
    @Nonnull
    public static Set<PlanHashable.PlanHashMode> getValidPlanHashModes() {
        return SUPPORTED_PLAN_HASH_MODES;
    }

    @Nonnull
    public static IndexFetchMethod getIndexFetchMethod(@Nonnull final Options options) {
        Options.IndexFetchMethod indexFetchMethod = options.getOption(Options.Name.INDEX_FETCH_METHOD);
        if (indexFetchMethod == null) {
            return IndexFetchMethod.USE_REMOTE_FETCH_WITH_FALLBACK;
        }
        switch (indexFetchMethod) {
            case SCAN_AND_FETCH:
                return IndexFetchMethod.SCAN_AND_FETCH;
            case USE_REMOTE_FETCH:
                return IndexFetchMethod.USE_REMOTE_FETCH;
            case USE_REMOTE_FETCH_WITH_FALLBACK:
                return IndexFetchMethod.USE_REMOTE_FETCH_WITH_FALLBACK;
            default:
                throw new RelationalException("Can not convert index fetch method '" + indexFetchMethod.name() + "' to planner configuration",
                        ErrorCode.INTERNAL_ERROR).toUncheckedWrappedException();
        }
    }

    @Nonnull
    public static VectorIndexEnginePreference getVectorIndexEnginePreference(@Nonnull final Options options) {
        final Options.VectorIndexEnginePreference preference =
                options.getOption(Options.Name.VECTOR_INDEX_ENGINE_PREFERENCE);
        if (preference == null) {
            return VectorIndexEnginePreference.NO_PREFERENCE;
        }
        switch (preference) {
            case NO_PREFERENCE:
                return VectorIndexEnginePreference.NO_PREFERENCE;
            case PREFER_HNSW:
                return VectorIndexEnginePreference.PREFER_HNSW;
            case PREFER_GUARDIANN:
                return VectorIndexEnginePreference.PREFER_GUARDIANN;
            default:
                throw new RelationalException("Can not convert vector index engine preference '" + preference.name() + "' to planner configuration",
                        ErrorCode.INTERNAL_ERROR).toUncheckedWrappedException();
        }
    }

    /**
     * Retrieve the evaluation timestamp to use for current datetime value functions.
     *
     * <p>If the option {@link Options.Name#FIXED_EPOCH_TIMESTAMP_MILLIS_FOR_CURRENT_DATETIME_FUNCTIONS} is set
     * in the provided {@link Options} instance, its value is used. Otherwise, the current timestamp according
     * to the system clock, is returned.
     *
     * @param options {@link Options} instance to extract the fixed timestamp to use if it exists
     * @return an {@link Instant} representing the current timestamp to return from current datetime value functions.
     */
    public static Instant getEvaluationTimestampForCurrentDatetimeFunctions(@Nonnull final Options options) {
        final Long timestampEpochMillis = options.getOption(
                Options.Name.FIXED_EPOCH_TIMESTAMP_MILLIS_FOR_CURRENT_DATETIME_FUNCTIONS);
        return timestampEpochMillis != null ? Instant.ofEpochMilli(timestampEpochMillis) : Instant.now();
    }
}
