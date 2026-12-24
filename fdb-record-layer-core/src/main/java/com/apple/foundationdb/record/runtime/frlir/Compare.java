/*
 * Compare.java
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

package com.apple.foundationdb.record.runtime.frlir;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.Specialization;

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The Java side of the module Compare of the runtime library, {@code Compare.frlir}: the order of floating point
 * numbers, which the operators of Logic cannot give. {@code <} and {@code >} are false for NaN, and they do not tell
 * -0.0 from 0.0. The order here is the one of {@link Float#compare} and {@link Double#compare}, which
 * {@link Float#equals} and {@link Double#equals} agree with, as the grouping of a streaming aggregation does: -0.0 is
 * less than 0.0, NaN equals NaN, and NaN is greater than every other value, also than the positive infinity.
 */
@API(API.Status.EXPERIMENTAL)
public final class Compare {
    private Compare() {
    }

    /**
     * Returns the call site of {@code floatOrder}: the sign of {@link Float#compare} of the two arguments, -1, 0, or 1.
     *
     * @param specialization the specialization of the function
     * @return the call site
     */
    @Nonnull
    public static CallSite floatOrder(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(Integer.signum(Float.compare(
                ((Number)Objects.requireNonNull(arguments.get(0))).floatValue(),
                ((Number)Objects.requireNonNull(arguments.get(1))).floatValue())));
    }

    /**
     * Returns the call site of {@code doubleOrder}: the sign of {@link Double#compare} of the two arguments, -1, 0, or
     * 1.
     *
     * @param specialization the specialization of the function
     * @return the call site
     */
    @Nonnull
    public static CallSite doubleOrder(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(Integer.signum(Double.compare(
                ((Number)Objects.requireNonNull(arguments.get(0))).doubleValue(),
                ((Number)Objects.requireNonNull(arguments.get(1))).doubleValue())));
    }
}
