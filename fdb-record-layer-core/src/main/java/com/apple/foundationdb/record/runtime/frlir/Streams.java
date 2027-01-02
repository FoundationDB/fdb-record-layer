/*
 * Streams.java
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
import com.apple.foundationdb.record.ir.runtime.RecordValues;
import com.apple.foundationdb.record.ir.runtime.Specialization;

import javax.annotation.Nonnull;
import java.util.concurrent.CompletableFuture;

/**
 * The Java side of the module {@code Streams} of the runtime library: the call-site initializers of its extern
 * functions.
 */
@API(API.Status.EXPERIMENTAL)
public final class Streams {
    private Streams() {
    }

    /**
     * Returns the call site of {@code withComputed<T, R>(_ element: T, _ computed: R) -> R}, see
     * {@link RecordValues#withComputed}. The function does the same for all types, so the call site does not depend on
     * the specialization.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite withComputed(@Nonnull final Specialization specialization) {
        return (execution, arguments) ->
                CompletableFuture.completedFuture(RecordValues.withComputed(arguments.get(0), arguments.get(1)));
    }
}
