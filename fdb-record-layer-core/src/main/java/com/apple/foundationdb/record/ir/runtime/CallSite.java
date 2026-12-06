/*
 * CallSite.java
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

package com.apple.foundationdb.record.ir.runtime;

import com.apple.foundationdb.annotation.API;

/**
 * The call site of an extern function for one specialization: what call-site initialization returns. Linking runs the
 * initializer once for each specialization that the program uses, see {@link Specialization}. Then every call of the
 * function, and every use of it as a value, runs {@link #evaluate}, which is call-site evaluation, in every run of the
 * program. So a call site must not keep state from one call to the next. The state of a run is in the
 * {@link Execution} that each call gets.
 *
 * <p>The initializer is a public static method of the class that the {@code @java} annotations name, see
 * {@link com.apple.foundationdb.record.ir.JavaCoordinates}. The method has the name of the function, or the name that
 * {@code @java(method: …)} gives it. It takes a {@link Specialization} and returns a call site. The initializer can
 * choose the implementation for the types of the specialization, so that the call site does not inspect the types in
 * each call. The variants of an overloaded function can share an initializer, which then chooses by the key of the
 * variant, or each variant can name its own method.</p>
 */
@API(API.Status.EXPERIMENTAL)
@FunctionalInterface
public interface CallSite extends FunctionValue {
    /**
     * Returns whether every call gives the same result for the same arguments. A resume from a continuation runs the
     * program again, so it computes the results of the calls again, and a continuation cannot hold the result of a
     * call yet. So linking rejects a call site that is not deterministic in a program whose value is a stream, see
     * {@link ExecutableProgram#link}.
     *
     * @return {@code true} if every call gives the same result for the same arguments
     */
    default boolean isDeterministic() {
        return true;
    }
}
