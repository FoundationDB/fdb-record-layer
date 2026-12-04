/*
 * FunctionValue.java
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

import javax.annotation.Nonnull;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * A function as a value at run time: the value of a closure, or the call site of an extern function, see
 * {@link CallSite}. An extern function that gets a function as an argument calls it through this interface. It does
 * not need to know which of the two it is, and it can call it later, for example from a cursor that it returns.
 */
@API(API.Status.EXPERIMENTAL)
public interface FunctionValue {
    /**
     * Calls the function.
     *
     * @param execution the run of the program that the call belongs to
     * @param arguments the arguments, in the order of the parameters; an argument is {@code null} for the null of a
     *        nullable type, so the list must accept {@code null}
     * @return a future of the result, which completes with {@code null} for the null of a nullable type and for a
     *         function whose result type is {@code void}
     */
    @Nonnull
    CompletableFuture<Object> evaluate(@Nonnull Execution execution, @Nonnull List<Object> arguments);
}
