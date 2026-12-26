/*
 * ClosureValue.java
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

import com.apple.foundationdb.record.ir.fragments.IResolvedClosureFragment;
import com.google.common.base.Preconditions;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The value of a closure: the closure fragment and the values of its captures, which the interpreter copies when it
 * evaluates the closure expression. A variable is immutable, so the copies always have the values of the variables.
 * Each call runs a new activation of the body, which reads the captures here and gets the arguments as the first
 * variables of its body. A call does not copy the captures, and no call changes them.
 */
final class ClosureValue implements FunctionValue {
    @Nonnull
    private final IResolvedClosureFragment closure;
    /**
     * The values of the captures, in the order of the captures of the closure. The list accepts {@code null}.
     */
    @Nonnull
    private final List<Object> captures;

    ClosureValue(@Nonnull final IResolvedClosureFragment closure, @Nonnull final List<Object> captures) {
        this.closure = Objects.requireNonNull(closure);
        this.captures = Objects.requireNonNull(captures);
    }

    @Nonnull
    @Override
    public CompletableFuture<Object> evaluate(@Nonnull final Execution execution,
                                              @Nonnull final List<Object> arguments) {
        Preconditions.checkArgument(arguments.size() == closure.parameterTypes().size(),
                "a call of a closure must have one argument for each parameter");
        return Activation.ofClosure(execution, closure, captures, arguments).start();
    }

    @Nonnull
    @Override
    public String toString() {
        return "ClosureValue[closure=" + closure + ", captures=" + captures + "]";
    }
}
