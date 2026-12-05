/*
 * Execution.java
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
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.concurrent.Executor;

/**
 * One run of an executable program: what an extern function gets in each call-site evaluation, and what a call of a
 * function value needs. A run reads from one record store, in the transaction of the store, with the bindings and the
 * type repository of its evaluation context and with its execute properties, as the execution of a Cascades plan
 * does. The call sites belong to the program, so the program can run many times, and each run has its own execution.
 */
@API(API.Status.EXPERIMENTAL)
public final class Execution {
    @Nonnull
    private final ExecutableProgram program;
    @Nonnull
    private final FDBRecordStoreBase<?> store;
    @Nonnull
    private final EvaluationContext evaluationContext;
    @Nonnull
    private final ExecuteProperties executeProperties;

    /**
     * Creates the execution of one run of a program.
     *
     * @param program the program
     * @param store the record store that the run reads from
     * @param evaluationContext the evaluation context, with the type repository of the program
     * @param executeProperties the execute properties of the run
     */
    Execution(@Nonnull final ExecutableProgram program, @Nonnull final FDBRecordStoreBase<?> store,
              @Nonnull final EvaluationContext evaluationContext, @Nonnull final ExecuteProperties executeProperties) {
        this.program = Objects.requireNonNull(program);
        this.store = Objects.requireNonNull(store);
        this.evaluationContext = Objects.requireNonNull(evaluationContext);
        this.executeProperties = Objects.requireNonNull(executeProperties);
    }

    /**
     * {@return the program that runs}
     */
    @Nonnull
    public ExecutableProgram program() {
        return program;
    }

    /**
     * {@return the record store that the run reads from}
     */
    @Nonnull
    public FDBRecordStoreBase<?> store() {
        return store;
    }

    /**
     * {@return the evaluation context of the run, with the type repository of the program}
     */
    @Nonnull
    public EvaluationContext evaluationContext() {
        return evaluationContext;
    }

    /**
     * {@return the execute properties of the run}
     */
    @Nonnull
    public ExecuteProperties executeProperties() {
        return executeProperties;
    }

    /**
     * Returns the executor of the run, which every asynchronous step that takes an executor must get.
     *
     * @return the executor of the record store
     */
    @Nonnull
    public Executor executor() {
        return store.getExecutor();
    }
}
