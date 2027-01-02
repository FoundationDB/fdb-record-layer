/*
 * Try.java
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
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.apple.foundationdb.record.ir.runtime.RecordValues;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.logging.LogMessageKeys;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The Java side of the module {@code Try} of the runtime library: the value of an outcome, which fails the run for a
 * failure. An outcome is a record {@code record<value: T?, failure: failure?>}, the alias {@code Try.of<T>}, and a
 * failure is a record {@code record<message: string, info: [record<key: string, value: string>]>}, the alias
 * {@code Try.failure}. The fields are read by their positions in these records.
 */
@API(API.Status.EXPERIMENTAL)
public final class Try {
    /**
     * The static message of the exception for a failure. The message of the failure goes into the log information.
     */
    @Nonnull
    private static final String FAILURE = "an outcome is a failure";

    private Try() {
    }

    /**
     * Returns the call site of {@code get<T>(_ outcome: of<T>) -> T}. A call gives the value of a success. For a
     * failure, it fails the run with a {@link RecordCoreException}, whose log information holds the message of the
     * failure and each key and value of the log information of the failure.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite get(@Nonnull final Specialization specialization) {
        final IRecordType outcomeType = (IRecordType)specialization.reference().type().parameterTypes().get(0);
        // the failure field is a nullable record, and linking registers the record types as the program has them
        final IRecordType failureType = (IRecordType)outcomeType.fields().get(1).type();
        final IRecordType infoType = (IRecordType)((IArrayType)failureType.fields().get(1).type()).elementType();
        return (execution, arguments) -> {
            final ExecutableProgram program = execution.program();
            final Object outcome = Objects.requireNonNull(arguments.get(0));
            final Object failure = RecordValues.field(program, outcomeType, outcome, 1);
            if (failure == null) {
                return CompletableFuture.completedFuture(RecordValues.field(program, outcomeType, outcome, 0));
            }
            final RecordCoreException exception = new RecordCoreException(FAILURE);
            exception.addLogInfo(LogMessageKeys.MESSAGE, RecordValues.field(program, failureType, failure, 0));
            for (final Object info : (List<?>)Objects.requireNonNull(
                    RecordValues.field(program, failureType, failure, 1))) {
                exception.addLogInfo(String.valueOf(RecordValues.field(program, infoType, info, 0)),
                        RecordValues.field(program, infoType, info, 1));
            }
            return CompletableFuture.failedFuture(exception);
        };
    }
}
