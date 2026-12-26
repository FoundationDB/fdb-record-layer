/*
 * FrlIrLinkingException.java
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
import com.apple.foundationdb.record.RecordCoreException;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The exception if linking cannot bind a program to the Java runtime, see {@link ExecutableProgram#link}: an extern
 * function has no Java implementation that linking can find, its initializer rejects its specialization, or a type of
 * the program has no run-time representation. Linking throws before any run starts. The message is static, and the
 * log info names the function, the Java class, and the method where they are known.
 */
@API(API.Status.EXPERIMENTAL)
public final class FrlIrLinkingException extends RecordCoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Creates the exception.
     *
     * @param message the static message
     */
    public FrlIrLinkingException(@Nonnull final String message) {
        super(message);
    }

    /**
     * Creates the exception with its cause.
     *
     * @param message the static message
     * @param cause the cause
     */
    public FrlIrLinkingException(@Nonnull final String message, @Nullable final Throwable cause) {
        super(message, cause);
    }
}
