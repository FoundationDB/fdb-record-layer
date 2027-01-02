/*
 * FrlIrLibraryException.java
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

package com.apple.foundationdb.record.ir;

import com.apple.foundationdb.annotation.API;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.file.Path;

/**
 * The exception if a file of an FRL-IR library or a script is not valid, see {@link FrlIrLibrary}. The error can be
 * a syntax error, an error that the check of the program of the file finds, or an error in how two files fit
 * together, such as two files that declare the same module. The exception names the file, relative to the root of
 * its tree, and for an error between two files also the other file. As in {@link java.nio.file.FileSystemException},
 * the message is the file, the other file after {@code ->}, and then the reason:
 * {@code com/apple/Logic.frlir -> com/apple/Scan.frlir: the imports of the files of a library cannot form a cycle,
 * because a file is checked after the files whose modules it imports}.
 */
@API(API.Status.EXPERIMENTAL)
public final class FrlIrLibraryException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    @Nonnull
    private final String file;
    @Nullable
    private final String otherFile;
    @Nonnull
    private final String reason;

    /**
     * Creates the exception for an error in a file.
     *
     * @param file the file, relative to the root of its tree
     * @param otherFile the other file of an error between two files, relative to the root of its tree, or
     *        {@code null} if the error is in one file
     * @param reason what is wrong
     * @param cause the exception that the check of the file threw, or {@code null} if there is none
     */
    FrlIrLibraryException(@Nonnull final Path file, @Nullable final Path otherFile, @Nonnull final String reason,
                          @Nullable final Throwable cause) {
        super(reason, cause);
        this.file = file.toString();
        this.otherFile = otherFile == null ? null : otherFile.toString();
        this.reason = reason;
    }

    /**
     * {@return the file, relative to the root of its tree}
     */
    @Nonnull
    public String getFile() {
        return file;
    }

    /**
     * {@return the other file of an error between two files, relative to the root of its tree, or {@code null} if
     * the error is in one file}
     */
    @Nullable
    public String getOtherFile() {
        return otherFile;
    }

    /**
     * {@return what is wrong, without the files}
     */
    @Nonnull
    public String getReason() {
        return reason;
    }

    @Nonnull
    @Override
    public String getMessage() {
        final StringBuilder message = new StringBuilder(file);
        if (otherFile != null) {
            message.append(" -> ").append(otherFile);
        }
        return message.append(": ").append(reason).toString();
    }
}
