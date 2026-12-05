/*
 * StreamValue.java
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
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;

import javax.annotation.Nonnull;

/**
 * A stream as a value at run time. A program can consume a stream more than once, and each consume is a new execution
 * of the stream, as each execution of a Cascades plan is. So the value of a stream is not a cursor: it opens a new
 * cursor for each consume. A cursor can be read only once.
 */
@API(API.Status.EXPERIMENTAL)
@FunctionalInterface
public interface StreamValue {
    /**
     * Opens a new cursor over the elements of the stream, from the start of the stream.
     *
     * @param execution the run of the program that consumes the stream
     * @return a new cursor, whose results hold the elements as their datum, see {@link QueryResult#getDatum()}
     */
    @Nonnull
    RecordCursor<QueryResult> open(@Nonnull Execution execution);
}
