/*
 * package-info.java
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

/**
 * The run time of FRL-IR in Java. Linking, the last phase of compilation, binds a resolved program to the Java
 * implementations of its extern functions and gives an
 * {@link com.apple.foundationdb.record.ir.runtime.ExecutableProgram}. Execution runs that program against a record
 * store. The values of the program are the Java values of the corresponding Cascades types, a function is a
 * {@link com.apple.foundationdb.record.ir.runtime.FunctionValue}, and a stream is a
 * {@link com.apple.foundationdb.record.ir.runtime.StreamValue}. A stream block runs as a cursor on its stream is read:
 * each read runs the block to its next yield. The continuation of a result of the cursor has a byte form, so a run of
 * the program in another transaction can resume the stream after that result.
 */
package com.apple.foundationdb.record.ir.runtime;
