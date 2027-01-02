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
 * The main entry point of the compiler of FRL-IR, {@link com.apple.foundationdb.record.ir.compiler.FrlIrCompiler}. It
 * runs the phases of the compilation, from the files of a library and of the scripts to an executable program, with
 * the options of the compiler, see {@link com.apple.foundationdb.record.ir.FrlIrOptions}. The class is in a package of
 * its own because it uses the packages of all phases, and none of them uses it.
 */
package com.apple.foundationdb.record.ir.compiler;
