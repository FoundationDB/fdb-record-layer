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
 * The Java side of the runtime library of FRL-IR. The FRL-IR files of the library are in the package of the same name,
 * and each file names this Java package in the {@code @java} annotation of its package statement. So each module of
 * the library has a class here, with the call-site initializers of the extern functions of the module, see
 * {@link com.apple.foundationdb.record.ir.runtime.CallSite}.
 */
package com.apple.foundationdb.record.runtime.frlir;
