/*
 * IResolvedReferenceFragment.java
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

package com.apple.foundationdb.record.ir.fragments;

import com.apple.foundationdb.annotation.API;

/**
 * A reference to a variable after resolution. Checking gives each reference only the name of its variable, see
 * {@link IVariableReferenceFragment}. Resolution replaces each such reference with one of two kinds, so that the
 * interpreter can read a variable without a lookup of its name:
 * <ul>
 *     <li>an {@link IResolvedLocalReferenceFragment}, for a variable that the current body declares, with the address
 *     of the variable;</li>
 *     <li>an {@link IResolvedCaptureReferenceFragment}, for a variable that an enclosing body declares, with the
 *     position of the variable in the captures of the closure or the stream block.</li>
 * </ul>
 * Neither kind has the name of the variable: the address or the position identifies the variable. So two programs
 * that differ only in the names of their variables resolve to equal fragments. The captures of a closure or a stream
 * block are also resolved references, see {@link IResolvedClosureFragment#captures()}.
 */
@API(API.Status.EXPERIMENTAL)
public sealed interface IResolvedReferenceFragment extends IExpressionFragment
        permits IResolvedLocalReferenceFragment, IResolvedCaptureReferenceFragment {
}
