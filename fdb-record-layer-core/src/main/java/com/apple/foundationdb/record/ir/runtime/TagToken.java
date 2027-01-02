/*
 * TagToken.java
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

/**
 * The value at run time of a token for one member of a union, {@code #tag<U>(.X)} or {@code #tag<U, T>()}: the number
 * of the tag of the member, as a {@link UnionValue} holds it. A function that takes the token, such as the Java side of
 * a type filter, compares this number with the tags of union values.
 *
 * @param tag the number of the tag
 */
@API(API.Status.EXPERIMENTAL)
public record TagToken(long tag) {
}
