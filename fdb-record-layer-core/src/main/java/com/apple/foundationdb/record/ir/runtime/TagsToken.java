/*
 * TagsToken.java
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
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import java.util.Set;

/**
 * The value at run time of a token for several members of a union, {@code #tags<U>(.X, .Y)} or {@code #tags<U, S>()}:
 * the numbers of the tags of the members, as a {@link UnionValue} holds them.
 *
 * @param tags the numbers of the tags
 */
@API(API.Status.EXPERIMENTAL)
public record TagsToken(@Nonnull ImmutableSet<Long> tags) {
    /**
     * Creates the value of a token for several members.
     *
     * @param tags the numbers of the tags
     */
    public TagsToken(@Nonnull final Set<Long> tags) {
        this(ImmutableSet.copyOf(tags));
    }

    /**
     * Returns whether the token has a tag.
     *
     * @param tag the number of a tag
     * @return whether the tag is one of the tags of the token
     */
    public boolean contains(final long tag) {
        return tags.contains(tag);
    }
}
