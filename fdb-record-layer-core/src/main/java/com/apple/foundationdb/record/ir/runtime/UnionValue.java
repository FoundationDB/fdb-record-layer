/*
 * UnionValue.java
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

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Objects;

/**
 * A value of a union type at run time: the tag of its member and the member value. The tag is a number: for a tagged
 * union, the number of the enum value of the tag, and for a regular union, whose tags are its member types, the
 * identity of the member type, see {@link TypeIdentities}. Two tags of one union never have the same number, so the
 * number tells the member. The member value is a value of the member type, in the form of its type: a protobuf message
 * for a record. A union value that came from a stream with the parts of a query result, the queried record and the
 * primary key, is in a {@code QueryResult} with this value as its datum, as a record is, see {@link RecordValues}.
 */
@API(API.Status.EXPERIMENTAL)
public final class UnionValue {
    private final long tag;
    @Nullable
    private final Object value;

    /**
     * Creates a union value.
     *
     * @param tag the number of the tag of the member
     * @param value the member value
     */
    public UnionValue(final long tag, @Nullable final Object value) {
        this.tag = tag;
        this.value = value;
    }

    /**
     * {@return the number of the tag of the member}
     */
    public long tag() {
        return tag;
    }

    /**
     * {@return the member value}
     */
    @Nullable
    public Object value() {
        return value;
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof UnionValue that && tag == that.tag && Objects.equals(value, that.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(tag, value);
    }

    @Nonnull
    @Override
    public String toString() {
        return "UnionValue[tag=" + tag + ", value=" + value + "]";
    }
}
