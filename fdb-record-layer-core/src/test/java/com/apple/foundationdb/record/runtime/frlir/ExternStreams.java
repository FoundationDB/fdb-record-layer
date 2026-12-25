/*
 * ExternStreams.java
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

package com.apple.foundationdb.record.runtime.frlir;

import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.ir.runtime.StreamValue;
import com.apple.foundationdb.record.ir.runtime.TagToken;
import com.apple.foundationdb.record.ir.runtime.TagsToken;
import com.apple.foundationdb.record.ir.runtime.UnionValue;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The Java versions of functions of the module {@code Streams} of the runtime library that the library writes in
 * FRL-IR. A test script declares them as externs of a module of its own, with the same names and signatures as in
 * {@code Streams}, so that a test can run one plan with each version and compare the results. They move to the
 * package of the externs of the runtime library when the library splits into its two packages.
 */
public final class ExternStreams {
    private ExternStreams() {
    }

    /**
     * Returns the call site of both variants of {@code typeFilter}:
     * {@code typeFilter<stream<U>, tag<U, T>>(_ upstream: stream<U>, _ members: tag<U, T>) -> stream<T>} and
     * {@code typeFilter<stream<U>, tags<U, S>>(_ upstream: stream<U>, _ members: tags<U, S>) -> stream<S>}. A call
     * gives a stream that reads nothing yet. Each cursor on the stream opens a cursor on the upstream, from the same
     * continuation, and keeps the union values whose tags the token names, as {@code RecordQueryTypeFilterPlan}
     * keeps the records of its record types:
     * <ul>
     *     <li>For a token of one member, an element becomes its member value. A member that is a record or a union
     *     keeps the parts of the query result of the element, the queried record and the primary key, as the
     *     narrowing by the token does in FRL-IR.</li>
     *     <li>For a token of several members, an element stays as it is, a union value of the smaller union, whose
     *     tags have the same numbers.</li>
     * </ul>
     * The continuation of a result is the continuation of its element in the upstream.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite typeFilter(@Nonnull final Specialization specialization) {
        final IFunctionType type = specialization.reference().type();
        final boolean isTags = type.parameterTypes().get(1) instanceof ITagsType;
        final IType memberType = ((IStreamType)type.resultType()).elementType();
        final boolean keepsParts = memberType instanceof IRecordType || memberType instanceof IUnionType;
        return (execution, arguments) -> {
            final StreamValue upstream = (StreamValue)Objects.requireNonNull(arguments.get(0));
            final Object token = Objects.requireNonNull(arguments.get(1));
            final StreamValue filtered = (run, continuation) -> upstream.open(run, continuation)
                    .filter(element -> isKept(token, element))
                    .map(element -> isTags ? element : member(element, keepsParts));
            return CompletableFuture.completedFuture(filtered);
        };
    }

    /**
     * Returns whether the tag of the union value of an element is a tag of the token. A null union value has no tag.
     */
    private static boolean isKept(@Nonnull final Object token, @Nonnull final QueryResult element) {
        if (!(element.getDatum() instanceof UnionValue union)) {
            return false;
        }
        return token instanceof TagsToken tags ? tags.contains(union.tag()) : ((TagToken)token).tag() == union.tag();
    }

    /**
     * Returns the member value of the union value of an element, with the parts of the element for a record or a
     * union.
     */
    @Nonnull
    private static QueryResult member(@Nonnull final QueryResult element, final boolean keepsParts) {
        final Object value = ((UnionValue)Objects.requireNonNull(element.getDatum())).value();
        return keepsParts ? element.withComputed(value) : QueryResult.ofComputed(value);
    }
}
