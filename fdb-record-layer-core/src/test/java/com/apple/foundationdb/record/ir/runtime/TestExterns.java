/*
 * TestExterns.java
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

import com.apple.foundationdb.record.ByteArrayContinuation;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorContinuation;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.RecordCursorStartContinuation;
import com.apple.foundationdb.record.ir.cascades.CascadesTypeConverter;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.DynamicMessage;

import javax.annotation.Nonnull;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The call-site initializers of the extern functions of the runtime tests. The test programs name this class with
 * {@code @java("com.apple.foundationdb.record.ir.runtime") package test.TestExterns}. Most initializers return a
 * {@link Named} call site, so that a test can see which initializer made a call site, and for which specialization.
 */
public final class TestExterns {
    private static final AtomicInteger COUNTED_INITIALIZATIONS = new AtomicInteger();

    private TestExterns() {
    }

    /**
     * Returns how often the initializer {@link #counted} has run. Only one test uses it, so that the count does not
     * depend on other tests.
     *
     * @return the number of runs of the initializer
     */
    static int countedInitializations() {
        return COUNTED_INITIALIZATIONS.get();
    }

    @Nonnull
    public static CallSite counted(@Nonnull final Specialization specialization) {
        COUNTED_INITIALIZATIONS.incrementAndGet();
        return new Named("counted", specialization);
    }

    @Nonnull
    public static CallSite identity(@Nonnull final Specialization specialization) {
        return new Named("identity", specialization);
    }

    @Nonnull
    public static CallSite sizeOfInt(@Nonnull final Specialization specialization) {
        return new Named("sizeOfInt", specialization);
    }

    @Nonnull
    public static CallSite sizeOfString(@Nonnull final Specialization specialization) {
        return new Named("sizeOfString", specialization);
    }

    @Nonnull
    public static CallSite plus(@Nonnull final Specialization specialization) {
        return (execution, arguments) ->
                CompletableFuture.completedFuture((Integer)arguments.get(0) + (Integer)arguments.get(1));
    }

    /**
     * Calls its function argument twice: first with its second argument, and then with the result of the first call.
     * So the interpreter runs the closure from Java code, as an extern with a closure argument does.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite applyTwice(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> {
            final FunctionValue f = (FunctionValue)arguments.get(0);
            return f.evaluate(execution, Collections.singletonList(arguments.get(1)))
                    .thenCompose(once -> f.evaluate(execution, Collections.singletonList(once)));
        };
    }

    @Nonnull
    public static CallSite isPositive(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture((Integer)arguments.get(0) > 0);
    }

    /**
     * Gives its argument if it is positive, and null otherwise.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite maybe(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> {
            final int x = (Integer)arguments.get(0);
            return CompletableFuture.completedFuture(x > 0 ? x : null);
        };
    }

    /**
     * Gives its argument later, on a thread of the executor of the run, so that the interpreter has to wait for the
     * future.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite later(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.supplyAsync(() -> arguments.get(0),
                CompletableFuture.delayedExecutor(10, TimeUnit.MILLISECONDS, execution.executor()));
    }

    @Nonnull
    public static CallSite countPresent(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(
                (int)((List<?>)arguments.get(0)).stream().filter(Objects::nonNull).count());
    }

    /**
     * Gives the type of a type token as text: the value of a token is its type.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite typeOf(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(arguments.get(0).toString());
    }

    /**
     * Gives a stream of 1, 2, and 3. Each consume opens a new cursor.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite ints(@Nonnull final Specialization specialization) {
        final StreamValue ints = (execution, continuation) -> RecordCursor.fromList(
                ImmutableList.of(QueryResult.ofComputed(1), QueryResult.ofComputed(2), QueryResult.ofComputed(3)),
                continuation);
        return (execution, arguments) -> CompletableFuture.completedFuture(ints);
    }

    /**
     * Gives a stream of 1 and 2 that then stops at the scan limit, as a scan stops in a transaction: the stop has the
     * continuation after the last element. Each consume opens a new cursor.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite stopping(@Nonnull final Specialization specialization) {
        final StreamValue stopping = (execution, continuation) -> {
            final AtomicReference<RecordCursorContinuation> last =
                    new AtomicReference<>(RecordCursorStartContinuation.START);
            return RecordCursor.fromList(ImmutableList.of(QueryResult.ofComputed(1), QueryResult.ofComputed(2)),
                            continuation)
                    .mapResult(result -> {
                        if (result.hasNext()) {
                            last.set(result.getContinuation());
                            return result;
                        }
                        return RecordCursorResult.withoutNextValue(last.get(),
                                RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
                    });
        };
        return (execution, arguments) -> CompletableFuture.completedFuture(stopping);
    }

    /**
     * Gives a stream of the numbers from 1 to the first argument, whose cursors stop at the scan limit after as many
     * elements as the second argument says, as a scan stops in each transaction. The stop has the continuation after
     * the last element, so a cursor from it gives the next elements. The last cursor reaches the end.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite limited(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> {
            final int count = (Integer)arguments.get(0);
            final int limit = (Integer)arguments.get(1);
            final ImmutableList.Builder<QueryResult> numbers = ImmutableList.builder();
            for (int i = 1; i <= count; i++) {
                numbers.add(QueryResult.ofComputed(i));
            }
            final List<QueryResult> elements = numbers.build();
            final StreamValue limited = (anExecution, continuation) -> {
                final AtomicInteger given = new AtomicInteger();
                final AtomicReference<RecordCursorContinuation> last = new AtomicReference<>(continuation == null
                        ? RecordCursorStartContinuation.START
                        : ByteArrayContinuation.fromNullable(continuation));
                return RecordCursor.fromList(elements, continuation).mapResult(result -> {
                    if (!result.hasNext()) {
                        return result;
                    }
                    if (given.getAndIncrement() == limit) {
                        return RecordCursorResult.withoutNextValue(last.get(),
                                RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
                    }
                    last.set(result.getContinuation());
                    return result;
                });
            };
            return CompletableFuture.completedFuture(limited);
        };
    }

    /**
     * Gives a call site that says that it is not deterministic, which linking rejects in a program whose value is a
     * stream. A call gives 4.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite random(@Nonnull final Specialization specialization) {
        return new CallSite() {
            @Nonnull
            @Override
            public CompletableFuture<Object> evaluate(@Nonnull final Execution execution,
                                                      @Nonnull final List<Object> arguments) {
                return CompletableFuture.completedFuture(4);
            }

            @Override
            public boolean isDeterministic() {
                return false;
            }
        };
    }

    /**
     * Gives a record of the result type of the function, {@code record<id: int>}, with the id 7, in the form in which
     * an element of a stream gives it: in a query result, with the primary key 42.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite flowed(@Nonnull final Specialization specialization) {
        final Type type = CascadesTypeConverter.toCascades(specialization.reference().type().resultType());
        return (execution, arguments) -> {
            final DynamicMessage.Builder builder =
                    Objects.requireNonNull(specialization.typeRepository().newMessageBuilder(type));
            builder.setField(builder.getDescriptorForType().getFields().get(0), 7);
            return CompletableFuture.completedFuture(QueryResult.ofComputed(builder.build(), Tuple.from(42L)));
        };
    }

    /**
     * Gives the first element of the primary key of the query result that a value came with, or null if it came with
     * none.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite primaryKeyOf(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> {
            final Tuple primaryKey =
                    arguments.get(0) instanceof QueryResult result ? result.getPrimaryKey() : null;
            return CompletableFuture.completedFuture(primaryKey == null ? null : primaryKey.getLong(0));
        };
    }

    @Nonnull
    public static CallSite touch(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(null);
    }

    @Nonnull
    public static CallSite failing(@Nonnull final Specialization specialization) {
        return (execution, arguments) ->
                CompletableFuture.failedFuture(new RecordCoreException("the extern function fails"));
    }

    @Nonnull
    public static CallSite rejecting(@Nonnull final Specialization specialization) {
        throw new IllegalArgumentException("the initializer rejects every specialization");
    }

    /**
     * An initializer that is not static, which linking rejects.
     *
     * @param specialization the specialization
     * @return a call site
     */
    @Nonnull
    public CallSite notStatic(@Nonnull final Specialization specialization) {
        return new Named("notStatic", specialization);
    }

    /**
     * An initializer that does not return a call site, which linking rejects.
     *
     * @param specialization the specialization
     * @return a string
     */
    @Nonnull
    public static String wrongResult(@Nonnull final Specialization specialization) {
        return "not a call site";
    }

    /**
     * A call site that knows the initializer that made it and its specialization. A call gives its first argument.
     *
     * @param initializer the name of the initializer that made the call site
     * @param specialization the specialization of the call site
     */
    record Named(@Nonnull String initializer, @Nonnull Specialization specialization) implements CallSite {
        @Nonnull
        @Override
        public CompletableFuture<Object> evaluate(@Nonnull final Execution execution,
                                                  @Nonnull final List<Object> arguments) {
            return CompletableFuture.completedFuture(arguments.get(0));
        }
    }
}
