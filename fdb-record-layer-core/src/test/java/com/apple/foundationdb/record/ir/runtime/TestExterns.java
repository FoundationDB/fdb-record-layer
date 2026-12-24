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
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.DynamicMessage;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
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
    /**
     * The tables of the extern function {@link #table}, by name. A table maps each key to a value. A test changes a
     * table between two transactions, as another transaction can change the records of a store between two runs of a
     * stream. Each test uses tables with names of its own, so that tests do not see the changes of other tests.
     */
    private static final Map<String, NavigableMap<Integer, Integer>> TABLES = new ConcurrentHashMap<>();
    /**
     * The number of rows after which a cursor of a table stops at the scan limit, by the name of the table. A table
     * without a number has no limit.
     */
    private static final Map<String, Integer> TABLE_LIMITS = new ConcurrentHashMap<>();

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

    /**
     * Creates a table for the extern function {@link #table}, or replaces the table of the same name, and removes its
     * limit.
     *
     * @param name the name of the table
     * @param rows the value of each key
     */
    static void putTable(@Nonnull final String name, @Nonnull final Map<Integer, Integer> rows) {
        TABLES.put(name, new ConcurrentSkipListMap<>(rows));
        TABLE_LIMITS.remove(name);
    }

    /**
     * Returns the rows of a table, which a test can change between two transactions.
     *
     * @param name the name of the table
     * @return the value of each key, in the order of the keys
     */
    @Nonnull
    static NavigableMap<Integer, Integer> rows(@Nonnull final String name) {
        return Objects.requireNonNull(TABLES.get(name));
    }

    /**
     * Sets the number of rows after which a cursor of a table stops at the scan limit, as a scan stops in a
     * transaction.
     *
     * @param name the name of the table
     * @param limit the number of rows, or {@code null} for no limit
     */
    static void limitTable(@Nonnull final String name, @Nullable final Integer limit) {
        if (limit == null) {
            TABLE_LIMITS.remove(name);
        } else {
            TABLE_LIMITS.put(name, limit);
        }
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

    /**
     * Gives its two arguments as text, separated by a colon, so that a test can compare the results of a stream as
     * text.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite pair(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(arguments.get(0) + ":" + arguments.get(1));
    }

    @Nonnull
    public static CallSite equal(@Nonnull final Specialization specialization) {
        return (execution, arguments) ->
                CompletableFuture.completedFuture(Objects.equals(arguments.get(0), arguments.get(1)));
    }

    /**
     * Gives the call site of each variant of the overloaded test function {@code eq}: whether the two arguments are
     * equal. The variants differ only in their types, so the call site does not depend on the specialization.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite eq(@Nonnull final Specialization specialization) {
        return (execution, arguments) ->
                CompletableFuture.completedFuture(Objects.equals(arguments.get(0), arguments.get(1)));
    }

    /**
     * Gives whether the first argument is greater than the second.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite greater(@Nonnull final Specialization specialization) {
        return (execution, arguments) ->
                CompletableFuture.completedFuture((Integer)arguments.get(0) > (Integer)arguments.get(1));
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
     * Gives the rows of a table, see {@link #putTable}, as a stream of the records
     * {@code record<key: int, value: int>}, in the order of the keys. A cursor reads the rows of the table when it opens, so it sees the changes that a test
     * made before. The continuation of a row is its key, and a cursor from it starts after that key, also if the row
     * is gone, as a scan of the record layer does. If the table has a limit, see {@link #limitTable}, a cursor stops at
     * the scan limit after as many rows, with the continuation that the cursor has after its last row.
     *
     * @param specialization the specialization
     * @return the call site
     */
    @Nonnull
    public static CallSite table(@Nonnull final Specialization specialization) {
        final Type type = CascadesTypeConverter.toCascades(
                ((IStreamType)specialization.reference().type().resultType()).elementType());
        return (execution, arguments) -> {
            final String name = (String)arguments.get(0);
            final StreamValue table = (anExecution, continuation) -> {
                final NavigableMap<Integer, Integer> rows = rows(name);
                final List<Map.Entry<Integer, Integer>> after = ImmutableList.copyOf((continuation == null
                        ? rows
                        : rows.tailMap((int)Tuple.fromBytes(continuation).getLong(0), false)).entrySet());
                final Integer limit = TABLE_LIMITS.get(name);
                final AtomicInteger given = new AtomicInteger();
                final AtomicReference<RecordCursorContinuation> last = new AtomicReference<>(continuation == null
                        ? RecordCursorStartContinuation.START
                        : ByteArrayContinuation.fromNullable(continuation));
                return RecordCursor.fromList(after).mapResult(result -> {
                    if (!result.hasNext()) {
                        return RecordCursorResult.exhausted();
                    }
                    if (limit != null && given.getAndIncrement() == limit) {
                        return RecordCursorResult.withoutNextValue(last.get(),
                                RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
                    }
                    final Map.Entry<Integer, Integer> row = Objects.requireNonNull(result.get());
                    final DynamicMessage.Builder builder =
                            Objects.requireNonNull(specialization.typeRepository().newMessageBuilder(type));
                    builder.setField(builder.getDescriptorForType().getFields().get(0), row.getKey());
                    builder.setField(builder.getDescriptorForType().getFields().get(1), row.getValue());
                    last.set(ByteArrayContinuation.fromNullable(Tuple.from(row.getKey()).pack()));
                    return RecordCursorResult.withNextValue(QueryResult.ofComputed(builder.build()), last.get());
                });
            };
            return CompletableFuture.completedFuture(table);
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

    /**
     * Returns the call site of {@code doubleNaN}, which gives {@link Double#NaN}: FRL-IR has no literal for it.
     */
    @Nonnull
    public static CallSite doubleNaN(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(Double.NaN);
    }

    /**
     * Returns the call site of {@code floatNaN}, which gives {@link Float#NaN}.
     */
    @Nonnull
    public static CallSite floatNaN(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(Float.NaN);
    }

    /**
     * Returns the call site of {@code doubleInfinity}, which gives {@link Double#POSITIVE_INFINITY}.
     */
    @Nonnull
    public static CallSite doubleInfinity(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(Double.POSITIVE_INFINITY);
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
