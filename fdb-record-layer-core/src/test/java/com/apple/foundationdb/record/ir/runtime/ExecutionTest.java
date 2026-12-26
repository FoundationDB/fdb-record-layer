/*
 * ExecutionTest.java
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

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.ir.FrlIrLibrary;
import com.apple.foundationdb.record.ir.FrlIrResources;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.Descriptors;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for execution, see {@link ExecutableProgram#execute} and {@link ExecutableProgram#executeStream}: programs,
 * compiled by lowering, resolution, and linking, run against a record store. Lowering replaces the functions that
 * FRL-IR defines with closures, so a run calls only extern functions and closures. The extern functions are in
 * {@link TestExterns}.
 */
@Tag(Tags.RequiresFDB)
class ExecutionTest extends FDBRecordStoreTestBase {
    /**
     * The package and the extern functions of the test programs. Linking creates call sites only for the extern
     * functions that a program uses.
     */
    private static final String EXTERNS = """
            @java("com.apple.foundationdb.record.ir.runtime") package test.TestExterns
            extern func plus(_ a: int, _ b: int) -> int
            extern func applyTwice(_ f: (int) -> int, _ x: int) -> int
            extern func isPositive(_ x: int) -> boolean
            extern func maybe(_ x: int) -> int?
            extern func later(_ x: int) -> int
            extern func countPresent(_ xs: [int?]) -> int
            extern func typeOf<T>(_ t: meta<T>) -> string
            extern func ints() -> stream<int>
            extern func stopping() -> stream<int>
            extern func limited(_ count: int, _ limit: int) -> stream<int>
            extern func touch(_ x: int)
            extern func failing(_ x: int) -> int
            extern func flowed() -> record<id: int>
            extern func primaryKeyOf<T>(_ value: T) -> bigint?
            extern func table(_ name: string) -> stream<record<key: int, value: int>>
            extern func pair(_ a: int, _ b: int) -> string
            extern func equal(_ a: int, _ b: int) -> boolean
            extern func greater(_ a: int, _ b: int) -> boolean
            @java(class: "com.apple.foundationdb.record.runtime.frlir.Streams")
            extern func withComputed<T, R>(_ element: T, _ computed: R) -> R
            """;

    /**
     * A flat map over the rows of a table, see {@link TestExterns#table}. The inner stream of a row gives the numbers
     * from 1 to the value of the row, because {@code limited(n, 100)} does not stop for such a small {@code n}. Each
     * result is the key of the row and a number of its inner stream. The first argument of the format is the guard
     * keyword with a space, or nothing, and the second argument is the name of the table.
     */
    private static final String FLAT_MAP = """
            let t = stream {
                %sconsume table("%s") {
                    case .value(outer):
                        consume limited(outer.value, 100) {
                            case .value(inner):
                                yield pair(outer.key, inner)
                            case .stopped(reason):
                                yield break reason
                        }
                    case .stopped(reason):
                        yield break reason
                }
            }
            t""";

    /**
     * A streaming aggregation over the rows of a table, see {@link TestExterns#table}: it counts the rows of each
     * value, as {@code aggregate} of the runtime library does. Each result is a value and its count. The value case
     * of the first row of the next group gives the result of the group before. The argument of the format is the name
     * of the table.
     */
    private static final String COUNT_GROUPS = """
            let t = stream {
                consume table("%s") with group: record<value: int, count: int>? = null {
                    case .value(row):
                        if let g = group {
                            if equal(g.value, row.value) {
                                continue (value: g.value, count: plus(g.count, 1))
                            }
                            yield pair(g.value, g.count)
                        }
                        continue (value: row.value, count: 1)
                    case .end:
                        if let g = group {
                            yield pair(g.value, g.count)
                        }
                    case .stopped(reason):
                        yield break reason
                }
            }
            t""";

    @Test
    void executeProgramOfDesignExampleGivesThree() throws Exception {
        // the example of the design: the loop variable a hides the a of the program only in the body of the loop
        assertThat(run(EXTERNS + """
                let a = 1
                let f = { (x: int) -> int in plus(x, a) }
                for a in [10, 20] {
                    let b = applyTwice(f, a)
                }
                plus(a, 2)""")).isEqualTo(3);
    }

    @Test
    void executeExternCallsClosureBack() throws Exception {
        assertThat(run(EXTERNS + """
                let a = 1
                let f = { (x: int) -> int in plus(x, a) }
                applyTwice(f, 10)""")).isEqualTo(12);
    }

    @Test
    void executeClosureReadsItsCapturesNotVariablesOfCaller() throws Exception {
        // the a of f is the a of the program, not the parameter a of g, which calls f
        assertThat(run(EXTERNS + """
                let a = 1
                let f = { (x: int) -> int in plus(x, a) }
                let g = { (a: int) -> int in f(a) }
                g(10)""")).isEqualTo(11);
    }

    @Test
    void executeInnerClosureCopiesCapturesOfOuterClosure() throws Exception {
        assertThat(run(EXTERNS + """
                let a = 1
                let f = { (x: int) in { (y: int) in plus(plus(x, y), a) } }
                let g = f(10)
                g(100)""")).isEqualTo(111);
    }

    @Test
    void executeIfRunsBlockOfCondition() throws Exception {
        assertThat(run(EXTERNS + """
                let sign = { (x: int) -> int in
                    if isPositive(x) {
                        return 1
                    } else {
                        return 0
                    }
                }
                plus(sign(5), plus(sign(-5), sign(7)))""")).isEqualTo(2);
    }

    @Test
    void executeForRunsBodyForEachElementInOrder() throws Exception {
        assertThat(run(EXTERNS + """
                let firstPositive = { (xs: [int]) -> int in
                    for x in xs {
                        if isPositive(x) {
                            return x
                        }
                    }
                    return 0
                }
                plus(firstPositive([-1, -2, 3, 4]), firstPositive([]))""")).isEqualTo(3);
    }

    @Test
    void executeIfLetBindsValueThatIsNotNull() throws Exception {
        assertThat(run(EXTERNS + """
                let orZero = { (x: int?) -> int in
                    if let y = x {
                        return y
                    } else {
                        return 0
                    }
                }
                plus(orZero(maybe(5)), orZero(maybe(-5)))""")).isEqualTo(5);
    }

    @Test
    void executeSwitchRunsCaseOfValueOrDefault() throws Exception {
        assertThat(run(EXTERNS + """
                typealias color = enum<RED = 0, GREEN = 1, BLUE = 2>
                let code = { (c: color) -> int in
                    switch c {
                    case .RED:
                        return 1
                    case .GREEN:
                        return 2
                    default:
                        return 3
                    }
                }
                plus(code(.RED), plus(code(.GREEN), code(.BLUE)))""")).isEqualTo(6);
    }

    @Test
    void executeVariableOfBodyHidesParameterFromNextStatementOn() throws Exception {
        assertThat(run(EXTERNS + """
                let f = { (x: int) -> int in
                    let y = x
                    let x = 2
                    return plus(x, y)
                }
                f(5)""")).isEqualTo(7);
    }

    @Test
    void executeFieldAccessReadsFieldOfRecord() throws Exception {
        assertThat(run(EXTERNS + """
                let r = (id: 1, name: "a", inner: (count: 2))
                plus(r.id, r.inner.count)""")).isEqualTo(3);
        assertThat(run(EXTERNS + "let r = (id: 1, name: \"a\")\nr.name")).isEqualTo("a");
        // a nullable field access gives null for a null record
        assertThat(run(EXTERNS + "let r = #nullable((id: 1))\nr?.id")).isEqualTo(1);
        assertThat(run(EXTERNS + "let r: record<id: int>? = null\nr?.id")).isNull();
    }

    @Test
    void executeRecordThatCameWithQueryResultIsReadAsItsMessage() throws Exception {
        // a field access and a record constructor take the message out of the query result, also in an array
        assertThat(run(EXTERNS + "flowed().id")).isEqualTo(7);
        assertThat(run(EXTERNS + "#nullable(flowed())?.id")).isEqualTo(7);
        assertThat(run(EXTERNS + "(inner: flowed()).inner.id")).isEqualTo(7);
        assertThat(run(EXTERNS + "(items: [flowed(), flowed()]).items[1].id")).isEqualTo(7);
    }

    @Test
    void executeWithComputedKeepsPrimaryKeyOfElement() throws Exception {
        // a projection keeps the primary key of the record that it was computed from, as RecordQueryMapPlan does
        assertThat(run(EXTERNS + """
                let r = flowed()
                let projected = r.withComputed((name: "x"))
                primaryKeyOf(projected)""")).isEqualTo(42L);
        assertThat(run(EXTERNS + "flowed().withComputed((name: \"x\")).name")).isEqualTo("x");
        // a value that did not come from a stream has no parts to keep
        assertThat(run(EXTERNS + "primaryKeyOf(withComputed(3, 4))")).isNull();
    }

    @Test
    void executeArrayHoldsNullElements() throws Exception {
        assertThat(run(EXTERNS + "let xs: [int?] = [1, null, 3]\ncountPresent(xs)")).isEqualTo(2);
        assertThat(run(EXTERNS + "let xs: [int?] = [1, null, 3]\nxs[1]")).isNull();
        assertThat(run(EXTERNS + "let xs: [int?] = [1, null, 3]\nxs[2]")).isEqualTo(3);
    }

    @Test
    void executeSubscriptOutsideOfArrayFails() {
        assertThatThrownBy(() -> run(EXTERNS + "let xs = [1, 2]\nxs[2]")).isInstanceOf(RecordCoreException.class);
    }

    @Test
    void executeMetaTokenIsItsType() throws Exception {
        assertThat(run(EXTERNS + "typeOf(#meta<record<id: int>>())"))
                .isEqualTo(parseType("record<id: int>").toString());
    }

    @Test
    void executeWaitsForFutureThatCompletesLater() throws Exception {
        // later gives its value on another thread, so the run continues in a callback, also in the closure
        assertThat(run(EXTERNS + """
                let a = later(1)
                let f = { (x: int) -> int in plus(later(x), a) }
                f(later(2))""")).isEqualTo(3);
    }

    @Test
    void executeReferenceToFunctionIsItsCallSite() throws Exception {
        assertThat(run(EXTERNS + "let p = plus\np(2, 3)")).isEqualTo(5);
    }

    @Test
    void executeCallOfVoidFunctionGivesNoValue() throws Exception {
        assertThat(run(EXTERNS + "touch(1)")).isNull();
    }

    @Test
    void executeFailingExternFailsRun() {
        assertThatThrownBy(() -> run(EXTERNS + "let a = failing(1)\nplus(a, 1)"))
                .isInstanceOf(RecordCoreException.class)
                .hasMessageContaining("the extern function fails");
    }

    @Test
    void executeStreamOpensNewCursorForEachConsume() throws Exception {
        final ExecutableProgram program = link(EXTERNS + "ints()");
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            final StreamValue stream = (StreamValue)context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                    program.execute(recordStore, EvaluationContext.empty(), ExecuteProperties.SERIAL_EXECUTE));
            final Execution execution =
                    new Execution(program, recordStore, EvaluationContext.empty(), ExecuteProperties.SERIAL_EXECUTE);
            // a stream can be consumed twice, and each consume reads all of its elements
            for (int i = 0; i < 2; i++) {
                final List<QueryResult> results = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                        stream.open(execution, null).asList());
                assertThat(results).extracting(QueryResult::getDatum).containsExactly(1, 2, 3);
            }
        }
    }

    @Test
    void executeStreamGivesValuesOfYieldsInOrder() throws Exception {
        // a stream block reads the variables of the program as captures, and its run waits for a future
        assertThat(elements(EXTERNS + """
                let a = 1
                let t = stream {
                    yield a
                    yield later(2)
                    yield plus(a, 2)
                }
                t""")).containsExactly(1, 2, 3);
    }

    @Test
    void executeStreamYieldsInBodyOfForLoop() throws Exception {
        assertThat(elements(EXTERNS + """
                let t = stream {
                    for x in [1, 2, 3] {
                        yield plus(x, 10)
                    }
                }
                t""")).containsExactly(11, 12, 13);
    }

    @Test
    void executeConsumeRunsValueCaseForEachElementAndThenEnds() throws Exception {
        final List<RecordCursorResult<QueryResult>> results = results(EXTERNS + """
                let t = stream {
                    consume ints() {
                        case .value(x):
                            yield plus(x, 10)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results)).containsExactly(11, 12, 13);
        // without an end case, the end of ints() leaves the loop, and then the block ends, which ends the stream
        final RecordCursorResult<QueryResult> last = results.get(results.size() - 1);
        assertThat(last.getNoNextReason()).isEqualTo(RecordCursor.NoNextReason.SOURCE_EXHAUSTED);
        assertThat(last.getContinuation().isEnd()).isTrue();
    }

    @Test
    void executeConsumeWithStateGivesStateToEndCase() throws Exception {
        assertThat(elements(EXTERNS + """
                let t = stream {
                    consume ints() with total: int = 0 {
                        case .value(x):
                            continue plus(total, x)
                        case .end:
                            yield total
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""")).containsExactly(6);
    }

    @Test
    void executeContinueInBlockOfIfEndsValueCase() throws Exception {
        // the continue in the if ends the block of the if and the value case, and the second continue does not run
        assertThat(elements(EXTERNS + """
                let t = stream {
                    consume ints() with count: int = 0 {
                        case .value(x):
                            if isPositive(plus(x, -1)) {
                                continue plus(count, 1)
                            }
                            continue count
                        case .end:
                            yield count
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""")).containsExactly(2);
    }

    @Test
    void executeStopOfStreamStopsStreamBlockForSameReason() throws Exception {
        // the stopped case binds the reason as a value of the enum of the reasons, and yield break passes it on
        final List<RecordCursorResult<QueryResult>> results = results(EXTERNS + """
                let t = stream {
                    consume stopping() {
                        case .value(x):
                            yield x
                        case .stopped(reason):
                            switch reason {
                            case .SCAN_LIMIT_REACHED:
                                yield 0
                            default:
                                yield -1
                            }
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results)).containsExactly(1, 2, 0);
        // a stop is not the end: a continuation could continue the stream
        final RecordCursorResult<QueryResult> last = results.get(results.size() - 1);
        assertThat(last.getNoNextReason()).isEqualTo(RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
        assertThat(last.getContinuation().isEnd()).isFalse();
    }

    @Test
    void executeYieldBreakWithoutReasonEndsStream() throws Exception {
        // the first yield break ends the stream before the last element of ints()
        final List<RecordCursorResult<QueryResult>> results = results(EXTERNS + """
                let t = stream {
                    consume ints() {
                        case .value(x):
                            yield x
                            if isPositive(plus(x, -1)) {
                                yield break
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results)).containsExactly(1, 2);
        assertThat(results.get(results.size() - 1).getNoNextReason())
                .isEqualTo(RecordCursor.NoNextReason.SOURCE_EXHAUSTED);
        // a stopped case can end the stream instead of passing the stop on; it binds the reason also if no
        // expression reads it
        final List<RecordCursorResult<QueryResult>> ended = results(EXTERNS + """
                let t = stream {
                    consume stopping() {
                        case .value(x):
                            yield x
                        case .stopped(reason):
                            yield break
                    }
                }
                t""");
        assertThat(elements(ended)).containsExactly(1, 2);
        assertThat(ended.get(ended.size() - 1).getNoNextReason())
                .isEqualTo(RecordCursor.NoNextReason.SOURCE_EXHAUSTED);
    }

    @Test
    void executeNestedConsumeRunsInnerStreamForEachOuterElement() throws Exception {
        // the inner stream block is created in the value case for each outer element, and captures it
        assertThat(elements(EXTERNS + """
                let t = stream {
                    consume ints() {
                        case .value(x):
                            let inner = stream {
                                yield x
                                yield plus(x, 10)
                            }
                            consume inner {
                                case .value(y):
                                    yield y
                                case .stopped(reason):
                                    yield break reason
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""")).containsExactly(1, 11, 2, 12, 3, 13);
    }

    @Test
    void executeStreamBlockConsumedTwiceRunsTwice() throws Exception {
        assertThat(elements(EXTERNS + """
                let s = stream {
                    yield 1
                    yield 2
                }
                let t = stream {
                    consume s {
                        case .value(x):
                            yield x
                        case .stopped(reason):
                            yield break reason
                    }
                    consume s {
                        case .value(x):
                            yield plus(x, 10)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""")).containsExactly(1, 2, 11, 12);
    }

    @Test
    void executeYieldKeepsQueryResultOfRecordElement() throws Exception {
        // a consume binds a record that came with a primary key as its query result, so a yield of the record keeps
        // the primary key, and so does withComputed; a new record has none. All yields give a record<id: int>, the
        // element type of the stream.
        final List<RecordCursorResult<QueryResult>> results = results(EXTERNS + """
                let s = stream {
                    yield flowed()
                }
                let t = stream {
                    consume s {
                        case .value(r):
                            yield r
                            yield r.withComputed((id: 8))
                            yield (id: r.id)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        final List<Long> primaryKeys = new ArrayList<>();
        for (final RecordCursorResult<QueryResult> result : results.subList(0, results.size() - 1)) {
            final Tuple primaryKey = Objects.requireNonNull(result.get()).getPrimaryKey();
            primaryKeys.add(primaryKey == null ? null : primaryKey.getLong(0));
        }
        assertThat(primaryKeys).containsExactly(42L, 42L, null);
    }

    @Test
    void executeStreamResumesAfterEveryResult() throws Exception {
        // each program puts the yields at other places on the path of a run: in the body, in a branch of an if, an if
        // let, and a switch, in a for loop, in the cases of a consume, and in an inner stream block
        final List<String> streams = ImmutableList.of("""
                let a = 1
                let t = stream {
                    yield a
                    let b = plus(a, 1)
                    yield b
                    yield plus(b, 1)
                }
                t""", """
                let t = stream {
                    for x in [-1, 2, 3] {
                        if let m = maybe(x) {
                            yield m
                            yield plus(m, 100)
                        } else {
                            yield 0
                        }
                        if isPositive(plus(x, -2)) {
                            yield 50
                        }
                    }
                }
                t""", """
                typealias color = enum<RED = 0, GREEN = 1>
                let red: color = .RED
                let green: color = .GREEN
                let t = stream {
                    for c in [red, green, red] {
                        switch c {
                        case .RED:
                            yield 1
                            yield 2
                        default:
                            yield 3
                        }
                    }
                }
                t""", """
                let t = stream {
                    consume ints() {
                        case .value(x):
                            let inner = stream {
                                yield x
                                yield plus(x, 10)
                            }
                            consume inner {
                                case .value(y):
                                    yield y
                                case .stopped(reason):
                                    yield break reason
                            }
                            yield plus(x, 20)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""", """
                let t = stream {
                    consume ints() with group: record<n: int, sum: int>? = null {
                        case .value(x):
                            if let g = group {
                                yield g.sum
                                continue (n: plus(g.n, 1), sum: plus(g.sum, x))
                            }
                            continue (n: 1, sum: x)
                        case .end:
                            if let g = group {
                                yield g.n
                                yield g.sum
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""", """
                let s = stream {
                    yield 1
                    yield 2
                }
                let t = stream {
                    consume s {
                        case .value(x):
                            yield x
                        case .stopped(reason):
                            yield break reason
                    }
                    consume s {
                        case .value(x):
                            yield plus(x, 10)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        for (final String stream : streams) {
            assertResumesAfterEveryResult(link(EXTERNS + stream));
        }
    }

    @Test
    void executeStreamResumesAfterEveryStopOfItsInput() throws Exception {
        // limited(7, k) stops after every k elements of a cursor; the stopped case passes the stop on, and a resume
        // from the stop pulls the input again after its last element, with the state of the consume
        for (int limit = 1; limit <= 8; limit++) {
            final ExecutableProgram program = link(EXTERNS + """
                    let t = stream {
                        consume limited(7, %d) with total: int = 0 {
                            case .value(x):
                                yield plus(total, x)
                                continue plus(total, x)
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                    t""".formatted(limit));
            final List<Object> elements = new ArrayList<>();
            int stops = 0;
            byte[] continuation = null;
            while (true) {
                final List<RecordCursorResult<QueryResult>> results = results(program, continuation);
                elements.addAll(elements(results));
                final RecordCursorResult<QueryResult> last = results.get(results.size() - 1);
                if (last.getNoNextReason().isSourceExhausted()) {
                    break;
                }
                assertThat(last.getNoNextReason()).isEqualTo(RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
                continuation = last.getContinuation().toBytes();
                stops++;
            }
            assertThat(elements).as("limit %d", limit).containsExactly(1, 3, 6, 10, 15, 21, 28);
            assertThat(stops).as("limit %d", limit).isEqualTo((7 + limit - 1) / limit - 1);
        }
    }

    @Test
    void executeStreamResumesFromContinuationOfStopInInnerStream() throws Exception {
        // the inner stream stops; the resume reads the element of the outer consume again, builds the inner stream
        // again, and continues it after its stop
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    consume ints() {
                        case .value(x):
                            consume limited(3, 2) {
                                case .value(y):
                                    yield plus(x, plus(y, y))
                                case .stopped(reason):
                                    yield break reason
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        final List<Object> elements = new ArrayList<>();
        byte[] continuation = null;
        do {
            final List<RecordCursorResult<QueryResult>> results = results(program, continuation);
            elements.addAll(elements(results));
            final RecordCursorResult<QueryResult> last = results.get(results.size() - 1);
            continuation = last.getNoNextReason().isSourceExhausted() ? null : last.getContinuation().toBytes();
        } while (continuation != null);
        assertThat(elements).containsExactly(3, 5, 7, 4, 6, 8, 5, 7, 9);
    }

    @Test
    void executeResumeFinishesValueCaseWithElementOfContinuation() throws Exception {
        // A continuation of a place in a value case holds the element of the case. A resume finishes the case with
        // that element, and then reads the element after it. Here the first row is deleted after the first result.
        // The resume does not read the first row again. It runs the rest of the case of the first row with the row
        // from the continuation, so the first row gets a number. Then the resume reads the second row, which gets the
        // next number. If the resume read the element at the old place again, it would find the second row there. It
        // would then run the rest of the case of the first row with the second row, and the second row would give no
        // result.
        TestExterns.putTable("numbers", ImmutableMap.of(1, 10, 2, 20, 3, 30));
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    consume table("numbers") with n: int = 0 {
                        case .value(row):
                            yield pair(row.key, n)
                            continue plus(n, 1)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        final byte[] continuation = continuationAfter(program, 0);
        TestExterns.rows("numbers").remove(1);
        assertThat(elements(results(program, continuation))).containsExactly("2:1", "3:2");
    }

    @Test
    void executeResumeAfterGroupDoesNotGiveGroupAgainAtEnd() throws Exception {
        // The first result is the group of 7. The value case of row 3, the first row of the group of 8, gives it. A
        // continuation after the result holds row 3. Row 3 is then deleted, so the table has no row after the old
        // place of row 3. The resume finishes the case of row 3 with the row from the continuation, so the state is
        // the group of 8. Then the end case gives that group. The group still counts row 3, because the case of row 3
        // ran to its end. If the resume read the element at the old place again, it would find the end there. The end
        // case would then run with the state of the continuation, and give the group of 7 a second time.
        TestExterns.putTable("groups at end", ImmutableMap.of(1, 7, 2, 7, 3, 8));
        final ExecutableProgram program = link(EXTERNS + COUNT_GROUPS.formatted("groups at end"));
        assertThat(elements(results(program))).containsExactly("7:2", "8:1");
        final byte[] continuation = continuationAfter(program, 0);
        TestExterns.rows("groups at end").remove(3);
        assertThat(elements(results(program, continuation))).containsExactly("8:1");
    }

    @Test
    void executeResumeAfterGroupDoesNotGiveGroupAgainAfterStop() throws Exception {
        // As before, a continuation after the group of 7 holds row 3. In the transaction of the resume, the table
        // stops at once, before it gives a row. The resume finishes the case of row 3 with the row from the
        // continuation, so the state is the group of 8 when the table stops. The next resume continues that group. If
        // the resume read row 3 again, the stop would come in place of row 3. The stopped case would then keep the
        // state of the continuation, the group of 7, and the next resume would give it a second time.
        TestExterns.putTable("groups after stop", ImmutableMap.of(1, 7, 2, 7, 3, 8, 4, 8));
        final ExecutableProgram program = link(EXTERNS + COUNT_GROUPS.formatted("groups after stop"));
        final byte[] continuation = continuationAfter(program, 0);
        TestExterns.limitTable("groups after stop", 0);
        final List<RecordCursorResult<QueryResult>> stopped = results(program, continuation);
        assertThat(elements(stopped)).isEmpty();
        assertThat(stopped.get(0).getNoNextReason()).isEqualTo(RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
        TestExterns.limitTable("groups after stop", null);
        assertThat(elements(results(program, stopped.get(0).getContinuation().toBytes()))).containsExactly("8:2");
    }

    @Test
    void executeResumeContinuesForLoopOverArrayOfStoredElement() throws Exception {
        // The value case yields in a for loop, so one row gives three results. A continuation in the loop holds the
        // row in the frame of the value case, and the index of the next iteration in the frame of the loop. Row 20
        // then changes. The resume finishes the case with the row from the continuation. The loop computes its array
        // again from that row, so the array is the same as before the change, and the index is valid in it. If the
        // resume read row 20 again, the array would come from the new row, and the rest of the loop would give the
        // numbers of the new row after the first number of the old row.
        TestExterns.putTable("loop rows", ImmutableMap.of(10, 1, 20, 2, 30, 3));
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    consume table("loop rows") {
                        case .value(row):
                            for n in [row.value, plus(row.value, 10), plus(row.value, 20)] {
                                yield pair(row.key, n)
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results(program)))
                .containsExactly("10:1", "10:11", "10:21", "20:2", "20:12", "20:22", "30:3", "30:13", "30:23");
        final byte[] continuation = continuationAfter(program, 3);
        TestExterns.rows("loop rows").put(20, 5);
        assertThat(elements(results(program, continuation)))
                .containsExactly("20:12", "20:22", "30:3", "30:13", "30:23");
    }

    @Test
    void executeResumeFinishesEveryValueCaseOnPathWithItsStoredElement() throws Exception {
        // Three consumes are nested. A continuation in the inner stream holds the element of each value case that has
        // started: the outer row and the middle row. The case of the inner consume has ended, so the continuation
        // holds only the place after its last element. Middle row 20 is then deleted. The resume finishes the outer
        // case with the stored outer row, and the middle case with the stored middle row. So the inner stream gives
        // the rest of the numbers of row 20. Then the middle consume reads the row after the old place of row 20. For
        // the next outer row, the middle consume reads its table from the start, so it does not see row 20. With a
        // guarded middle consume, the comparison fails, and the rest of the results of row 20 are dropped.
        final String nested = """
                let t = stream {
                    consume table("%s") {
                        case .value(outer):
                            %sconsume table("%s") {
                                case .value(middle):
                                    consume limited(middle.value, 100) {
                                        case .value(inner):
                                            yield pair(plus(outer.key, middle.key), inner)
                                        case .stopped(reason):
                                            yield break reason
                                    }
                                case .stopped(reason):
                                    yield break reason
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""";
        TestExterns.putTable("nested outer", ImmutableMap.of(100, 0, 200, 0));
        TestExterns.putTable("nested middle", ImmutableMap.of(10, 2, 20, 3, 30, 2));
        final ExecutableProgram unguarded = link(EXTERNS + nested.formatted("nested outer", "", "nested middle"));
        assertThat(elements(results(unguarded))).containsExactly("110:1", "110:2", "120:1", "120:2", "120:3",
                "130:1", "130:2", "210:1", "210:2", "220:1", "220:2", "220:3", "230:1", "230:2");
        final byte[] afterUnguarded = continuationAfter(unguarded, 2);
        TestExterns.rows("nested middle").remove(20);
        assertThat(elements(results(unguarded, afterUnguarded))).containsExactly("120:2", "120:3", "130:1", "130:2",
                "210:1", "210:2", "230:1", "230:2");
        TestExterns.putTable("guarded nested outer", ImmutableMap.of(100, 0, 200, 0));
        TestExterns.putTable("guarded nested middle", ImmutableMap.of(10, 2, 20, 3, 30, 2));
        final ExecutableProgram guarded =
                link(EXTERNS + nested.formatted("guarded nested outer", "guarded ", "guarded nested middle"));
        final byte[] afterGuarded = continuationAfter(guarded, 2);
        TestExterns.rows("guarded nested middle").remove(20);
        assertThat(elements(results(guarded, afterGuarded))).containsExactly("130:1", "130:2", "210:1", "210:2",
                "230:1", "230:2");
    }

    @Test
    void executeConsumeWithoutGuardFinishesInnerResultsOfDeletedElement() throws Exception {
        // A continuation after the first inner result of row 20 holds row 20. Row 20 is then deleted. A consume
        // without the guard does not read the row again. It finishes the case of row 20 with the row from the
        // continuation, so the rest of the inner results of row 20 come from that old copy. If the resume read the
        // element at the old place again, it would find row 30 there. It would then continue the inner stream of row
        // 30 after the place of the continuation in the inner stream of row 20, so the first inner result of row 30
        // would be lost. RecordQueryFlatMapPlan does that, because it gives flatMapPipelined no check function.
        final ExecutableProgram program = flatMap("", "unguarded deleted outer row");
        final byte[] continuation = continuationAfter(program, 2);
        TestExterns.rows("unguarded deleted outer row").remove(20);
        assertThat(elements(results(program, continuation))).containsExactly("20:2", "20:3", "30:1", "30:2");
    }

    @Test
    void executeGuardedConsumeDropsInnerResultsOfDeletedOrChangedElement() throws Exception {
        // A guarded consume reads the row at its old place again, and compares it with the row of the continuation.
        // If the row is gone, the next row is there instead. If the row changed, its new version is there. In both
        // cases, the rest of the inner results of row 20 are dropped, as FlatMapPipelinedCursor drops them with a
        // check function. The flat map then continues with the row after the old place of row 20. So the new version
        // of a changed row gives no results either.
        final ExecutableProgram deleted = flatMap("guarded ", "deleted outer row");
        final byte[] afterDeleted = continuationAfter(deleted, 2);
        TestExterns.rows("deleted outer row").remove(20);
        assertThat(elements(results(deleted, afterDeleted))).containsExactly("30:1", "30:2");
        final ExecutableProgram changed = flatMap("guarded ", "changed outer row");
        final byte[] afterChanged = continuationAfter(changed, 2);
        TestExterns.rows("changed outer row").put(20, 5);
        assertThat(elements(results(changed, afterChanged))).containsExactly("30:1", "30:2");
    }

    @Test
    void executeGuardedConsumeContinuesInnerResultsOfSameElement() throws Exception {
        // The row at the old place is row 20 as the continuation holds it, so the comparison succeeds, and the inner
        // stream continues. A change of another row does not affect the comparison. Without changes, a guarded consume
        // resumes after every result as a consume without the guard does.
        final ExecutableProgram program = flatMap("guarded ", "same outer row");
        final byte[] continuation = continuationAfter(program, 2);
        TestExterns.rows("same outer row").put(30, 1);
        assertThat(elements(results(program, continuation))).containsExactly("20:2", "20:3", "30:1");
        assertResumesAfterEveryResult(flatMap("guarded ", "unchanged outer rows"));
    }

    @Test
    void executeGuardedConsumeMissesElementInsertedBeforeElementOfContinuation() throws Exception {
        // The guard compares only the first row that it reads at the old place. Row 15 is inserted before row 20, so
        // the resume reads row 15, and the comparison fails, although row 20 did not change. The rest of the inner
        // results of row 20 are dropped. Row 15 gives no results, because the flat map continues after the old place
        // of row 20. FlatMapPipelinedCursor runs the inner stream of an inserted row instead, and continues the old
        // inner stream when the old row comes.
        final ExecutableProgram program = flatMap("guarded ", "inserted outer row");
        final byte[] continuation = continuationAfter(program, 2);
        TestExterns.rows("inserted outer row").put(15, 1);
        assertThat(elements(results(program, continuation))).containsExactly("30:1", "30:2");
    }

    @Test
    void executeGuardedConsumeStopsAtOnceIfInputStopsBeforeElement() throws Exception {
        // In the transaction of the resume, the table stops at once, before it gives row 20 again. So the guarded
        // consume cannot compare. The stream stops at once, with the continuation that it resumed from, so that a
        // later resume compares again. That resume finds row 20 unchanged, and continues its inner stream.
        final ExecutableProgram program = flatMap("guarded ", "stopping outer row");
        final byte[] continuation = continuationAfter(program, 2);
        TestExterns.limitTable("stopping outer row", 0);
        final List<RecordCursorResult<QueryResult>> stopped = results(program, continuation);
        assertThat(stopped).hasSize(1);
        assertThat(stopped.get(0).getNoNextReason()).isEqualTo(RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
        assertThat(stopped.get(0).getContinuation().toBytes()).isEqualTo(continuation);
        TestExterns.limitTable("stopping outer row", null);
        assertThat(elements(results(program, continuation))).containsExactly("20:2", "20:3", "30:1", "30:2");
    }

    @Test
    void executeGuardedConsumeRunsRestOfCaseOfChangedElementWithoutResults() throws Exception {
        // Each row gives two results, and the state counts the rows. A continuation after the first result of row 2
        // holds row 2. Row 2 then changes. The guarded consume drops the second result of row 2, a yield of the case
        // itself. The rest of the case still runs, with the row from the continuation, so the state counts row 2, and
        // row 3 gets the number 2. Without the guard, the second result of row 2 comes from the old copy.
        final String numbered = """
                let t = stream {
                    %sconsume table("%s") with n: int = 0 {
                        case .value(row):
                            yield pair(row.key, n)
                            yield pair(row.key, plus(n, 100))
                            continue plus(n, 1)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""";
        TestExterns.putTable("numbered guarded", ImmutableMap.of(1, 0, 2, 0, 3, 0));
        final ExecutableProgram guarded = link(EXTERNS + numbered.formatted("guarded ", "numbered guarded"));
        assertThat(elements(results(guarded))).containsExactly("1:0", "1:100", "2:1", "2:101", "3:2", "3:102");
        final byte[] afterGuarded = continuationAfter(guarded, 2);
        TestExterns.rows("numbered guarded").put(2, 1);
        assertThat(elements(results(guarded, afterGuarded))).containsExactly("3:2", "3:102");
        TestExterns.putTable("numbered unguarded", ImmutableMap.of(1, 0, 2, 0, 3, 0));
        final ExecutableProgram unguarded = link(EXTERNS + numbered.formatted("", "numbered unguarded"));
        final byte[] afterUnguarded = continuationAfter(unguarded, 2);
        TestExterns.rows("numbered unguarded").put(2, 1);
        assertThat(elements(results(unguarded, afterUnguarded))).containsExactly("2:101", "3:2", "3:102");
    }

    @Test
    void executeStreamFromContinuationOfOtherStreamBlockFails() throws Exception {
        final byte[] continuation = continuationAfter(link(EXTERNS + "let t = stream {\n    yield 1\n    yield 2\n}\nt"), 0);
        assertThatThrownBy(() -> results(link(EXTERNS + "let t = stream {\n    yield 3\n    yield 4\n}\nt"),
                continuation)).isInstanceOf(RecordCoreException.class);
    }

    @Test
    void executeStreamFailsIfStreamBlockFails() {
        assertThatThrownBy(() -> results(EXTERNS + """
                let t = stream {
                    yield 1
                    yield failing(2)
                }
                t""")).isInstanceOf(RecordCoreException.class)
                .hasMessageContaining("the extern function fails");
    }

    @Test
    void executeStreamOfProgramWithoutStreamFails() {
        assertThatThrownBy(() -> results(EXTERNS + "plus(1, 2)")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void executeCallOfFunctionRunsItsBody() throws Exception {
        assertThat(run(EXTERNS + """
                func addOne(x: int) -> int {
                    let one = 1
                    return plus(x, one)
                }
                addOne(x: 5)""")).isEqualTo(6);
    }

    @Test
    void executeGenericFunctionWithEarlyReturnGivesValueOfItsReturn() throws Exception {
        assertThat(run(EXTERNS + """
                func pick<T>(c: boolean, a: T, b: T) -> T {
                    if c {
                        return a
                    }
                    return b
                }
                pick(c: isPositive(1), a: "first", b: "second")""")).isEqualTo("first");
    }

    @Test
    void executeFunctionReadsVariableOfItsDefinitionWhereCallHidesItsName() throws Exception {
        // in the loop, the x of the loop hides the x of the program, but f reads the x of the program
        assertThat(elements(EXTERNS + """
                let x = 1
                func f() -> int { x }
                let t = stream {
                    for x in [10, 20] {
                        yield plus(x, f())
                    }
                }
                t""")).containsExactly(11, 21);
    }

    @Test
    void executeFunctionAsValueIsClosure() throws Exception {
        assertThat(run(EXTERNS + """
                func twice(x: int) -> int { plus(x, x) }
                applyTwice(twice, 3)""")).isEqualTo(12);
    }

    @Test
    void executeGenericFunctionOfStreamsWithClosure() throws Exception {
        assertThat(elements(EXTERNS + """
                func mapAll<T, R>(upstream: stream<T>, result: (T) -> R) -> stream<R> {
                    stream {
                        consume upstream {
                            case .value(next):
                                yield result(next)
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }
                mapAll(upstream: ints(), result: { x in plus(x, 10) })""")).containsExactly(11, 12, 13);
    }

    @Test
    void executeCallWithoutValueAtEndOfProgramGivesNoValue() throws Exception {
        // the inlined body ends with an expression with a value, which must not become the value of the program
        assertThat(run(EXTERNS + "func discard(x: int) { plus(x, 1) }\ndiscard(x: 2)")).isNull();
    }

    @Test
    void executeWithAndWithoutInliningGivesSameValues() throws Exception {
        final List<String> programs = ImmutableList.of(
                "func addOne(x: int) -> int {\n    let one = 1\n    return plus(x, one)\n}\n"
                        + "plus(addOne(x: 1), addOne(x: 2))",
                "func pick(c: boolean, a: int, b: int) -> int {\n    if c {\n        return a\n    }\n    return b\n}\n"
                        + "plus(pick(c: isPositive(1), a: 1, b: 2), pick(c: isPositive(-1), a: 10, b: 20))",
                "func twice(x: int) -> int { plus(x, x) }\nlet f = { (y: int) -> int in twice(x: twice(x: y)) }\n"
                        + "applyTwice(f, 1)",
                "let one = 1\nlet addOne = { (x: int) -> int in plus(x, one) }\naddOne(addOne(1))",
                "func applyTo(f: (int) -> int, x: int) -> int { f(x) }\n"
                        + "let addTen = { (y: int) -> int in plus(y, 10) }\n"
                        + "plus(applyTo(f: addTen, x: 1), applyTo(f: { (y: int) -> int in plus(y, 100) }, x: 2))");
        for (final String program : programs) {
            final Object inlined = run(EXTERNS + program);
            assertThat(inlined).isNotNull();
            assertThat(runWithoutInlining(EXTERNS + program)).isEqualTo(inlined);
        }
        // a stream block that calls a function, and one that calls the closure of a let; in both, the variable of the
        // for loop hides the x that the function or the closure reads
        final List<String> streams = ImmutableList.of(
                "let x = 1\nfunc f(y: int) -> int { plus(x, y) }\n"
                        + "let t = stream {\n    for x in [10, 20] {\n        yield f(y: x)\n    }\n}\nt",
                "let x = 1\nlet f = { (y: int) -> int in plus(x, y) }\n"
                        + "let t = stream {\n    for x in [10, 20] {\n        yield f(x)\n    }\n}\nt");
        for (final String stream : streams) {
            assertThat(elements(EXTERNS + stream)).containsExactly(11, 21);
            assertThat(elements(results(linkWithoutInlining(EXTERNS + stream)))).containsExactly(11, 21);
        }
    }

    @Test
    void executeScriptCallsFunctionsOfLibrary(@TempDir final Path scripts) throws Exception {
        // a script of the package test.TestExterns, in the directory of that package, with the functions on streams
        // of the runtime library
        final Path script = scripts.resolve("test").resolve("TestExterns").resolve("streams.frlir");
        Files.createDirectories(script.getParent());
        Files.writeString(script, """
                @java("com.apple.foundationdb.record.ir.runtime") package test.TestExterns

                import com.apple.foundationdb.record.runtime.frlir.Streams.*

                extern func plus(_ a: int, _ b: int) -> int
                extern func isPositive(_ x: int) -> boolean
                extern func ints() -> stream<int>

                ints().filter { x in isPositive(plus(x, -1)) }
                        .map { x in plus(x, 10) }
                        .flatmap { y in explode([y, plus(y, 100)]) }""");
        final FrlIrLibrary library = FrlIrResources.runtimeLibrary();
        final IProgramFragment program = library.checkScripts(scripts).get(Path.of("test/TestExterns/streams.frlir"));
        final ExecutableProgram executable = ExecutableProgram.link(Resolution.resolve(Lowering.lower(program)));
        assertThat(elements(results(executable))).containsExactly(12, 112, 13, 113);
        // the inlined operators of the library resume too: filter, map, and flatmap with explode as its inner stream
        assertResumesAfterEveryResult(executable);
    }

    @Test
    void executeValueOfSubtypeWhereSupertypeIsExpectedGivesValue() throws Exception {
        // a value of a type that is not nullable is also a value of the nullable version of the type, and nothing
        // converts it: here as the argument of a closure
        assertThat(run("""
                let a = 1
                let f = { (p: int?) -> int? in p }
                f(a)""")).isEqualTo(1);
        // a record of a subtype in a field of a record type with nullable fields: building the outer record copies the
        // inner record into the descriptor of the field type, also with its nested record
        assertThat(run("""
                let inner: record<x: int, m: record<y: int>> = (x: 1, m: (y: 2))
                let outer: record<n: record<x: int?, m: record<y: int>>> = (n: inner)
                outer.n.m.y""")).isEqualTo(2);
        // the state is an int? whose initial value is an int, and it is null after the first element; a resume after
        // the second result decodes that null in the type of the state
        final ExecutableProgram stream = link("""
                let a = 1
                let s = stream {
                    yield 10
                    yield 20
                    yield 30
                }
                stream {
                    consume s with n: int? = a {
                        case .value(v):
                            if let m = n {
                                yield m
                            } else {
                                yield 0
                            }
                            continue null
                        case .stopped(reason):
                            yield break reason
                    }
                }""");
        assertThat(elements(results(stream))).containsExactly(1, 0, 0);
        assertResumesAfterEveryResult(stream);
    }

    @Test
    void executeProgramWithVarsAndWhileLoop() throws Exception {
        // The loop counts i from 1 to 4. A continue skips 2, and a break leaves the loop at 4, so the total is 1 + 3.
        assertThat(run(EXTERNS + """
                var i = 0
                var total = 0
                while greater(5, i) {
                    i = plus(i, 1)
                    if equal(i, 2) {
                        continue
                    }
                    if equal(i, 4) {
                        break
                    }
                    total = plus(total, i)
                }
                total""")).isEqualTo(4);
    }

    @Test
    void executeBreakAndContinueInForLoopAndConsume() throws Exception {
        // In the for loop, a continue skips 2 and a break leaves the loop at 4. In the consume, a continue skips row
        // 20, and a break at row 40 leaves the loop without its end case, so 99 never comes. The stream block then
        // continues after the consume.
        TestExterns.putTable("break rows", ImmutableMap.of(10, 1, 20, 2, 30, 3, 40, 4, 50, 5));
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    for x in [1, 2, 3, 4] {
                        if equal(x, 2) {
                            continue
                        }
                        if equal(x, 4) {
                            break
                        }
                        yield x
                    }
                    consume table("break rows") {
                        case .value(row):
                            if equal(row.key, 20) {
                                continue
                            }
                            if equal(row.key, 40) {
                                break
                            }
                            yield row.value
                        case .end:
                            yield 99
                        case .stopped(reason):
                            yield break reason
                    }
                    yield 100
                }
                t""");
        assertThat(elements(results(program))).containsExactly(1, 3, 1, 3, 100);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeStreamWithVarsResumesAfterEveryResult() throws Exception {
        // The loop yields in its body, so a continuation is in a run of the body. The vars have new values after
        // each yield. A resume takes the values of the vars from the continuation, so it continues the sums.
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    var sum = 0
                    var count = 0
                    while greater(3, count) {
                        count = plus(count, 1)
                        sum = plus(sum, count)
                        yield pair(count, sum)
                    }
                    yield pair(99, sum)
                }
                t""");
        assertThat(elements(results(program))).containsExactly("1:1", "2:3", "3:6", "99:6");
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeResumeComputesLetWithValueOfVarAtLet() throws Exception {
        // The let reads x before x gets a new value. A resume computes the let again, so it needs the value of x at
        // the let, 1, not the value at the position, 2. The continuation holds the value that the let read.
        TestExterns.putTable("let inputs", ImmutableMap.of(10, 1, 20, 2, 30, 3));
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    var x = 1
                    let a = x
                    x = 2
                    consume table("let inputs") {
                        case .value(row):
                            yield pair(a, x)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results(program))).containsExactly("1:2", "1:2", "1:2");
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeResumeOpensStreamWithValueOfVarAtConsume() throws Exception {
        // The stream of the consume reads n, and the value case gives n new values. The stream gives the numbers 1 and
        // 2, since n is 2 at the consume. A resume opens the stream again, so it needs the value of n at the consume.
        // With the value at the position, the stream would give the numbers from 1 to 3, and the resume would give a
        // third result.
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    var n = 2
                    consume limited(n, 100) {
                        case .value(i):
                            n = plus(n, 1)
                            yield pair(i, n)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results(program))).containsExactly("1:3", "2:4");
        assertResumesAfterEveryResult(program);
    }

    /**
     * The scan of the distinct prefixes of a table, as an index with partitions needs it: a loop that reads the first
     * row whose value is greater than the last prefix, until there is none. Each run of the loop creates a new stream
     * that reads the table, as a skip scan opens a new scan for each prefix. The values of the rows are the prefixes:
     * the rows of a prefix follow each other.
     */
    private static final String DISTINCT_PREFIXES = """
            let t = stream {
                var after = 0
                var found = true
                while found {
                    found = false
                    let bound = after
                    let probe = stream {
                        consume table("%s") {
                            case .value(row):
                                if greater(row.value, bound) {
                                    yield row.value
                                    yield break
                                }
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                    consume probe {
                        case .value(prefix):
                            yield prefix
                            after = prefix
                            found = true
                        case .stopped(reason):
                            yield break reason
                    }
                }
            }
            t""";

    @Test
    void executeDistinctPrefixesResumesAfterEveryResult() throws Exception {
        // The probe is a stream block that captures bound, a let that reads the var after. A resume computes bound again
        // with the value that after had when the run of the loop started.
        TestExterns.putTable("prefix rows", ImmutableMap.of(1, 1, 2, 1, 3, 2, 4, 3, 5, 3));
        final ExecutableProgram program = link(EXTERNS + DISTINCT_PREFIXES.formatted("prefix rows"));
        assertThat(elements(results(program))).containsExactly(1, 2, 3);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeDistinctPrefixesResumesAfterStopsOfProbe() throws Exception {
        // Each cursor on the table stops after two rows. So the probe for the prefix after 1 stops at the second row of
        // prefix 1, and the stream stops with it. A resume continues the probe of the same run of the loop, with the
        // same bound, and the next cursor on the table finds prefix 2. The resumes together give each prefix once.
        TestExterns.putTable("stopping prefix rows", ImmutableMap.of(1, 1, 2, 1, 3, 2, 4, 3, 5, 3));
        TestExterns.limitTable("stopping prefix rows", 2);
        try {
            final ExecutableProgram program = link(EXTERNS + DISTINCT_PREFIXES.formatted("stopping prefix rows"));
            final List<Object> prefixes = new ArrayList<>();
            byte[] continuation = null;
            int stops = 0;
            while (true) {
                final List<RecordCursorResult<QueryResult>> results = results(program, continuation);
                prefixes.addAll(elements(results));
                final RecordCursorResult<QueryResult> last = results.get(results.size() - 1);
                if (last.getNoNextReason().isSourceExhausted()) {
                    break;
                }
                assertThat(last.getNoNextReason()).isEqualTo(RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
                assertThat(++stops).as("the number of stops").isLessThan(10);
                continuation = last.getContinuation().toBytes();
            }
            assertThat(prefixes).containsExactly(1, 2, 3);
            assertThat(stops).isPositive();
        } finally {
            TestExterns.limitTable("stopping prefix rows", null);
        }
    }

    /**
     * The counts of the groups of rows with equal values, in the form of the function aggregate of the runtime
     * library: a var holds the group in progress. An element of another group first starts the next group, and then
     * the case yields the old group. The yield is the last statement of the case, so a continuation after it holds
     * the next group in the var, and not the element. The library cannot run aggregate itself yet, since the extern
     * function sameGroup has no Java side.
     */
    private static final String COUNT_GROUPS_WITH_VAR = """
            let t = stream {
                var group: record<value: int, count: int>? = null
                consume table("%s") {
                    case .value(row):
                        if let g = group {
                            if equal(g.value, row.value) {
                                group = (value: g.value, count: plus(g.count, 1))
                            } else {
                                group = (value: row.value, count: 1)
                                yield pair(g.value, g.count)
                            }
                        } else {
                            group = (value: row.value, count: 1)
                        }
                    case .end:
                        if let g = group {
                            yield pair(g.value, g.count)
                        }
                    case .stopped(reason):
                        yield break reason
                }
            }
            t""";

    @Test
    void executeGroupsWithVarResumeAfterEveryResult() throws Exception {
        TestExterns.putTable("var groups", ImmutableMap.of(1, 7, 2, 7, 3, 8, 4, 8, 5, 9));
        final ExecutableProgram program = link(EXTERNS + COUNT_GROUPS_WITH_VAR.formatted("var groups"));
        assertThat(elements(results(program))).containsExactly("7:2", "8:2", "9:1");
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeResumeAfterGroupWithVarDoesNotGiveGroupAgainAtEnd() throws Exception {
        // As for the consume with a state: the case of row 3 gives the group of 7. A continuation after the result holds
        // the group of 8 in the var. Row 3 is then deleted. The resume pulls the result after the old place of row 3,
        // the end, and the end case gives the group of 8, which still counts row 3.
        TestExterns.putTable("var groups at end", ImmutableMap.of(1, 7, 2, 7, 3, 8));
        final ExecutableProgram program = link(EXTERNS + COUNT_GROUPS_WITH_VAR.formatted("var groups at end"));
        assertThat(elements(results(program))).containsExactly("7:2", "8:1");
        final byte[] continuation = continuationAfter(program, 0);
        TestExterns.rows("var groups at end").remove(3);
        assertThat(elements(results(program, continuation))).containsExactly("8:1");
    }

    @Test
    void executeResumeAfterGroupWithVarDoesNotGiveGroupAgainAfterStop() throws Exception {
        // A continuation after the group of 7 holds the group of 8 in the var. In the transaction of the resume, the
        // table stops at once, so the continuation of the stop holds the group of 8 too. The next resume continues that
        // group with row 4.
        TestExterns.putTable("var groups after stop", ImmutableMap.of(1, 7, 2, 7, 3, 8, 4, 8));
        final ExecutableProgram program = link(EXTERNS + COUNT_GROUPS_WITH_VAR.formatted("var groups after stop"));
        final byte[] continuation = continuationAfter(program, 0);
        TestExterns.limitTable("var groups after stop", 0);
        final List<RecordCursorResult<QueryResult>> stopped;
        try {
            stopped = results(program, continuation);
        } finally {
            TestExterns.limitTable("var groups after stop", null);
        }
        assertThat(elements(stopped)).isEmpty();
        assertThat(stopped.get(0).getNoNextReason()).isEqualTo(RecordCursor.NoNextReason.SCAN_LIMIT_REACHED);
        assertThat(elements(results(program, stopped.get(0).getContinuation().toBytes()))).containsExactly("8:2");
    }

    @Test
    void executeOnEmptyOfLibraryResumesAfterEveryResult(@TempDir final Path scripts) throws Exception {
        // onEmpty of the runtime library gives the elements of its upstream, or its default if the upstream has none.
        // Its var isEmpty changes before the yield, so a continuation holds the var and not the element.
        final Path directory = scripts.resolve("test").resolve("TestExterns");
        Files.createDirectories(directory);
        final String start = """
                @java("com.apple.foundationdb.record.ir.runtime") package test.TestExterns

                import com.apple.foundationdb.record.runtime.frlir.Streams.*

                extern func limited(_ count: int, _ limit: int) -> stream<int>

                """;
        Files.writeString(directory.resolve("someNumbers.frlir"), start + "limited(3, 100).onEmpty { 0 }");
        Files.writeString(directory.resolve("noNumbers.frlir"), start + "limited(0, 100).onEmpty { 0 }");
        final Map<Path, IProgramFragment> programs = FrlIrResources.runtimeLibrary().checkScripts(scripts);
        final ExecutableProgram some = ExecutableProgram.link(Resolution.resolve(Lowering.lower(
                programs.get(Path.of("test/TestExterns/someNumbers.frlir")))));
        assertThat(elements(results(some))).containsExactly(1, 2, 3);
        assertResumesAfterEveryResult(some);
        final ExecutableProgram none = ExecutableProgram.link(Resolution.resolve(Lowering.lower(
                programs.get(Path.of("test/TestExterns/noNumbers.frlir")))));
        assertThat(elements(results(none))).containsExactly(0);
        assertResumesAfterEveryResult(none);
    }

    /**
     * An overloaded function with variants for ints and strings, see {@link TestExterns#eq}, and a template that calls
     * it on values of its type parameter. The checker checks the body of the template for each list of type arguments
     * that a reference gives.
     */
    private static final String SAME = """
            overloaded func eq<A, B>(_ a: A, _ b: B)
            extern variant func eq<int, int>(_ a: int, _ b: int) -> boolean
            extern variant func eq<string, string>(_ a: string, _ b: string) -> boolean
            func same<T>(_ a: T, _ b: T) -> boolean {
                eq(a, b)
            }
            """;

    @Test
    void executeInstancesOfTemplate() throws Exception {
        // the instances for ints and for strings call the variants for their types
        assertThat(run(EXTERNS + SAME + "same(4, 4)")).isEqualTo(true);
        assertThat(run(EXTERNS + SAME + "same(\"a\", \"b\")")).isEqualTo(false);
    }

    /**
     * The variants of {@link #SAME}, with a variant for two arrays of the same element type that compares their first
     * elements. Its call of {@code eq} depends on its type parameter, so the variant is a template.
     */
    private static final String SAME_FIRST = """
            overloaded func eq<A, B>(_ a: A, _ b: B)
            extern variant func eq<int, int>(_ a: int, _ b: int) -> boolean
            extern variant func eq<string, string>(_ a: string, _ b: string) -> boolean
            variant<T> func eq<[T], [T]>(_ a: [T], _ b: [T]) -> boolean {
                eq(a[0], b[0])
            }
            """;

    @Test
    void executeInstancesOfPatternVariant() throws Exception {
        // each element type has its instance, which calls the variant for that type
        assertThat(run(EXTERNS + SAME_FIRST + "eq([1, 2], [1, 3])")).isEqualTo(true);
        assertThat(run(EXTERNS + SAME_FIRST + "eq([\"a\"], [\"b\"])")).isEqualTo(false);
        // the instance for arrays of arrays calls the instance for arrays of ints
        assertThat(run(EXTERNS + SAME_FIRST + "eq([[4, 1]], [[4, 2]])")).isEqualTo(true);
        assertThat(run(EXTERNS + SAME_FIRST + "eq([[4]], [[5]])")).isEqualTo(false);
    }

    /**
     * The variants of {@link #SAME}, with a variant for any two records of the same fields, which compares their fields
     * pair by pair with a pack loop, also nested records.
     */
    private static final String SAME_RECORDS = """
            overloaded func eq<A, B>(_ a: A, _ b: B)
            extern variant func eq<int, int>(_ a: int, _ b: int) -> boolean
            extern variant func eq<string, string>(_ a: string, _ b: string) -> boolean
            variant<each F> func eq<record<repeat each F>, record<repeat each F>>(
                    _ a: record<repeat each F>, _ b: record<repeat each F>) -> boolean {
                for (x, y) in repeat (each a, each b) {
                    if eq(x, y) {
                    } else {
                        return false
                    }
                }
                return true
            }
            """;

    @Test
    void executeRecordVariantWithPackLoop() throws Exception {
        assertThat(run(EXTERNS + SAME_RECORDS + "eq((a: 1, b: \"x\"), (a: 1, b: \"x\"))")).isEqualTo(true);
        assertThat(run(EXTERNS + SAME_RECORDS + "eq((a: 1, b: \"x\"), (a: 1, b: \"y\"))")).isEqualTo(false);
        assertThat(run(EXTERNS + SAME_RECORDS + "eq((a: 1, b: (c: 2, d: \"z\")), (a: 1, b: (c: 2, d: \"z\")))"))
                .isEqualTo(true);
        assertThat(run(EXTERNS + SAME_RECORDS + "eq((a: 1, b: (c: 2, d: \"z\")), (a: 1, b: (c: 3, d: \"z\")))"))
                .isEqualTo(false);
    }

    @Test
    void executeSharedClosureInStreamResumesAfterEveryResult() throws Exception {
        // the record variant returns early, so its calls stay calls of the closure of one let of the program, which
        // the stream block uses in each value case; a resume runs the call again for the rest
        TestExterns.putTable("record rows", ImmutableMap.of(1, 1, 2, 5, 3, 3, 4, 0));
        final ExecutableProgram program = link(EXTERNS + SAME_RECORDS + """
                let t = stream {
                    consume table("record rows") {
                        case .value(row):
                            if eq((k: row.key), (k: row.value)) {
                                yield row.key
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results(program))).containsExactly(1, 3);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeResumeComputesLiveLetWithOldValueOfDeadVar() throws Exception {
        // after the first yield, nothing reads v, so the continuation does not store it; a reads v, and the second
        // yield reads a, so a resume computes a again, with the value that v had when a read it, not with 100
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    var v = plus(1, 2)
                    let a = v
                    v = 100
                    let b = plus(3, 4)
                    yield b
                    yield a
                    yield plus(a, 1)
                }
                t""");
        assertThat(elements(results(program))).containsExactly(7, 3, 4);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeEnumValuesWithoutNumbersHaveNumbersFromZero() throws Exception {
        final ExecutableProgram program = link("""
                let t = stream {
                    let r: enum<RED, GREEN, BLUE> = .RED
                    let b: enum<RED, GREEN, BLUE> = .BLUE
                    yield r
                    yield b
                }
                t""");
        assertThat(elements(results(program)))
                .extracting(element -> ((Descriptors.EnumValueDescriptor)element).getNumber())
                .containsExactly(0, 2);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeResumeOfProgramWithChangedEnumIsRejected() throws Exception {
        // YELLOW in the middle changes the number of BLUE from 2 to 3, so a continuation of the first program must not
        // resume the second one: the stream block of the second program has another hash
        final String program = """
                let t = stream {
                    let r: enum<%1$s> = .RED
                    let b: enum<%1$s> = .BLUE
                    yield r
                    yield b
                }
                t""";
        final byte[] continuation = continuationAfter(link(program.formatted("RED, GREEN, BLUE")), 0);
        final ExecutableProgram changed = link(program.formatted("RED, YELLOW, GREEN, BLUE"));
        assertThatThrownBy(() -> results(changed, continuation))
                .hasStackTraceContaining("a continuation of a stream block can resume only that stream block");
    }

    /**
     * A tagged union of the records of a store, and a type filter written in FRL-IR, which narrows each element by the
     * token value, for a token of one member and of several members.
     */
    private static final String UNIONS = """
            typealias storeType = enum<Restaurant, Review>
            typealias restaurantType = record<id: int>
            typealias reviewType = record<rating: int>
            typealias storeRecord = union<storeType> { .Restaurant: restaurantType, .Review: reviewType }
            overloaded func filtered<A, B>(_ records: A, _ members: B)
            variant<U, T> func filtered<stream<U>, tag<U, T>>(_ records: stream<U>, _ members: tag<U, T>)
                    -> stream<T> {
                stream {
                    consume records {
                        case .value(r):
                            if let m = r by members {
                                yield m
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
            }
            variant<U, S> func filtered<stream<U>, tags<U, S>>(_ records: stream<U>, _ members: tags<U, S>)
                    -> stream<S> {
                stream {
                    consume records {
                        case .value(r):
                            if let s = r by members {
                                yield s
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
            }
            """;

    @Test
    void executeNarrowingByTagGivesMemberOrNull() throws Exception {
        final String start = UNIONS + "let u = #union<storeRecord>(.Restaurant, (id: 5))\n";
        assertThat(run(start + "(u by .Restaurant)?.id")).isEqualTo(5);
        assertThat(run(start + "(u by .Review)?.rating")).isNull();
        // a token value narrows as its tag does
        assertThat(run(start + "let m = #tag<storeRecord>(.Restaurant)\n(u by m)?.id")).isEqualTo(5);
        // a null union value narrows to null
        assertThat(run(UNIONS + "let n: storeRecord? = null\n(n by .Restaurant)?.id")).isNull();
    }

    @Test
    void executeNarrowingOfRegularUnionByType() throws Exception {
        assertThat(run("let v = #union<int | string, int>(5)\nv as int")).isEqualTo(5);
        assertThat(run("let v = #union<int | string, int>(5)\nv as string")).isNull();
        assertThat(run("let v = #union<int | string, string>(\"a\")\nv as string")).isEqualTo("a");
    }

    @Test
    void executeUnionValueHasTagOfItsMember() throws Exception {
        // the tag of a tagged union is the number of the enum value, and that of a regular union the identity of the
        // member type
        assertThat(run(UNIONS + "#union<storeRecord>(.Review, (rating: 3))"))
                .isInstanceOfSatisfying(UnionValue.class, union -> assertThat(union.tag()).isEqualTo(1));
        assertThat(run("#union<int | string, string>(\"a\")"))
                .isEqualTo(new UnionValue(TypeIdentities.identity(new IPrimitiveType(IPrimitiveType.Kind.STRING, false)),
                        "a"));
        // a token of several members keeps the union value
        assertThat(run(UNIONS + "let u = #union<storeRecord>(.Review, (rating: 3))\n"
                + "u by #tags<storeRecord>(.Restaurant, .Review)"))
                .isInstanceOfSatisfying(UnionValue.class, union -> assertThat(union.tag()).isEqualTo(1));
    }

    @Test
    void executeTypeFilterInFrlIrOnStreamOfUnionValues() throws Exception {
        final String all = UNIONS + """
                let all = stream {
                    yield #union<storeRecord>(.Restaurant, (id: 1))
                    yield #union<storeRecord>(.Review, (rating: 2))
                    yield #union<storeRecord>(.Restaurant, (id: 3))
                }
                """;
        final ExecutableProgram restaurants = link(all + """
                let ids = stream {
                    consume filtered(all, #tag(.Restaurant)) {
                        case .value(r):
                            yield r.id
                        case .stopped(reason):
                            yield break reason
                    }
                }
                ids""");
        assertThat(elements(results(restaurants))).containsExactly(1, 3);
        assertResumesAfterEveryResult(restaurants);
        // a token of several members gives union values of the sub-union
        final ExecutableProgram reviews = link(all + "filtered(all, #tags(.Review))");
        assertThat(elements(results(reviews))).extracting(element -> ((UnionValue)element).tag()).containsExactly(1L);
        assertResumesAfterEveryResult(reviews);
    }

    @Test
    void executeVarOfUnionTypeResumes() throws Exception {
        // the var is read after the yield, so a continuation stores the union value in its tuple form
        final ExecutableProgram program = link("""
                let t = stream {
                    var v = #union<int | string, int>(5)
                    yield 1
                    if let i = v as int {
                        yield i
                    }
                }
                t""");
        assertThat(elements(results(program))).containsExactly(1, 5);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeConsumeWithStateOfUnionTypeResumes() throws Exception {
        // the state of the consume is a union value, which a continuation stores
        final ExecutableProgram program = link(EXTERNS + """
                let t = stream {
                    consume limited(3, 100) with last: (int | string)? = null {
                        case .value(x):
                            yield x
                            continue #union<int | string, int>(x)
                        case .end:
                            if let l = last {
                                if let i = l as int {
                                    yield plus(i, 100)
                                }
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results(program))).containsExactly(1, 2, 3, 103);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeGuardedConsumeOfUnionValuesResumes() throws Exception {
        // the value case can yield before its end, so the continuation holds the element of a guarded consume
        final ExecutableProgram program = link("""
                let mixed = stream {
                    yield #union<int | string, int>(1)
                    yield #union<int | string, string>("a")
                    yield #union<int | string, int>(2)
                }
                let t = stream {
                    guarded consume mixed {
                        case .value(u):
                            yield 0
                            if let i = u as int {
                                yield i
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results(program))).containsExactly(0, 1, 0, 0, 2);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executeTypeFilterInFrlIrOnStreamOfRegularUnion() throws Exception {
        final ExecutableProgram program = link(UNIONS + """
                let mixed = stream {
                    yield #union<int | string, int>(4)
                    yield #union<int | string, string>("a")
                    yield #union<int | string, int>(6)
                }
                filtered(mixed, #tag<int | string, int>())""");
        assertThat(elements(results(program))).containsExactly(4, 6);
        assertResumesAfterEveryResult(program);
    }

    @Test
    void executePackLoopAssignsVar() throws Exception {
        // each copy of the block adds the value of its field
        assertThat(run(EXTERNS + """
                func sum<each F>(_ r: record<repeat each F>) -> int {
                    var total = 0
                    for x in repeat each r {
                        total = plus(total, x)
                    }
                    return total
                }
                sum((a: 1, b: 20, c: 300))""")).isEqualTo(321);
    }

    @Test
    void executePackLoopWhoseBodyAlwaysReturns() throws Exception {
        assertThat(run(EXTERNS + """
                func first<each F>(_ r: record<repeat each F>) -> int {
                    for x in repeat each r {
                        return x
                    }
                }
                first((a: 7, b: 8))""")).isEqualTo(7);
    }

    @Test
    void executeConcatenationOfPacks() throws Exception {
        assertThat(run(EXTERNS + """
                func concat<each A, each B>(_ a: record<repeat each A>, _ b: record<repeat each B>)
                        -> record<repeat each A, repeat each B> {
                    #record(repeat each a, repeat each b)
                }
                let r = concat((x: 1, y: 2), (z: 3))
                plus(r.x, plus(r.y, r.z))""")).isEqualTo(6);
    }

    @Test
    void executeInstanceOfTemplateInStreamResumesAfterEveryResult() throws Exception {
        // the stream block calls the instance for ints in each value case; a resume runs it again for the rest
        TestExterns.putTable("same rows", ImmutableMap.of(1, 1, 2, 5, 3, 3, 4, 0));
        final ExecutableProgram program = link(EXTERNS + SAME + """
                let t = stream {
                    consume table("same rows") {
                        case .value(row):
                            if same(row.key, row.value) {
                                yield row.key
                            }
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""");
        assertThat(elements(results(program))).containsExactly(1, 3);
        assertResumesAfterEveryResult(program);
    }

    /**
     * Runs a program whose value is a stream, and gives the results of a cursor on the stream: the results with an
     * element, and then the result without one.
     */
    @Nonnull
    private List<RecordCursorResult<QueryResult>> results(@Nonnull final String text) throws Exception {
        return results(link(text));
    }

    /**
     * Runs an executable program whose value is a stream, and gives the results of a cursor on the stream.
     */
    @Nonnull
    private List<RecordCursorResult<QueryResult>> results(@Nonnull final ExecutableProgram program) throws Exception {
        return results(program, null);
    }

    /**
     * Runs an executable program whose value is a stream, in a transaction of its own, and gives the results of a
     * cursor on the stream from a continuation.
     */
    @Nonnull
    private List<RecordCursorResult<QueryResult>> results(@Nonnull final ExecutableProgram program,
                                                          @Nullable final byte[] continuation) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE, continuation)) {
                final List<RecordCursorResult<QueryResult>> results = new ArrayList<>();
                RecordCursorResult<QueryResult> result;
                do {
                    result = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, cursor.onNext());
                    results.add(result);
                } while (result.hasNext());
                return results;
            }
        }
    }

    /**
     * Reads the results of a cursor on the stream of a program, in a transaction of its own, up to a result, and gives
     * the bytes of the continuation of that result.
     */
    @Nonnull
    private byte[] continuationAfter(@Nonnull final ExecutableProgram program, final int result) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE)) {
                RecordCursorResult<QueryResult> next = null;
                for (int i = 0; i <= result; i++) {
                    next = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, cursor.onNext());
                }
                return Objects.requireNonNull(Objects.requireNonNull(next).getContinuation().toBytes());
            }
        }
    }

    /**
     * Checks that the stream of a program resumes after each of its results: a cursor from the continuation of the
     * result, in another transaction, gives the elements after the result, so the elements before and after are the
     * elements of a run to the end.
     */
    private void assertResumesAfterEveryResult(@Nonnull final ExecutableProgram program) throws Exception {
        final List<Object> all = elements(results(program));
        assertThat(all).isNotEmpty();
        for (int result = 0; result < all.size(); result++) {
            final List<Object> resumed = new ArrayList<>(all.subList(0, result + 1));
            resumed.addAll(elements(results(program, continuationAfter(program, result))));
            assertThat(resumed).as("a resume after result %d", result).isEqualTo(all);
        }
    }

    /**
     * Runs a program whose value is a stream, and gives the data of the elements of the stream.
     */
    @Nonnull
    private List<Object> elements(@Nonnull final String text) throws Exception {
        return elements(results(text));
    }

    @Nonnull
    private static List<Object> elements(@Nonnull final List<RecordCursorResult<QueryResult>> results) {
        return results.stream()
                .filter(RecordCursorResult::hasNext)
                .map(result -> Objects.requireNonNull(result.get()).getDatum())
                .collect(ImmutableList.toImmutableList());
    }

    @Nullable
    private Object run(@Nonnull final String text) throws Exception {
        return run(link(text));
    }

    @Nullable
    private Object runWithoutInlining(@Nonnull final String text) throws Exception {
        return run(linkWithoutInlining(text));
    }

    @Nullable
    private Object run(@Nonnull final ExecutableProgram program) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            return context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                    program.execute(recordStore, EvaluationContext.empty(), ExecuteProperties.SERIAL_EXECUTE));
        }
    }

    @Nonnull
    private static ExecutableProgram link(@Nonnull final String text) {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(parseProgram(text))));
    }

    /**
     * Creates the table of a flat map, see {@link #FLAT_MAP}, and links the flat map. The rows are 10, 20, and 30, with
     * 2, 3, and 2 inner results, so the third result of the flat map is the first inner result of row 20.
     *
     * @param guard the guard keyword with a space, or nothing
     * @param name the name of the table
     */
    @Nonnull
    private static ExecutableProgram flatMap(@Nonnull final String guard, @Nonnull final String name) {
        TestExterns.putTable(name, ImmutableMap.of(10, 2, 20, 3, 30, 2));
        return link(EXTERNS + FLAT_MAP.formatted(guard, name));
    }

    /**
     * Compiles a program with lowering, but without its last step, so that each call of a function that FRL-IR
     * defines stays a call of a closure.
     */
    @Nonnull
    private static ExecutableProgram linkWithoutInlining(@Nonnull final String text) {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lowerWithoutInlining(parseProgram(text))));
    }
}
