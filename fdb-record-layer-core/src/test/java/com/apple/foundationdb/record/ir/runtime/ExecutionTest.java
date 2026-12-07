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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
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
            @java(class: "com.apple.foundationdb.record.runtime.frlir.Streams")
            extern func withComputed<T, R>(_ element: T, _ computed: R) -> R
            """;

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
     * Compiles a program with lowering, but without its last step, so that each call of a function that FRL-IR
     * defines stays a call of a closure.
     */
    @Nonnull
    private static ExecutableProgram linkWithoutInlining(@Nonnull final String text) {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lowerWithoutInlining(parseProgram(text))));
    }
}
