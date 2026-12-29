/*
 * FrlIrConsumeStateParsingTest.java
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

package com.apple.foundationdb.record.ir;

import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.ISwitchFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the state of a consume, {@code consume s with n: bigint = 0 { … }}, and the continue that gives the state
 * for the next element.
 */
class FrlIrConsumeStateParsingTest {
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType NULLABLE_INT = INT.withNullability(true);

    /**
     * The start of a function whose stream block holds the consume of a test, with streams {@code s} and {@code t}, a
     * boolean {@code c}, an array {@code xs}, and a function {@code next} that counts.
     */
    private static final String START = """
            extern func next(_ n: bigint) -> bigint
            func f(s: stream<int>, t: stream<int>, c: boolean, xs: [int]) -> stream<int> {
                return stream {
            """;

    private static final String END = "\n    }\n}";

    @Test
    void parseProgramConsumeWithStateCountsElements() {
        final IConsumeFragment consume = consume("""
                extern func next(_ n: bigint) -> bigint
                func f(s: stream<int>) -> stream<bigint> {
                    return stream {
                        consume s with n: bigint = 0 {
                            case .value(x):
                                continue next(n)
                            case .end:
                                yield n
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }""");
        // the state has the type that the consume states, and the end case sees the last state
        assertThat(consume.state()).contains(new IConsumeFragment.State("n", new ILiteralFragment(0L, BIGINT)));
        assertThat(consume.valueCase().body().statements()).singleElement()
                .isInstanceOfSatisfying(IContinueFragment.class,
                        continueStatement -> assertThat(continueStatement.value().type()).isEqualTo(BIGINT));
        assertThat(consume.endCase().orElseThrow().body()).isEqualTo(new ICheckedBlockFragment(ImmutableList.of(
                new IYieldFragment(new IVariableReferenceFragment("n", BIGINT)))));
    }

    @Test
    void parseProgramStateWithoutTypeHasTypeOfLoop() {
        // without a stated type, the state has the type of its initial value, which the loop can still decide: the
        // continue makes 0 a bigint
        final IConsumeFragment counting = consume("""
                extern func add(_ a: bigint, _ b: int) -> bigint
                func f(s: stream<int>) -> stream<bigint> {
                    return stream {
                        consume s with total = 0 {
                            case .value(x):
                                continue add(total, x)
                            case .end:
                                yield total
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }""");
        assertThat(counting.state()).contains(new IConsumeFragment.State("total", new ILiteralFragment(0L, BIGINT)));
        final IConsumeFragment flagging = consume("""
                func f(s: stream<int>) -> stream<int> {
                    return stream {
                        consume s with seen = false {
                            case .value(x): yield x; continue true
                            case .end: if seen { } else { yield 0 }
                            case .stopped(reason): yield break reason
                        }
                    }
                }""");
        assertThat(flagging.state().orElseThrow().type()).isEqualTo(BOOLEAN);
    }

    @Test
    void parseProgramStateOfNullableTypeTakesValuesOfSubtype() {
        // the initial value and the value of the continue are ints, which a state of type int? accepts, and in the end
        // case, the state has the type int?
        final IConsumeFragment consume = consume("""
                func f(s: stream<int>, a: int) -> stream<int?> {
                    return stream {
                        consume s with best: int? = a {
                            case .value(x):
                                continue x
                            case .end:
                                yield best
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }""");
        assertThat(consume.state()).contains(new IConsumeFragment.State("best", NULLABLE_INT,
                new IVariableReferenceFragment("a", INT)));
        assertThat(consume.valueCase().body().statements())
                .containsExactly(new IContinueFragment(new IVariableReferenceFragment("x", INT)));
        assertThat(consume.endCase().orElseThrow().body()).isEqualTo(new ICheckedBlockFragment(ImmutableList.of(
                new IYieldFragment(new IVariableReferenceFragment("best", NULLABLE_INT)))));
    }

    @Test
    void parseProgramContinueInBlocksOfValueCase() {
        // a continue can be in the blocks of an if and a switch of the value case
        final IConsumeFragment consume = consume("""
                typealias color = enum<RED = 0, GREEN = 1>
                extern func next(_ n: bigint) -> bigint
                func f(s: stream<int>, c: boolean, k: color) -> stream<int> {
                    return stream {
                        consume s with n: bigint = 0 {
                            case .value(x):
                                if c {
                                    continue n
                                }
                                switch k {
                                case .RED: continue next(n)
                                default: yield x
                                }
                                continue next(n)
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }""");
        final List<IStatementFragment> body = consume.valueCase().body().statements();
        assertThat(body.get(0)).isInstanceOf(IIfFragment.class);
        assertThat(body.get(1)).isInstanceOf(ISwitchFragment.class);
        assertThat(consume.valueCase().body().continues()).hasSize(3);
    }

    @Test
    void parseProgramContinueBelongsToInnermostConsume() {
        // the continue of the inner consume gives its state, a boolean, and the one after it gives the state of the
        // outer consume, a bigint
        final IConsumeFragment outer = consume(START + """
                        consume s with n: bigint = 0 {
                            case .value(x):
                                consume t with seen: boolean = false {
                                    case .value(y):
                                        yield y
                                        continue true
                                    case .stopped(reason):
                                        yield break reason
                                }
                                continue next(n)
                            case .stopped(reason):
                                yield break reason
                        }""" + END);
        final IConsumeFragment inner = (IConsumeFragment)outer.valueCase().body().statements().get(0);
        assertThat(inner.state().orElseThrow().type()).isEqualTo(BOOLEAN);
        assertThat(outer.state().orElseThrow().type()).isEqualTo(BIGINT);
    }

    @Test
    void parseProgramKeywordsAreNamesOnlyAfterDot() {
        // with and continue are keywords, which are names without backticks only after a dot
        assertThat(parseProgram("let r = (`with`: 1, `continue`: 2)\nlet a = r.with\nlet b = r.continue")
                .statements()).hasSize(3);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a continue is in the value case of a consume with a state
            START + "continue 1" + END,
            START + "consume s { case .value(x): continue 1; case .stopped(r): yield break r }" + END,
            START + "consume s with n: bigint = 0 { case .value(x): continue n; case .end: continue n; "
                    + "case .stopped(r): yield break r }" + END,
            START + "consume s with n: bigint = 0 { case .value(x): continue n; case .stopped(r): continue n }" + END,
            // it belongs to the innermost consume, whose value case it ends
            START + "consume s with n: bigint = 0 { case .value(x): consume t { case .value(y): continue n; "
                    + "case .stopped(r): yield break r }; continue n; case .stopped(r): yield break r }" + END,
            // not in a for loop, which it would leave too, and not in a closure or a stream block
            START + "consume s with n: bigint = 0 { case .value(x): for y in xs { continue n }; continue n; "
                    + "case .stopped(r): yield break r }" + END,
            START + "consume s with n: bigint = 0 { case .value(x): let g = { continue n }; continue n; "
                    + "case .stopped(r): yield break r }" + END,
            START + "consume s with n: bigint = 0 { case .value(x): let u = stream { continue n }; continue n; "
                    + "case .stopped(r): yield break r }" + END,
            "func g() -> void {\n    continue 1\n}",
            "continue 1",
            // its value has the type of the state or a subtype of it
            START + "consume s with n: bigint = 0 { case .value(x): continue true; case .stopped(r): yield break r }"
                    + END,
            START + "consume s with n: int = 0 { case .value(x): continue #nullable(x); "
                    + "case .stopped(r): yield break r }" + END,
            // with a state, every path through the value case ends with a continue or a yield break
            START + "consume s with n: bigint = 0 { case .value(x): yield x; case .stopped(r): yield break r }" + END,
            START + "consume s with n: bigint = 0 { case .value(x): if c { continue n }; "
                    + "case .stopped(r): yield break r }" + END,
            // no statement follows a continue
            START + "consume s with n: bigint = 0 { case .value(x): continue n; yield x; "
                    + "case .stopped(r): yield break r }" + END,
            // the state has a name of its own in the cases, an initial value, and the type of that value
            START + "consume s with x = 0 { case .value(x): continue x; case .stopped(r): yield break r }" + END,
            START + "consume s with n { case .value(x): continue n; case .stopped(r): yield break r }" + END,
            START + "consume s with n: bigint = \"a\" { case .value(x): continue n; case .stopped(r): yield break r }"
                    + END,
            START + "consume s with n: bigint { case .value(x): continue n; case .stopped(r): yield break r }" + END,
            // with and continue are keywords
            "let with = 1",
            "let continue = 1",
            "func continue() -> void { }",
            "extern func with() -> void",
    })
    void parseProgramInvalidConsumeStateFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Returns the first consume of the stream block that is the body of the last function of a program.
     */
    @Nonnull
    private static IConsumeFragment consume(@Nonnull final String text) {
        final List<IStatementFragment> statements = parseProgram(text).statements();
        final IFunctionDefinitionFragment function = (IFunctionDefinitionFragment)statements.get(statements.size() - 1);
        final IStreamBlockFragment stream = (IStreamBlockFragment)FrlIrParsing.returnedValue(function);
        return (IConsumeFragment)stream.body().statements().get(0);
    }
}
