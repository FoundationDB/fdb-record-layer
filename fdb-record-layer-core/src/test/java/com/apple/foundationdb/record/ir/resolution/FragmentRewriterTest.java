/*
 * FragmentRewriterTest.java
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

package com.apple.foundationdb.record.ir.resolution;

import com.apple.foundationdb.record.ir.FrlIrPrinter;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedCaptureReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLocalReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link FragmentRewriter}: a rewriting reaches every child of every kind of statement and expression, a
 * rebuild keeps the other parts and the kind of a fragment, and a rewritten tree shares what did not change.
 */
class FragmentRewriterTest {
    /**
     * A program with every kind of statement and expression that runs. Each child that holds an expression holds a
     * reference to a variable, so a rewriting of the references shows which children it reaches.
     */
    private static final String EVERY_KIND = """
            typealias color = enum<RED = 0, GREEN = 1>
            extern func f(_ x: int) -> int
            extern func isPositive(_ x: int) -> boolean
            extern func numbers() -> [int]
            extern func ints() -> stream<int>
            extern func row() -> record<id: int, name: string?>
            extern func maybeRow() -> record<id: int, name: string?>?
            extern func maybe() -> int?
            extern func paint() -> color
            let a = f(1)
            let xs = numbers()
            let r = row()
            let mr = maybeRow()
            let m = maybe()
            let c = paint()
            if isPositive(a) {
                let b = f(a)
            } else {
                let b = f(a)
            }
            if let n = m {
                let b = f(n)
            } else {
                let b = f(a)
            }
            switch c {
            case .RED:
                let b = f(a)
            default:
                let b = f(a)
            }
            for x in xs {
                let b = f(x)
            }
            let g = { (y: int) -> int in f(y) }
            let h = { (y: int) -> int in
                if isPositive(y) {
                    return f(y)
                }
                return a
            }
            let s = stream {
                consume ints() {
                    case .value(v):
                        yield f(v)
                    case .stopped(reason):
                        yield break reason
                }
            }
            let t = stream {
                consume ints() with total: int = f(a) {
                    case .value(v):
                        continue f(total)
                    case .end:
                        yield total
                    case .stopped(reason):
                        yield break reason
                }
            }
            let fields = (id: a, name: r.name)
            let elements = [a, f(a)]
            let id = r.id
            let nullableId = mr?.id
            let first = xs[a]
            let nullableA = #nullable(a)
            let token = #meta<int>()
            g(a)""";

    @Test
    void rewriteProgramWithoutChangeReturnsSameProgram() {
        final IProgramFragment program = parseProgram(EVERY_KIND);
        assertThat(new FragmentRewriter().rewriteProgram(program)).isSameAs(program);
    }

    @Test
    void rewriteProgramRenamingReachesEveryReference() {
        final IProgramFragment program = parseProgram(EVERY_KIND);
        final List<String> names = references(program);
        // the condition of an if, the value of an if let and of a switch, the sequence of a for, the callee and the
        // arguments of a call, the bodies of closures and their returns, the stream, the state, and the cases of a
        // consume, a yield, a yield break, a continue, the fields of a record constructor, the elements of an array
        // constructor, a field access, a nullable field access, a subscript, and a nullable conversion
        assertThat(names).contains("a", "m", "c", "xs", "x", "y", "n", "v", "total", "reason", "r", "mr", "g");
        assertThat(references(new Renaming(name -> name + "_").rewriteProgram(program)))
                .isEqualTo(names.stream().map(name -> name + "_").collect(ImmutableList.toImmutableList()));
    }

    @Test
    void rewriteProgramRenamingBackGivesEqualProgram() {
        // a rebuild keeps every part of a fragment that is not a rewritten child, so renaming back gives the program
        final IProgramFragment program = parseProgram(EVERY_KIND);
        final IProgramFragment renamed = new Renaming(name -> name + "_").rewriteProgram(program);
        assertThat(renamed).isNotEqualTo(program);
        assertThat(new Renaming(name -> name.substring(0, name.length() - 1)).rewriteProgram(renamed))
                .isNotSameAs(program)
                .isEqualTo(program);
    }

    @Test
    void rewriteResolvedProgramWithoutChangeReturnsSameProgram() {
        final IResolvedProgramFragment program = Resolution.resolve(parseProgram(EVERY_KIND));
        assertThat(new FragmentRewriter().rewriteResolvedProgram(program)).isSameAs(program);
    }

    @Test
    void rewriteResolvedProgramMovingBackGivesEqualProgram() {
        // the rewriting reaches the resolved references in every kind of resolved fragment: once it moves each of them
        // by 1000 slots or captures, the printer, which walks the program on its own, prints no smaller address. The
        // printer shows the captures of closures and stream blocks in comments: they are not part of a body, so the
        // rewriting keeps them.
        final IResolvedProgramFragment program = Resolution.resolve(parseProgram(EVERY_KIND));
        final IResolvedProgramFragment moved = new AddressShift(1000).rewriteResolvedProgram(program);
        assertThat(addressesOutsideOfComments(FrlIrPrinter.print(program))).contains(0, 1);
        assertThat(addressesOutsideOfComments(FrlIrPrinter.print(moved))).allMatch(address -> address >= 1000);
        // a rebuild keeps the kind of a fragment and the number of slots of a block, so moving back gives the program
        assertThat(moved).isNotEqualTo(program);
        assertThat(new AddressShift(-1000).rewriteResolvedProgram(moved)).isNotSameAs(program).isEqualTo(program);
    }

    @Test
    void rewriteProgramSharesUnchangedStatements() {
        final IProgramFragment program = parseProgram("""
                extern func f(_ x: int) -> int
                let a = f(1)
                let b = f(2)
                let c = f(a)""");
        final IProgramFragment renamed = new Renaming(name -> name + "_").rewriteProgram(program);
        // only the last statement refers to a variable
        for (int i = 0; i < 3; i++) {
            assertThat(renamed.statements().get(i)).isSameAs(program.statements().get(i));
        }
        assertThat(renamed.statements().get(3)).isNotSameAs(program.statements().get(3));
    }

    @Test
    void rewriteProgramKeepsDeclarations() {
        // a definition does not run, so the rewriting keeps it, also the references in its body
        final IProgramFragment program = parseProgram("""
                extern func f(_ x: int) -> int
                func k(z: int) -> int {
                    f(z)
                }
                let a = 1
                let b = k(z: a)""");
        final IProgramFragment renamed = new Renaming(name -> name + "_").rewriteProgram(program);
        assertThat(renamed.statements().get(0)).isSameAs(program.statements().get(0));
        assertThat(renamed.statements().get(1)).isSameAs(program.statements().get(1));
        assertThat(references(renamed)).containsExactly("a_");
    }

    /**
     * Returns the names of the references to variables that a rewriting reaches, in the order that it reaches them.
     */
    @Nonnull
    private static List<String> references(@Nonnull final IProgramFragment program) {
        final List<String> names = new ArrayList<>();
        new FragmentRewriter() {
            @Nonnull
            @Override
            protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
                names.add(reference.name());
                return reference;
            }
        }.rewriteProgram(program);
        return names;
    }

    /**
     * Returns the slots of the local references and the indexes of the capture references in the text of a resolved
     * program, without its comments, see {@link FrlIrPrinter}: {@code {d:s}} gives the slot {@code s}, and
     * {@code {cI}} gives the index {@code I}.
     */
    @Nonnull
    private static List<Integer> addressesOutsideOfComments(@Nonnull final String text) {
        final Pattern address = Pattern.compile("\\{(?:\\d+:|c)(\\d+)}");
        final List<Integer> addresses = new ArrayList<>();
        for (final String line : text.split("\n")) {
            final int comment = line.indexOf("//");
            final Matcher matcher = address.matcher(comment < 0 ? line : line.substring(0, comment));
            while (matcher.find()) {
                addresses.add(Integer.parseInt(matcher.group(1)));
            }
        }
        return addresses;
    }

    /**
     * A rewriting that renames every reference to a variable. A fragment does not check that a name is in scope, so
     * the renamed references are well-formed.
     */
    private static final class Renaming extends FragmentRewriter {
        @Nonnull
        private final UnaryOperator<String> rename;

        private Renaming(@Nonnull final UnaryOperator<String> rename) {
            this.rename = rename;
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
            return new IVariableReferenceFragment(rename.apply(reference.name()), reference.type());
        }
    }

    /**
     * A rewriting that moves every resolved reference by a number of positions: a local reference to another slot of
     * its block, and a capture reference to another capture. A fragment does not check that a slot or a capture
     * exists, so the moved references are well-formed. The captures of a resolved closure or a resolved stream block
     * are not part of its body, so they keep their addresses.
     */
    private static final class AddressShift extends FragmentRewriter {
        private final int shift;

        private AddressShift(final int shift) {
            this.shift = shift;
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteResolvedReference(@Nonnull final IResolvedReferenceFragment reference) {
            if (reference instanceof IResolvedLocalReferenceFragment local) {
                return new IResolvedLocalReferenceFragment(local.type(), local.depth(), local.slot() + shift);
            }
            final IResolvedCaptureReferenceFragment capture = (IResolvedCaptureReferenceFragment)reference;
            return new IResolvedCaptureReferenceFragment(capture.type(), capture.index() + shift);
        }
    }
}
