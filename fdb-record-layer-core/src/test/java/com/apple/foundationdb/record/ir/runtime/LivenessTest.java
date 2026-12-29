/*
 * LivenessTest.java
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

import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the liveness of the blocks of a continuation, see {@link Liveness}: which vars a continuation stores, which
 * {@code let}s a resume computes again, and which inputs it keeps for them.
 */
class LivenessTest {
    /**
     * A stream block whose body is {@code var v = …; let a = v; let b = …; yield b; touch(a)}: after the yield, only
     * {@code touch(a)} runs.
     */
    private static final String BODY = """
            extern func plus(_ a: int, _ b: int) -> int
            extern func touch(_ x: int) -> void
            let t = stream {
                var v = plus(1, 2)
                let a = v
                let b = plus(3, 4)
                yield b
                touch(a)
            }
            t""";

    @Test
    void letThatIsReadAfterPositionIsReplayedWithItsInputs() {
        final List<IStatementFragment> body = streamBlockBody(BODY);
        final int yieldIndex = indexOfYield(body);
        final Liveness liveness = Liveness.of(body, 0, yieldIndex + 1, true);
        final int a = yieldIndex - 2;
        // touch(a) reads a, so the replay computes a again, with the input of v that a read
        assertThat(body.get(a)).isInstanceOf(IResolvedLetFragment.class);
        assertThat(liveness.isReplayedLet(a)).isTrue();
        assertThat(liveness.keepsInputs(a)).isTrue();
    }

    @Test
    void varAndLetThatNothingReadsAfterPositionAreDead() {
        final List<IStatementFragment> body = streamBlockBody(BODY);
        final int yieldIndex = indexOfYield(body);
        final Liveness liveness = Liveness.of(body, 0, yieldIndex + 1, true);
        // v is in slot 0: a read it before the position, so the replay needs its input, not its value
        assertThat(liveness.isLiveVar(0)).isFalse();
        // b is read only by the yield, which is before the position
        assertThat(liveness.isReplayedLet(yieldIndex - 1)).isFalse();
        assertThat(liveness.keepsInputs(yieldIndex - 1)).isFalse();
    }

    @Test
    void varThatIsReadAfterPositionIsLive() {
        final List<IStatementFragment> body = streamBlockBody("""
                extern func plus(_ a: int, _ b: int) -> int
                extern func touch(_ x: int) -> void
                let t = stream {
                    var v = plus(1, 2)
                    yield 5
                    touch(v)
                }
                t""");
        assertThat(Liveness.of(body, 0, indexOfYield(body) + 1, true).isLiveVar(0)).isTrue();
    }

    @Test
    void varThatBlockOnPathReadsIsLive() {
        // the position is in the body of the for loop: the loop, which started the next block of the path, reads v in
        // a later iteration, so v is live in the block of the loop
        final List<IStatementFragment> body = streamBlockBody("""
                extern func plus(_ a: int, _ b: int) -> int
                let t = stream {
                    var v = plus(1, 2)
                    for x in [1, 2] {
                        yield plus(x, v)
                    }
                }
                t""");
        assertThat(Liveness.of(body, 0, body.size(), false).isLiveVar(0)).isTrue();
    }

    /**
     * Returns the statements of the body of the first stream block of the program after lowering and resolution.
     */
    @Nonnull
    private static List<IStatementFragment> streamBlockBody(@Nonnull final String text) {
        final IResolvedProgramFragment program = Resolution.resolve(Lowering.lower(parseProgram(text)));
        return program.statements()
                .stream()
                .filter(IResolvedLetFragment.class::isInstance)
                .map(statement -> ((IResolvedLetFragment)statement).expression())
                .filter(IResolvedStreamBlockFragment.class::isInstance)
                .map(expression -> ((IResolvedStreamBlockFragment)expression).body().statements())
                .findFirst()
                .orElseThrow();
    }

    private static int indexOfYield(@Nonnull final List<IStatementFragment> body) {
        for (int i = 0; i < body.size(); i++) {
            if (body.get(i) instanceof IYieldFragment) {
                return i;
            }
        }
        throw new IllegalArgumentException("the body has no yield");
    }
}
