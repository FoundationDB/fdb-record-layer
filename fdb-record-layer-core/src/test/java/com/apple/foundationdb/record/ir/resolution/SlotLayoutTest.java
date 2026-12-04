/*
 * SlotLayoutTest.java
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

import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import org.junit.jupiter.api.Test;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link SlotLayout}: the order of the variables that constructs bind, and the number of slots of a block.
 */
class SlotLayoutTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);

    @Test
    void slotCountCountsBoundVariablesAndLetsOfBlockOnly() {
        // the let in the if has a block of its own, so it has no slot in the program
        final IProgramFragment program = parseProgram("""
                extern func isPositive(_ x: int) -> boolean
                let a = 1
                if isPositive(a) {
                    let b = 2
                }
                let c = 3""");
        assertThat(SlotLayout.slotCount(program.statements(), 0)).isEqualTo(2);
        assertThat(SlotLayout.slotCount(program.statements(), 2)).isEqualTo(4);
    }

    @Test
    void boundVariablesOfClosureAreItsParametersInOrder() {
        final IClosureFragment closure = (IClosureFragment)((IAssignmentFragment)parseProgram(
                "let f = { (x: int, y: bigint) -> int in x }").statements().get(0)).expression();
        assertThat(SlotLayout.boundVariables(closure))
                .containsExactly(new SlotLayout.Variable("x", INT), new SlotLayout.Variable("y", BIGINT));
    }

    @Test
    void boundVariablesOfConsumeCaseAreStateThenBinding() {
        final IProgramFragment program = parseProgram(ResolutionTest.CONSUME_WITH_STATE);
        final IConsumeFragment consume = (IConsumeFragment)((IStreamBlockFragment)((IAssignmentFragment)program
                .statements().get(3)).expression()).body().statements().get(0);
        final SlotLayout.Variable total = new SlotLayout.Variable("total", BIGINT);
        assertThat(SlotLayout.boundVariables(consume, consume.valueCase()))
                .containsExactly(total, new SlotLayout.Variable("v", INT));
        assertThat(SlotLayout.boundVariables(consume, consume.endCase().orElseThrow())).containsExactly(total);
        assertThat(SlotLayout.boundVariables(consume, consume.stoppedCase()))
                .containsExactly(total, new SlotLayout.Variable("reason", IConsumeFragment.STOP_REASON_TYPE));
        // a case is a case of the consume only if it is one of its cases, not an equal copy
        assertThatThrownBy(() -> SlotLayout.boundVariables(consume,
                new IConsumeFragment.Case("v", consume.valueCase().body()))).isInstanceOf(IllegalArgumentException.class);
    }
}
