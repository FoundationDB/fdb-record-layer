/*
 * SlotLayout.java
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;

/**
 * The rule for the slots of a block. At run time, each run of a block has an environment with one slot for each
 * variable that the block declares. Resolution gives each reference the slot of its variable, and the interpreter puts
 * each value into its slot. So both follow this rule:
 * <ol>
 *     <li>First come the variables that the construct of the block binds, in the order of {@code boundVariables}: the
 *     parameters of a closure, the variable of a for loop or of an if let, and the state and the binding of a case of
 *     a consume.</li>
 *     <li>Then comes the variable of each {@code let} of the block, in the order of the statements.</li>
 * </ol>
 * A name can have two slots in one block. Checking gives the variables that a construct binds a scope of their own,
 * so a {@code let} of the body of a closure can have the name of a parameter. A reference names the newer of the two
 * at its position.
 */
@API(API.Status.EXPERIMENTAL)
public final class SlotLayout {
    private SlotLayout() {
    }

    /**
     * Returns the variables that a closure binds in its body.
     *
     * @param closure the closure
     * @return the parameters of the closure, in order
     */
    @Nonnull
    public static List<Variable> boundVariables(@Nonnull final IClosureFragment closure) {
        return closure.parameters()
                .stream()
                .map(parameter -> new Variable(parameter.name(), parameter.type()))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the variables that a for loop binds in its body.
     *
     * @param loop the for loop
     * @return the loop variable
     */
    @Nonnull
    public static List<Variable> boundVariables(@Nonnull final IForFragment loop) {
        return ImmutableList.of(new Variable(loop.variable(), loop.variableType()));
    }

    /**
     * Returns the variables that an if let binds in its then block. Its else block binds none.
     *
     * @param ifLet the if let
     * @return the variable of the if let
     */
    @Nonnull
    public static List<Variable> boundVariables(@Nonnull final IIfLetFragment ifLet) {
        return ImmutableList.of(new Variable(ifLet.variable(), ifLet.variableType()));
    }

    /**
     * Returns the variables that a consume binds in one of its cases, in the order in which checking declares them:
     * the state of the consume if it has one, and then the binding of the case if the case has one. The binding of
     * the value case is the element of the stream, and the binding of the stopped case is the reason. The end case
     * has no binding.
     *
     * @param consume the consume
     * @param aCase a case of the consume
     * @return the variables of the case
     */
    @Nonnull
    public static List<Variable> boundVariables(@Nonnull final IConsumeFragment consume,
                                                @Nonnull final IConsumeFragment.Case aCase) {
        Preconditions.checkArgument(aCase == consume.valueCase() || aCase == consume.stoppedCase()
                || aCase == consume.endCase().orElse(null), "the case must be a case of the consume");
        final ImmutableList.Builder<Variable> variables = ImmutableList.builder();
        consume.state().ifPresent(state -> variables.add(new Variable(state.name(), state.type())));
        aCase.binding().ifPresent(binding -> variables.add(new Variable(binding,
                aCase == consume.stoppedCase() ? IConsumeFragment.STOP_REASON_TYPE : consume.elementType())));
        return variables.build();
    }

    /**
     * Returns the number of slots of a block: one for each variable that the construct of the block binds, and one
     * for each {@code let} of the block. The {@code let}s of the blocks in the block are not counted, because each
     * block has its own environment.
     *
     * @param statements the statements of the block
     * @param boundCount the number of variables that the construct of the block binds
     * @return the number of slots
     */
    public static int slotCount(@Nonnull final List<IStatementFragment> statements, final int boundCount) {
        return boundCount + (int)statements.stream().filter(IAssignmentFragment.class::isInstance).count();
    }

    /**
     * A variable that a construct binds.
     *
     * @param name the name of the variable
     * @param type the type of the variable
     */
    public record Variable(@Nonnull String name, @Nonnull IType type) {
        /**
         * Creates a variable that a construct binds.
         *
         * @param name the name of the variable
         * @param type the type of the variable
         */
        public Variable {
            Objects.requireNonNull(name);
            Objects.requireNonNull(type);
        }
    }
}
