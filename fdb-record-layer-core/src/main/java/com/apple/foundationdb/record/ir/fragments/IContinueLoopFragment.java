/*
 * IContinueLoopFragment.java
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

package com.apple.foundationdb.record.ir.fragments;

import com.apple.foundationdb.annotation.API;

import javax.annotation.Nonnull;

/**
 * A continue without a value, {@code continue}: a statement that ends the current run of the body of the innermost
 * loop around it, as in Swift. The loop then continues:
 * <ul>
 *     <li>a while loop evaluates its condition again;</li>
 *     <li>a for loop runs its body for the next element;</li>
 *     <li>a consume without a state pulls the next element of its stream.</li>
 * </ul>
 * The value case of a consume with a state needs the next state, so a continue there has a value, see
 * {@link IContinueFragment}. A continue can be in the blocks of an if or a switch in the loop, but not in the end
 * case or the stopped case of a consume, and not in a function, a closure, or a stream block inside the loop. It does
 * not complete normally, so no statement can follow it in its block.
 */
@API(API.Status.EXPERIMENTAL)
public final class IContinueLoopFragment implements IStatementFragment {
    /**
     * Creates a continue without a value.
     */
    public IContinueLoopFragment() {
        // a continue without a value has no parts
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitContinueLoop(this);
    }

    @Override
    public boolean equals(final Object other) {
        // a continue of a loop has no parts, so only the kind is compared
        return other instanceof IContinueLoopFragment;
    }

    @Override
    public int hashCode() {
        // the constant alone, not Objects.hash("continue loop"): an exception that IFragment#hashCode documents
        return "continue loop".hashCode();
    }

    @Nonnull
    @Override
    public String toString() {
        return "IContinueLoopFragment[]";
    }
}
