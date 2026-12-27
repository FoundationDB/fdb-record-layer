/*
 * IBreakFragment.java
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
 * A break, {@code break}: a statement that leaves the innermost loop around it, as in Swift. The loop is a while loop,
 * a for loop, or the value case of a consume. A break in a consume leaves the loop without its end case, and the
 * consume closes the cursor of its stream. A break can be in the blocks of an if or a switch in the loop, but not in
 * the end case or the stopped case of a consume, and not in a function, a closure, or a stream block inside the loop,
 * which can run when the loop is not running. A break does not complete normally, so no statement can follow it in
 * its block.
 */
@API(API.Status.EXPERIMENTAL)
public final class IBreakFragment implements IStatementFragment {
    /**
     * Creates a break.
     */
    public IBreakFragment() {
        // a break has no parts
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitBreak(this);
    }

    @Override
    public boolean equals(final Object other) {
        // a break has no parts, so only the kind is compared
        return other instanceof IBreakFragment;
    }

    @Override
    public int hashCode() {
        // the constant alone, not Objects.hash("break"): an exception that IFragment#hashCode documents
        return "break".hashCode();
    }

    @Nonnull
    @Override
    public String toString() {
        return "IBreakFragment[]";
    }
}
