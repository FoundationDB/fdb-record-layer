/*
 * IResolvedConsumeFragment.java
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
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A consume as resolution creates it, see {@link IConsumeFragment}: the stream, the type and the initial value of the
 * state, and the resolved block of each case, without the names that the consume binds. Each run of a case gets the
 * values that the case binds in the first slots of its environment, see
 * {@link com.apple.foundationdb.record.ir.resolution.SlotLayout}:
 * <ul>
 *     <li>the state in slot 0, if the consume has a state;</li>
 *     <li>then the element in the value case, or the reason in the stopped case. The end case binds no other
 *     value.</li>
 * </ul>
 * A consume as checking creates it always binds the element and the reason, so a case needs only its block here. The
 * rules for the cases are the same as for a consume as checking creates it, and so is the guard, see
 * {@link IConsumeFragment#isGuarded()}.
 */
@API(API.Status.EXPERIMENTAL)
public final class IResolvedConsumeFragment implements IControlFlowFragment {
    @Nonnull
    private final IExpressionFragment stream;
    @Nullable
    private final IType stateType;
    @Nullable
    private final IExpressionFragment initialState;
    @Nonnull
    private final IResolvedBlockFragment valueCase;
    @Nullable
    private final IResolvedBlockFragment endCase;
    @Nonnull
    private final IResolvedBlockFragment stoppedCase;
    private final boolean isGuarded;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a resolved consume.
     *
     * @param stream the stream whose elements the consume pulls, which must be of a stream type
     * @param initialState the value of the state before the first element, or {@code null} if the consume has no
     *        state; with a state, the value case ends with a continue of the type of the state or a yield break on
     *        every path
     * @param valueCase the resolved block that runs for every element
     * @param endCase the resolved block that runs at the end of the stream, or {@code null} if there is none
     * @param stoppedCase the resolved block that runs if the stream stops before its end, which ends with a yield
     *        break on every path
     */
    public IResolvedConsumeFragment(@Nonnull final IExpressionFragment stream,
                                    @Nullable final IExpressionFragment initialState,
                                    @Nonnull final IResolvedBlockFragment valueCase,
                                    @Nullable final IResolvedBlockFragment endCase,
                                    @Nonnull final IResolvedBlockFragment stoppedCase) {
        this(stream, initialState, valueCase, endCase, stoppedCase, false);
    }

    /**
     * Creates a resolved consume that can be guarded, whose state has the type of its initial value.
     *
     * @param stream the stream whose elements the consume pulls, which must be of a stream type
     * @param initialState the value of the state before the first element, or {@code null} if the consume has no
     *        state; with a state, the value case ends with a continue of the type of the state or a yield break on
     *        every path
     * @param valueCase the resolved block that runs for every element
     * @param endCase the resolved block that runs at the end of the stream, or {@code null} if there is none
     * @param stoppedCase the resolved block that runs if the stream stops before its end, which ends with a yield
     *        break on every path
     * @param isGuarded whether a resume compares the element of a continuation with the element at its position, see
     *        {@link IConsumeFragment#isGuarded()}
     */
    public IResolvedConsumeFragment(@Nonnull final IExpressionFragment stream,
                                    @Nullable final IExpressionFragment initialState,
                                    @Nonnull final IResolvedBlockFragment valueCase,
                                    @Nullable final IResolvedBlockFragment endCase,
                                    @Nonnull final IResolvedBlockFragment stoppedCase, final boolean isGuarded) {
        this(stream, initialState == null ? null : initialState.type(), initialState, valueCase, endCase, stoppedCase,
                isGuarded);
    }

    /**
     * Creates a resolved consume that can be guarded, with the type of its state.
     *
     * @param stream the stream whose elements the consume pulls, which must be of a stream type
     * @param stateType the type of the state, see {@link IConsumeFragment.State#type()}, or {@code null} if the
     *        consume has no state
     * @param initialState the value of the state before the first element, of a subtype of the type of the state, or
     *        {@code null} if the consume has no state; with a state, the value case ends with a continue of a subtype
     *        of the type of the state or a yield break on every path
     * @param valueCase the resolved block that runs for every element
     * @param endCase the resolved block that runs at the end of the stream, or {@code null} if there is none
     * @param stoppedCase the resolved block that runs if the stream stops before its end, which ends with a yield
     *        break on every path
     * @param isGuarded whether a resume compares the element of a continuation with the element at its position, see
     *        {@link IConsumeFragment#isGuarded()}
     */
    public IResolvedConsumeFragment(@Nonnull final IExpressionFragment stream, @Nullable final IType stateType,
                                    @Nullable final IExpressionFragment initialState,
                                    @Nonnull final IResolvedBlockFragment valueCase,
                                    @Nullable final IResolvedBlockFragment endCase,
                                    @Nonnull final IResolvedBlockFragment stoppedCase, final boolean isGuarded) {
        this.stream = Objects.requireNonNull(stream);
        this.stateType = stateType;
        this.initialState = initialState;
        this.valueCase = Objects.requireNonNull(valueCase);
        this.endCase = endCase;
        this.stoppedCase = Objects.requireNonNull(stoppedCase);
        this.isGuarded = isGuarded;
        Preconditions.checkArgument((stateType == null) == (initialState == null),
                "a consume has a type of its state exactly if it has a state");
        Preconditions.checkArgument(stateType == null || !stateType.isVoid(), "void is only a result type");
        Preconditions.checkArgument(initialState == null || initialState.type().isSubtypeOf(stateType),
                "the type of the initial value of a state must be a subtype of the type of the state");
        Statements.checkConsume(stream, stateType, valueCase, endCase, stoppedCase);
    }

    /**
     * {@return the stream whose elements the consume pulls}
     */
    @Nonnull
    public IExpressionFragment stream() {
        return stream;
    }

    /**
     * Returns the type of the state. The initial value and the value of each continue are of subtypes of it, and a
     * continuation stores the state in the tuple form of this type.
     *
     * @return the type of the state, or empty if the consume has no state
     */
    @Nonnull
    public Optional<IType> stateType() {
        return Optional.ofNullable(stateType);
    }

    /**
     * Returns the value of the state before the first element. Its type is a subtype of the type of the state.
     *
     * @return the initial value of the state, or empty if the consume has no state
     */
    @Nonnull
    public Optional<IExpressionFragment> initialState() {
        return Optional.ofNullable(initialState);
    }

    /**
     * Returns the element type of the stream, the type of the value that the value case binds.
     *
     * @return the element type of the stream
     */
    @Nonnull
    public IType elementType() {
        // the constructor checks that the stream is a stream
        return ((IStreamType)stream.type()).elementType();
    }

    /**
     * {@return the resolved block that runs for every element}
     */
    @Nonnull
    public IResolvedBlockFragment valueCase() {
        return valueCase;
    }

    /**
     * {@return the resolved block that runs at the end of the stream, or empty if there is none}
     */
    @Nonnull
    public Optional<IResolvedBlockFragment> endCase() {
        return Optional.ofNullable(endCase);
    }

    /**
     * {@return the resolved block that runs if the stream stops before its end}
     */
    @Nonnull
    public IResolvedBlockFragment stoppedCase() {
        return stoppedCase;
    }

    /**
     * {@return whether a resume compares the element of a continuation with the element at its position}
     */
    public boolean isGuarded() {
        return isGuarded;
    }

    @Nonnull
    @Override
    public List<IBlockFragment> blocks() {
        final ImmutableList.Builder<IBlockFragment> blocks = ImmutableList.builder();
        blocks.add(valueCase);
        if (endCase != null) {
            blocks.add(endCase);
        }
        blocks.add(stoppedCase);
        return blocks.build();
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitResolvedConsume(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IResolvedConsumeFragment that && hashCode() == that.hashCode()
                && stream.equals(that.stream)
                && Objects.equals(stateType, that.stateType) && Objects.equals(initialState, that.initialState)
                && valueCase.equals(that.valueCase)
                && Objects.equals(endCase, that.endCase) && stoppedCase.equals(that.stoppedCase)
                && isGuarded == that.isGuarded;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // a consume without the guard keeps the hash code that it had before a consume could be guarded, and a consume
        // whose state has the type of its initial value keeps the hash code that it had before a state could have a
        // type of its own
        final String kind = isGuarded ? "resolved guarded consume" : "resolved consume";
        return hasStateOfTypeOfInitialValue()
                ? Objects.hash(kind, stream, initialState, valueCase, endCase, stoppedCase)
                : Objects.hash(kind, stream, stateType, initialState, valueCase, endCase, stoppedCase);
    }

    /**
     * Returns whether the consume has no state, or a state of the type of its initial value.
     */
    private boolean hasStateOfTypeOfInitialValue() {
        return initialState == null || initialState.type().equals(stateType);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IResolvedConsumeFragment[stream=" + stream
                + (hasStateOfTypeOfInitialValue() ? "" : ", stateType=" + stateType)
                + ", initialState=" + initialState + ", valueCase="
                + valueCase + ", endCase=" + endCase + ", stoppedCase=" + stoppedCase
                + (isGuarded ? ", isGuarded=true" : "") + "]";
    }
}
