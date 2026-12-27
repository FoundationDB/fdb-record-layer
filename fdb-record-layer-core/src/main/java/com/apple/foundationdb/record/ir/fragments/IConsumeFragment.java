/*
 * IConsumeFragment.java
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
 * A consume, {@code consume s { case .value(x): … case .end: … case .stopped(r): … }}: a statement that pulls the
 * elements of a stream in a loop, with a case for each answer of the stream.
 * <ul>
 *     <li>The value case runs for every element, with the element as the value of its binding, and then the loop pulls
 *     the next element.</li>
 *     <li>The end case, if there is one, runs once the stream has no more elements, and then the loop is left. Without
 *     an end case, the loop is left at the end of the stream.</li>
 *     <li>The stopped case runs if the stream stops before its end, at a time, scan, or byte limit for instance, with
 *     the reason, a {@linkplain #STOP_REASON_TYPE stopReason}, as the value of its binding. Every consume has one, and
 *     its statements end with a yield break on every path, because the reason has to be communicated outward: a yield
 *     break with a reason stops the stream block that the consume is in, and one without a reason ends its stream. A
 *     stop is not the end: the stream can be resumed from its continuation, which is part of the continuation of the
 *     stream block. A resume continues after the yield break, and the loop then pulls the next answer of the resumed
 *     stream, as after the value case.</li>
 * </ul>
 * Only a stream block can stop and be resumed, so a consume is a statement of a stream block, in the places where a
 * yield can be.
 *
 * <p>A consume can have a state, {@code consume s with total: bigint = 0 { … }}, see {@link State}: a value that every
 * case sees, and that the loop carries from one element to the next. Then the value case ends on every path with a
 * continue, which gives the state for the next element, see {@link IContinueFragment}, or with a yield break. The end
 * case and the stopped case see the last state, and they have no continue. A consume without a state has no
 * continue.</p>
 *
 * <p>A consume can be guarded, {@code guarded consume s { … }}. A continuation of a position in the value case holds
 * the element of the case. A resume finishes the value case with that element, and then the loop pulls the element
 * after it. A guarded consume first reads the element at its old position again and compares it with the element of
 * the continuation. If the element changed, or if it is gone, the rest of the value case runs without results: its
 * yields give nothing, and its consumes see the end of their streams at once. The rest of the value case still runs,
 * so that the state for the next element follows from the element of the continuation. Thus a guarded consume drops
 * the remaining results of an element that changed, as {@code flatMapPipelined} of the record layer does with a check
 * function.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IConsumeFragment implements IControlFlowFragment {
    /**
     * The type of the reason why a stream stops before its end, which a stopped case binds and a yield break passes
     * on: the enum of the reasons why a cursor of the record layer stops before its end, the values of
     * {@link com.apple.foundationdb.record.RecordCursor.NoNextReason} other than {@code SOURCE_EXHAUSTED}, with their
     * names and numbered by their ordinals there. {@code SOURCE_EXHAUSTED} is left out because the end of a stream is
     * not a stop: a stream block ends its stream by leaving its body, at the end of the body or with a yield break
     * without a reason, and a consume answers the end with its end case.
     */
    @Nonnull
    public static final IEnumType STOP_REASON_TYPE = new IEnumType(false, ImmutableList.of(
            new IEnumType.Value("RETURN_LIMIT_REACHED", 1),
            new IEnumType.Value("TIME_LIMIT_REACHED", 2),
            new IEnumType.Value("SCAN_LIMIT_REACHED", 3),
            new IEnumType.Value("BYTE_LIMIT_REACHED", 4)));

    /**
     * The type alias {@code stopReason}, the name of {@link #STOP_REASON_TYPE} in a program. FRL-IR declares it in the
     * outermost scope, the scope of the statements of a program, so no program needs to spell out the enum.
     */
    @Nonnull
    public static final ITypeAliasFragment STOP_REASON_ALIAS = new ITypeAliasFragment("stopReason", STOP_REASON_TYPE);

    @Nonnull
    private final IExpressionFragment stream;
    @Nullable
    private final State state;
    @Nonnull
    private final Case valueCase;
    @Nullable
    private final Case endCase;
    @Nonnull
    private final Case stoppedCase;
    private final boolean isGuarded;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a consume without a state.
     *
     * @param stream the stream whose elements the consume pulls, which must be of a stream type
     * @param valueCase the case that runs for every element, which binds the element
     * @param endCase the case that runs at the end of the stream, which binds nothing, or {@code null} if there is none
     * @param stoppedCase the case that runs if the stream stops before its end, which binds the reason, and whose
     *        statements end with a yield break on every path
     */
    public IConsumeFragment(@Nonnull final IExpressionFragment stream, @Nonnull final Case valueCase,
                            @Nullable final Case endCase, @Nonnull final Case stoppedCase) {
        this(stream, null, valueCase, endCase, stoppedCase);
    }

    /**
     * Creates a consume.
     *
     * @param stream the stream whose elements the consume pulls, which must be of a stream type
     * @param state the state that the loop carries from one element to the next, or {@code null} if it has none; with
     *        a state, the statements of the value case end with a continue of the type of the state or a yield break on
     *        every path
     * @param valueCase the case that runs for every element, which binds the element
     * @param endCase the case that runs at the end of the stream, which binds nothing, or {@code null} if there is none
     * @param stoppedCase the case that runs if the stream stops before its end, which binds the reason, and whose
     *        statements end with a yield break on every path
     */
    public IConsumeFragment(@Nonnull final IExpressionFragment stream, @Nullable final State state,
                            @Nonnull final Case valueCase, @Nullable final Case endCase,
                            @Nonnull final Case stoppedCase) {
        this(stream, state, valueCase, endCase, stoppedCase, false);
    }

    /**
     * Creates a consume that can be guarded.
     *
     * @param stream the stream whose elements the consume pulls, which must be of a stream type
     * @param state the state that the loop carries from one element to the next, or {@code null} if it has none; with
     *        a state, the statements of the value case end with a continue of the type of the state or a yield break on
     *        every path
     * @param valueCase the case that runs for every element, which binds the element
     * @param endCase the case that runs at the end of the stream, which binds nothing, or {@code null} if there is none
     * @param stoppedCase the case that runs if the stream stops before its end, which binds the reason, and whose
     *        statements end with a yield break on every path
     * @param isGuarded whether a resume compares the element of a continuation with the element at its position, see
     *        the class documentation
     */
    public IConsumeFragment(@Nonnull final IExpressionFragment stream, @Nullable final State state,
                            @Nonnull final Case valueCase, @Nullable final Case endCase,
                            @Nonnull final Case stoppedCase, final boolean isGuarded) {
        this.stream = Objects.requireNonNull(stream);
        this.state = state;
        this.valueCase = Objects.requireNonNull(valueCase);
        this.endCase = endCase;
        this.stoppedCase = Objects.requireNonNull(stoppedCase);
        this.isGuarded = isGuarded;
        Preconditions.checkArgument(valueCase.binding().isPresent()
                        && (endCase == null || endCase.binding().isEmpty())
                        && stoppedCase.binding().isPresent(),
                "the value case and the stopped case of a consume bind a name, and the end case binds none");
        Statements.checkConsume(stream, state == null ? null : state.type(), valueCase.body(),
                endCase == null ? null : endCase.body(), stoppedCase.body());
    }

    /**
     * {@return the stream whose elements the consume pulls}
     */
    @Nonnull
    public IExpressionFragment stream() {
        return stream;
    }

    /**
     * {@return the state that the loop carries from one element to the next, or empty if it has none}
     */
    @Nonnull
    public Optional<State> state() {
        return Optional.ofNullable(state);
    }

    /**
     * Returns the element type of the stream, the type of the binding of the value case.
     *
     * @return the element type of the stream
     */
    @Nonnull
    public IType elementType() {
        // the constructor checks that the stream is a stream
        return ((IStreamType)stream.type()).elementType();
    }

    /**
     * {@return the case that runs for every element}
     */
    @Nonnull
    public Case valueCase() {
        return valueCase;
    }

    /**
     * {@return the case that runs at the end of the stream, or empty if there is none}
     */
    @Nonnull
    public Optional<Case> endCase() {
        return Optional.ofNullable(endCase);
    }

    /**
     * {@return the case that runs if the stream stops before its end}
     */
    @Nonnull
    public Case stoppedCase() {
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
        blocks.add(valueCase.body());
        if (endCase != null) {
            blocks.add(endCase.body());
        }
        blocks.add(stoppedCase.body());
        return blocks.build();
    }

    @Override
    public <R> R accept(@Nonnull final IStatementVisitor<R> visitor) {
        return visitor.visitConsume(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IConsumeFragment that && hashCode() == that.hashCode()
                && stream.equals(that.stream) && Objects.equals(state, that.state) && valueCase.equals(that.valueCase)
                && Objects.equals(endCase, that.endCase) && stoppedCase.equals(that.stoppedCase)
                && isGuarded == that.isGuarded;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // a consume without a state keeps the hash code that it had before a consume could have one, and a consume
        // without the guard keeps the hash code that it had before a consume could be guarded
        final String kind = isGuarded ? "guarded consume" : "consume";
        return state == null
                ? Objects.hash(kind, stream, valueCase, endCase, stoppedCase)
                : Objects.hash(kind, stream, state, valueCase, endCase, stoppedCase);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IConsumeFragment[stream=" + stream + ", state=" + state + ", valueCase=" + valueCase + ", endCase="
                + endCase + ", stoppedCase=" + stoppedCase + (isGuarded ? ", isGuarded=true" : "") + "]";
    }

    /**
     * The state of a consume, {@code with total: bigint = 0}: a variable that every case of the consume sees, with the
     * initial value before the first element. A continue in the value case gives the state for the next element. The
     * state is the only value that a loop carries from one element to the next, since FRL-IR cannot assign a new value
     * to a variable, so a continuation of the stream block includes it, as the continuation of an
     * {@code AggregateCursor} includes the partial aggregate of its group.
     *
     * <p>The type of the state is the type that the text states, or else the type of the initial value. The initial
     * value and the value of each continue are of subtypes of it, see {@link IType#isSubtypeOf}. So the state keeps its
     * type: {@code with best: int? = start} with {@code start: int} has a nullable state, and a continue can give
     * {@code null}. A continuation stores the state in the tuple form of this type.</p>
     */
    public static final class State implements IFragment {
        @Nonnull
        private final String name;
        @Nonnull
        private final IType type;
        @Nonnull
        private final IExpressionFragment initialValue;
        @Nonnull
        private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

        /**
         * Creates a state of the type of its initial value.
         *
         * @param name the name of the variable that the cases can read
         * @param initialValue the value of the state before the first element, whose type is the type of the state
         */
        public State(@Nonnull final String name, @Nonnull final IExpressionFragment initialValue) {
            this(name, initialValue.type(), initialValue);
        }

        /**
         * Creates a state.
         *
         * @param name the name of the variable that the cases can read
         * @param type the type of the state, which cannot be {@code void}
         * @param initialValue the value of the state before the first element, of a subtype of the type of the state
         */
        public State(@Nonnull final String name, @Nonnull final IType type,
                     @Nonnull final IExpressionFragment initialValue) {
            this.name = Objects.requireNonNull(name);
            this.type = Objects.requireNonNull(type);
            this.initialValue = Objects.requireNonNull(initialValue);
            Preconditions.checkArgument(!type.isVoid(), "void is only a result type");
            Preconditions.checkArgument(initialValue.type().isSubtypeOf(type),
                    "the type of the initial value of a state must be a subtype of the type of the state");
        }

        /**
         * {@return the name of the variable that the cases can read}
         */
        @Nonnull
        public String name() {
            return name;
        }

        /**
         * {@return the value of the state before the first element}
         */
        @Nonnull
        public IExpressionFragment initialValue() {
            return initialValue;
        }

        /**
         * {@return the type of the state: the type that the text states, or else the type of the initial value}
         */
        @Nonnull
        public IType type() {
            return type;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            return other instanceof State that && hashCode() == that.hashCode()
                    && name.equals(that.name) && type.equals(that.type) && initialValue.equals(that.initialValue);
        }

        @Override
        public int hashCode() {
            return hashCodeSupplier.get();
        }

        private int computeHashCode() {
            // a state of the type of its initial value keeps the hash code that it had before a state could have a
            // type of its own
            return hasTypeOfInitialValue()
                    ? Objects.hash("consume state", name, initialValue)
                    : Objects.hash("consume state", name, type, initialValue);
        }

        @Nonnull
        @Override
        public String toString() {
            return "State[name=" + name + (hasTypeOfInitialValue() ? "" : ", type=" + type) + ", initialValue="
                    + initialValue + "]";
        }

        private boolean hasTypeOfInitialValue() {
            return type.equals(initialValue.type());
        }
    }

    /**
     * A case of a consume: the name it binds, if any, and the block that runs when the stream answers with the case.
     */
    public static final class Case implements IFragment {
        @Nullable
        private final String binding;
        @Nonnull
        private final IBlockFragment body;
        @Nonnull
        private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

        /**
         * Creates a case.
         *
         * @param binding the name that the case binds, the element or the reason, or {@code null} if it binds none
         * @param body the block that runs for the case
         */
        public Case(@Nullable final String binding, @Nonnull final IBlockFragment body) {
            this.binding = binding;
            this.body = Objects.requireNonNull(body);
        }

        /**
         * {@return the name that the case binds, or empty if it binds none}
         */
        @Nonnull
        public Optional<String> binding() {
            return Optional.ofNullable(binding);
        }

        /**
         * {@return the block that runs for the case}
         */
        @Nonnull
        public IBlockFragment body() {
            return body;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            return other instanceof Case that && hashCode() == that.hashCode()
                    && Objects.equals(binding, that.binding) && body.equals(that.body);
        }

        @Override
        public int hashCode() {
            return hashCodeSupplier.get();
        }

        private int computeHashCode() {
            return Objects.hash("consume case", binding, body);
        }

        @Nonnull
        @Override
        public String toString() {
            return "Case[binding=" + binding + ", body=" + body + "]";
        }
    }
}
